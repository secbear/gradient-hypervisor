use crate::gradient::registration::{
    Receipt, RegistrationIntent, RegistrationResult, RegistrationStatus,
};
use crate::kinds::Profile;
use crate::kubernetes::client::KubernetesPublicationTarget;
use anyhow::{Context, bail};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions, SqliteRow};
use sqlx::{Executor, Row, Sqlite, SqlitePool};
use std::collections::HashSet;
use std::path::Path;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use time::OffsetDateTime;
use uuid::Uuid;

#[derive(Clone)]
pub struct State(SqlitePool, Arc<Mutex<HashSet<Uuid>>>);

pub(crate) struct PublicationGuard<'a> {
    active: &'a Mutex<HashSet<Uuid>>,
    id: Uuid,
}

impl Drop for PublicationGuard<'_> {
    fn drop(&mut self) {
        self.active
            .lock()
            .expect("publication lock")
            .remove(&self.id);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum LaunchState {
    Dispatched,
    Queued,
    Running,
    Connected,
    Completed,
    Failed,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Launch {
    pub id: Uuid,
    pub connection: String,
    pub external_id: String,
    pub label: String,
    pub state: LaunchState,
    pub worker_id: Option<Uuid>,
    pub swapped: bool,
    pub dispatched_at: OffsetDateTime,
    pub registration_pending: bool,
    pub has_registration_intent: bool,
    pub cleanup_outcome: Option<LaunchState>,
}

pub(crate) struct StoredRegistrationIntent {
    pub(crate) intent: RegistrationIntent,
    encoded: String,
}

enum RegistrationHandoff<'a> {
    Publishing(&'a KubernetesPublicationTarget),
    Retiring,
}

pub(crate) enum PublicationAcknowledgement<'a> {
    Pod { uid: &'a str },
    Secret { uid: &'a str, owner_uid: &'a str },
}

pub(crate) struct PublicationCheckpoint {
    pub(crate) target: KubernetesPublicationTarget,
    pub(crate) pod_uid: Option<String>,
    pub(crate) stage: PublicationStage,
}

pub(crate) enum PublicationStage {
    Publishing,
    PublishingSecret,
    CleaningPod,
    PodDeleteAccepted,
}

pub(crate) enum PublicationTransition {
    PublishSecret,
    ClaimPodCleanup,
    AcceptPodDeletion,
}

#[derive(Debug, Clone, Copy)]
pub enum SecretKind {
    GitHubHook,
    GradientHook,
}

const OPEN_STATES: [LaunchState; 4] = [
    LaunchState::Dispatched,
    LaunchState::Queued,
    LaunchState::Running,
    LaunchState::Connected,
];

impl LaunchState {
    pub fn as_str(self) -> &'static str {
        match self {
            LaunchState::Dispatched => "dispatched",
            LaunchState::Queued => "queued",
            LaunchState::Running => "running",
            LaunchState::Connected => "connected",
            LaunchState::Completed => "completed",
            LaunchState::Failed => "failed",
            LaunchState::Cancelled => "cancelled",
        }
    }

    pub fn is_open(self) -> bool {
        OPEN_STATES.contains(&self)
    }

    pub fn is_waiting_for_runner(self) -> bool {
        matches!(self, LaunchState::Dispatched | LaunchState::Queued)
    }
}

impl FromStr for LaunchState {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> anyhow::Result<Self> {
        [
            OPEN_STATES.as_slice(),
            &[
                LaunchState::Completed,
                LaunchState::Failed,
                LaunchState::Cancelled,
            ],
        ]
        .concat()
        .into_iter()
        .find(|state| state.as_str() == value)
        .with_context(|| format!("unknown launch state {value:?}"))
    }
}

impl SecretKind {
    fn as_str(self) -> &'static str {
        match self {
            SecretKind::GitHubHook => "github_hook",
            SecretKind::GradientHook => "gradient_hook",
        }
    }
}

impl Launch {
    pub fn new(connection: &str, external_id: &str, label: &str) -> Launch {
        Launch {
            id: Uuid::new_v4(),
            connection: connection.to_owned(),
            external_id: external_id.to_owned(),
            label: label.to_owned(),
            state: LaunchState::Dispatched,
            worker_id: None,
            swapped: false,
            dispatched_at: OffsetDateTime::now_utc(),
            registration_pending: false,
            has_registration_intent: false,
            cleanup_outcome: None,
        }
    }

    fn from_row(row: &SqliteRow) -> anyhow::Result<Launch> {
        let worker_id: Option<String> = row.try_get("worker_id")?;
        Ok(Launch {
            id: row.try_get::<String, _>("id")?.parse()?,
            connection: row.try_get("connection")?,
            external_id: row.try_get("external_id")?,
            label: row.try_get("label")?,
            state: row.try_get::<String, _>("state")?.parse()?,
            worker_id: worker_id.map(|id| id.parse()).transpose()?,
            swapped: row.try_get("swapped")?,
            dispatched_at: OffsetDateTime::from_unix_timestamp(row.try_get("dispatched_at")?)?,
            registration_pending: row.try_get("registration_pending")?,
            has_registration_intent: row.try_get("has_registration_intent")?,
            cleanup_outcome: row
                .try_get::<Option<String>, _>("cleanup_outcome")?
                .map(|outcome| outcome.parse())
                .transpose()?,
        })
    }
}

fn now() -> i64 {
    OffsetDateTime::now_utc().unix_timestamp()
}

async fn claim_registration<'c>(
    db: impl Executor<'c, Database = Sqlite>,
    launch: &Launch,
    require_unstarted: bool,
) -> sqlx::Result<bool> {
    Ok(sqlx::query(
        "UPDATE launch SET registration_pending = 1, updated_at = ?
         WHERE id = ? AND connection = ? AND registration_pending = 0
         AND cleanup_outcome IS NULL AND worker_id IS NULL AND state IN (?, ?, ?, ?)
         AND (NOT ? OR (state = 'dispatched' AND swapped = 0 AND external_id = ? AND label = ?))
         AND NOT EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = launch.id)",
    )
    .bind(now())
    .bind(launch.id.to_string())
    .bind(&launch.connection)
    .bind(OPEN_STATES[0].as_str())
    .bind(OPEN_STATES[1].as_str())
    .bind(OPEN_STATES[2].as_str())
    .bind(OPEN_STATES[3].as_str())
    .bind(require_unstarted)
    .bind(&launch.external_id)
    .bind(&launch.label)
    .execute(db)
    .await?
    .rows_affected()
        == 1)
}

async fn claim_registration_handoff<'c>(
    db: impl Executor<'c, Database = Sqlite>,
    launch: &Launch,
    stored: &StoredRegistrationIntent,
    handoff: RegistrationHandoff<'_>,
) -> sqlx::Result<bool> {
    let (next, allowed, target) = match handoff {
        RegistrationHandoff::Publishing(target) => ("publishing", "unpublished", Some(target)),
        RegistrationHandoff::Retiring => ("retiring", "retiring", None),
    };
    Ok(sqlx::query(
        "UPDATE worker_registration_intent
         SET handoff = ?, publication_target = ?
         WHERE launch_id = ? AND intent = ? AND handoff IN ('unpublished', ?)
         AND EXISTS (
             SELECT 1 FROM launch WHERE id = worker_registration_intent.launch_id
             AND connection = ? AND external_id = ? AND label = ?
             AND state = 'dispatched' AND swapped = 0 AND registration_pending = 1
             AND worker_id IS NULL AND cleanup_outcome IS NULL
         )",
    )
    .bind(next)
    .bind(target.map(|target| target.0.as_slice()))
    .bind(launch.id.to_string())
    .bind(&stored.encoded)
    .bind(allowed)
    .bind(&launch.connection)
    .bind(&launch.external_id)
    .bind(&launch.label)
    .execute(db)
    .await?
    .rows_affected()
        == 1)
}

async fn retry_sqlite_busy<Fut>(
    mut operation: impl FnMut() -> Fut + Send,
) -> sqlx::Result<sqlx::sqlite::SqliteQueryResult>
where
    Fut: std::future::Future<Output = sqlx::Result<sqlx::sqlite::SqliteQueryResult>> + Send,
{
    loop {
        match operation().await {
            Err(sqlx::Error::Database(error))
                if error.code().is_some_and(|code| {
                    code.parse::<i32>()
                        .is_ok_and(|code| matches!(code & 0xff, 5 | 6))
                }) =>
            {
                // SQLite's extended result codes retain the primary code in the low byte.
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
            result => return result,
        }
    }
}

impl State {
    pub async fn open(path: &Path) -> anyhow::Result<State> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(4)
            .connect_with(options)
            .await
            .with_context(|| format!("opening state file {}", path.display()))?;
        Self::migrated(pool).await
    }

    pub async fn memory() -> anyhow::Result<State> {
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(SqliteConnectOptions::from_str("sqlite::memory:")?)
            .await?;
        Self::migrated(pool).await
    }

    async fn migrated(pool: SqlitePool) -> anyhow::Result<State> {
        sqlx::migrate!("./migrations").run(&pool).await?;
        Ok(State(pool, Arc::default()))
    }

    pub(crate) fn try_reserve_publication(&self, id: Uuid) -> Option<PublicationGuard<'_>> {
        let reserved = self.1.lock().expect("publication lock").insert(id);
        reserved.then(|| PublicationGuard {
            active: &self.1,
            id,
        })
    }

    pub async fn insert_launch(&self, launch: &Launch) -> anyhow::Result<()> {
        sqlx::query(
            "INSERT INTO launch (id, connection, external_id, label, state, worker_id, swapped, dispatched_at, updated_at, registration_pending, cleanup_outcome)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(launch.id.to_string())
        .bind(&launch.connection)
        .bind(&launch.external_id)
        .bind(&launch.label)
        .bind(launch.state.as_str())
        .bind(launch.worker_id.map(|id| id.to_string()))
        .bind(launch.swapped)
        .bind(launch.dispatched_at.unix_timestamp())
        .bind(now())
        .bind(launch.registration_pending)
        .bind(launch.cleanup_outcome.map(LaunchState::as_str))
        .execute(&self.0)
        .await?;
        Ok(())
    }

    pub async fn launch(&self, connection: &str, id: Uuid) -> anyhow::Result<Option<Launch>> {
        let row = sqlx::query(
            "SELECT launch.*, EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = launch.id) AS has_registration_intent
             FROM launch WHERE connection = ? AND id = ?",
        )
        .bind(connection)
        .bind(id.to_string())
        .fetch_optional(&self.0)
        .await?;
        row.as_ref().map(Launch::from_row).transpose()
    }

    pub async fn launch_by_external_id(
        &self,
        connection: &str,
        external_id: &str,
    ) -> anyhow::Result<Option<Launch>> {
        let row = sqlx::query(
            "SELECT launch.*, EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = launch.id) AS has_registration_intent
             FROM launch WHERE connection = ? AND external_id = ?",
        )
        .bind(connection)
        .bind(external_id)
        .fetch_optional(&self.0)
        .await?;
        row.as_ref().map(Launch::from_row).transpose()
    }

    pub async fn open_launches(&self, connection: &str) -> anyhow::Result<Vec<Launch>> {
        let rows = sqlx::query(
            "SELECT launch.*, EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = launch.id) AS has_registration_intent
             FROM launch WHERE connection = ? AND state IN (?, ?, ?, ?) ORDER BY dispatched_at",
        )
        .bind(connection)
        .bind(OPEN_STATES[0].as_str())
        .bind(OPEN_STATES[1].as_str())
        .bind(OPEN_STATES[2].as_str())
        .bind(OPEN_STATES[3].as_str())
        .fetch_all(&self.0)
        .await?;
        rows.iter().map(Launch::from_row).collect()
    }

    pub(crate) async fn next_publication_recovery(
        &self,
        connection: &str,
        after: Option<Uuid>,
    ) -> anyhow::Result<Option<Uuid>> {
        for after in after.into_iter().map(Some).chain([None]) {
            let id: Option<String> = sqlx::query_scalar(
                "SELECT l.id FROM launch l JOIN worker_registration_intent r ON r.launch_id = l.id
                 WHERE l.connection = ? AND l.state = 'dispatched' AND l.registration_pending = 1
                 AND l.swapped = 0 AND l.cleanup_outcome IS NULL AND l.worker_id IS NOT NULL
                 AND r.pod_uid IS NOT NULL AND r.handoff IN ('publishing', 'cleaning_pod', 'pod_delete_accepted')
                 AND l.id > ? ORDER BY l.id LIMIT 1",
            )
            .bind(connection)
            .bind(after.map(|id| id.to_string()).unwrap_or_default())
            .fetch_optional(&self.0)
            .await?;
            if let Some(id) = id {
                return Ok(Some(id.parse()?));
            }
        }
        Ok(None)
    }

    pub async fn advance_launch(&self, id: Uuid, to: LaunchState) -> anyhow::Result<bool> {
        anyhow::ensure!(to.is_open(), "advancing a launch requires an open state");
        let earlier: Vec<LaunchState> = OPEN_STATES.into_iter().filter(|s| *s < to).collect();
        self.move_launch(
            id,
            to,
            &earlier,
            " AND cleanup_outcome IS NULL
              AND NOT EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = launch.id)",
        )
        .await
    }

    pub async fn close_launch(&self, id: Uuid, to: LaunchState) -> anyhow::Result<bool> {
        anyhow::ensure!(!to.is_open(), "closed launch outcome must be terminal");
        Ok(sqlx::query(
            "UPDATE launch SET state = ?, updated_at = ? WHERE id = ? AND registration_pending = 0
             AND (cleanup_outcome IS NULL OR cleanup_outcome = ?) AND state IN (?, ?, ?, ?)
             AND NOT EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = launch.id)",
        )
        .bind(to.as_str())
        .bind(now())
        .bind(id.to_string())
        .bind(to.as_str())
        .bind(OPEN_STATES[0].as_str())
        .bind(OPEN_STATES[1].as_str())
        .bind(OPEN_STATES[2].as_str())
        .bind(OPEN_STATES[3].as_str())
        .execute(&self.0)
        .await?
        .rows_affected()
            == 1)
    }

    pub async fn claim_cancel(&self, launch: &Launch) -> anyhow::Result<bool> {
        Ok(sqlx::query(
            "UPDATE launch SET cleanup_outcome = 'cancelled', updated_at = ?
             WHERE id = ? AND connection = ? AND swapped = 0 AND registration_pending = 0
             AND cleanup_outcome IS NULL AND worker_id IS ? AND state IN (?, ?)
             AND NOT EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = launch.id)",
        )
        .bind(now())
        .bind(launch.id.to_string())
        .bind(&launch.connection)
        .bind(launch.worker_id.map(|id| id.to_string()))
        .bind(LaunchState::Dispatched.as_str())
        .bind(LaunchState::Queued.as_str())
        .execute(&self.0)
        .await?
        .rows_affected()
            == 1)
    }

    pub async fn begin_cleanup(
        &self,
        launch: &Launch,
        outcome: LaunchState,
    ) -> anyhow::Result<bool> {
        anyhow::ensure!(!outcome.is_open(), "cleanup outcome must be terminal");
        Ok(sqlx::query(
            "UPDATE launch SET cleanup_outcome = ?, updated_at = ?
             WHERE id = ? AND connection = ? AND registration_pending = 0 AND worker_id IS ?
             AND (cleanup_outcome IS NULL OR cleanup_outcome = ?) AND state IN (?, ?, ?, ?)
             AND NOT EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = launch.id)",
        )
        .bind(outcome.as_str())
        .bind(now())
        .bind(launch.id.to_string())
        .bind(&launch.connection)
        .bind(launch.worker_id.map(|id| id.to_string()))
        .bind(outcome.as_str())
        .bind(OPEN_STATES[0].as_str())
        .bind(OPEN_STATES[1].as_str())
        .bind(OPEN_STATES[2].as_str())
        .bind(OPEN_STATES[3].as_str())
        .execute(&self.0)
        .await?
        .rows_affected()
            == 1)
    }

    async fn move_launch(
        &self,
        id: Uuid,
        to: LaunchState,
        from: &[LaunchState],
        condition: &str,
    ) -> anyhow::Result<bool> {
        if from.is_empty() {
            return Ok(false);
        }
        let placeholders = vec!["?"; from.len()].join(", ");
        let sql = format!(
            "UPDATE launch SET state = ?, updated_at = ? WHERE id = ? AND state IN ({placeholders}){condition}"
        );
        let mut query = sqlx::query(&sql)
            .bind(to.as_str())
            .bind(now())
            .bind(id.to_string());
        for state in from {
            query = query.bind(state.as_str());
        }
        Ok(query.execute(&self.0).await?.rows_affected() == 1)
    }

    pub async fn mark_swapped(&self, id: Uuid, worker_id: Option<Uuid>) -> anyhow::Result<bool> {
        let result = sqlx::query(
            "UPDATE launch SET swapped = 1, worker_id = ?, updated_at = ?
             WHERE id = ? AND swapped = 0 AND registration_pending = 0 AND worker_id IS NULL
             AND cleanup_outcome IS NULL AND state IN (?, ?, ?, ?)
             AND NOT EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = launch.id)",
        )
        .bind(worker_id.map(|id| id.to_string()))
        .bind(now())
        .bind(id.to_string())
        .bind(OPEN_STATES[0].as_str())
        .bind(OPEN_STATES[1].as_str())
        .bind(OPEN_STATES[2].as_str())
        .bind(OPEN_STATES[3].as_str())
        .execute(&self.0)
        .await?;
        Ok(result.rows_affected() == 1)
    }

    pub async fn bind_worker(&self, launch: &Launch, worker_id: Uuid) -> anyhow::Result<()> {
        let updated = retry_sqlite_busy(|| async move {
            sqlx::query(
                "UPDATE launch SET worker_id = ?, updated_at = ?
             WHERE id = ? AND connection = ? AND (worker_id IS NULL OR worker_id = ?)
             AND registration_pending = 1 AND cleanup_outcome IS NULL AND state IN (?, ?, ?, ?)
             AND NOT EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = launch.id)",
            )
            .bind(worker_id.to_string())
            .bind(now())
            .bind(launch.id.to_string())
            .bind(&launch.connection)
            .bind(worker_id.to_string())
            .bind(OPEN_STATES[0].as_str())
            .bind(OPEN_STATES[1].as_str())
            .bind(OPEN_STATES[2].as_str())
            .bind(OPEN_STATES[3].as_str())
            .execute(&self.0)
            .await
        })
        .await?
        .rows_affected();
        anyhow::ensure!(
            updated == 1,
            "worker identity changed or launch is no longer open"
        );
        Ok(())
    }

    pub async fn begin_registration(&self, launch: &Launch) -> anyhow::Result<bool> {
        Ok(claim_registration(&self.0, launch, false).await?)
    }

    /// Claims a registration before any provider or credential publication. Legacy handoff is fenced.
    pub async fn begin_receipted_registration(
        &self,
        launch: &Launch,
        intent: &RegistrationIntent,
    ) -> anyhow::Result<bool> {
        intent.validate()?;
        anyhow::ensure!(
            intent.request_id == launch.id,
            "registration request must use the launch ID"
        );
        let encoded = serde_json::to_string(intent)?;
        let mut tx = self.0.begin().await?;
        if !claim_registration(&mut *tx, launch, true).await? {
            tx.rollback().await?;
            return Ok(false);
        }
        sqlx::query("INSERT INTO worker_registration_intent (launch_id, intent) VALUES (?, ?)")
            .bind(launch.id.to_string())
            .bind(encoded)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(true)
    }

    pub async fn registration_intent(
        &self,
        connection: &str,
        id: Uuid,
    ) -> anyhow::Result<Option<RegistrationIntent>> {
        Ok(self
            .stored_registration_intent(connection, id)
            .await?
            .map(|stored| stored.intent))
    }

    pub(crate) async fn stored_registration_intent(
        &self,
        connection: &str,
        id: Uuid,
    ) -> anyhow::Result<Option<StoredRegistrationIntent>> {
        let encoded: Option<String> = sqlx::query_scalar(
            "SELECT r.intent FROM worker_registration_intent r
             JOIN launch l ON l.id = r.launch_id WHERE l.connection = ? AND l.id = ?",
        )
        .bind(connection)
        .bind(id.to_string())
        .fetch_optional(&self.0)
        .await?;
        encoded
            .map(|encoded| {
                let intent: RegistrationIntent = serde_json::from_str(&encoded)?;
                intent.validate()?;
                anyhow::ensure!(
                    intent.request_id == id,
                    "stored registration request differs from launch ID"
                );
                Ok(StoredRegistrationIntent { intent, encoded })
            })
            .transpose()
    }

    pub(crate) async fn has_registration_intent(&self, id: Uuid) -> anyhow::Result<bool> {
        Ok(sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = ?)",
        )
        .bind(id.to_string())
        .fetch_one(&self.0)
        .await?)
    }

    /// A successful one-time claim permits provider publication of the newly issued worker.
    pub async fn begin_registration_publication(
        &self,
        launch: &Launch,
        intent: &RegistrationIntent,
        result: &RegistrationResult,
        target: &KubernetesPublicationTarget,
    ) -> anyhow::Result<bool> {
        let RegistrationResult::Created { receipt, .. } = result else {
            return Ok(false);
        };
        result.validate(intent)?;
        let Some(stored) = self
            .stored_registration_intent(&launch.connection, launch.id)
            .await?
        else {
            return Ok(false);
        };
        anyhow::ensure!(stored.intent == *intent, "registration intent changed");

        let mut tx = self.0.begin().await?;
        if !claim_registration_handoff(
            &mut *tx,
            launch,
            &stored,
            RegistrationHandoff::Publishing(target),
        )
        .await?
        {
            tx.rollback().await?;
            return Ok(false);
        }
        let updated = sqlx::query("UPDATE launch SET worker_id = ?, updated_at = ? WHERE id = ?")
            .bind(receipt.worker_id.to_string())
            .bind(now())
            .bind(launch.id.to_string())
            .execute(&mut *tx)
            .await?;
        anyhow::ensure!(
            updated.rows_affected() == 1,
            "publication did not bind a worker"
        );
        tx.commit().await?;
        Ok(true)
    }

    pub async fn registration_publication_target(
        &self,
        connection: &str,
        id: Uuid,
    ) -> anyhow::Result<Option<KubernetesPublicationTarget>> {
        Ok(self
            .registration_publication_checkpoint(connection, id)
            .await?
            .map(|checkpoint| checkpoint.target))
    }

    pub(crate) async fn registration_publication_checkpoint(
        &self,
        connection: &str,
        id: Uuid,
    ) -> anyhow::Result<Option<PublicationCheckpoint>> {
        let checkpoint: Option<(Vec<u8>, Option<String>, String)> = sqlx::query_as(
            "SELECT r.publication_target, r.pod_uid, r.handoff FROM worker_registration_intent r
             JOIN launch l ON l.id = r.launch_id
             WHERE l.connection = ? AND l.id = ? AND r.publication_target IS NOT NULL",
        )
        .bind(connection)
        .bind(id.to_string())
        .fetch_optional(&self.0)
        .await?;
        checkpoint
            .map(|(fingerprint, pod_uid, handoff)| {
                let target = fingerprint
                    .try_into()
                    .map(KubernetesPublicationTarget)
                    .map_err(|_| {
                        anyhow::anyhow!("invalid Kubernetes publication target fingerprint")
                    })?;
                let stage = match handoff.as_str() {
                    "publishing" => PublicationStage::Publishing,
                    "publishing_secret" => PublicationStage::PublishingSecret,
                    "cleaning_pod" => PublicationStage::CleaningPod,
                    "pod_delete_accepted" => PublicationStage::PodDeleteAccepted,
                    _ => bail!("unknown Kubernetes publication stage"),
                };
                Ok(PublicationCheckpoint {
                    target,
                    pod_uid,
                    stage,
                })
            })
            .transpose()
    }

    pub(crate) async fn record_publication_acknowledgement(
        &self,
        launch: &Launch,
        worker_id: Uuid,
        target: &KubernetesPublicationTarget,
        acknowledgement: PublicationAcknowledgement<'_>,
    ) -> anyhow::Result<()> {
        let (uid, pod_uid, secret_uid, expected_pod_uid, handoff) = match acknowledgement {
            PublicationAcknowledgement::Pod { uid } => (uid, Some(uid), None, None, "publishing"),
            PublicationAcknowledgement::Secret { uid, owner_uid } => {
                (uid, None, Some(uid), Some(owner_uid), "publishing_secret")
            }
        };
        anyhow::ensure!(!uid.trim().is_empty(), "empty publication UID");
        let updated = sqlx::query(
            "UPDATE worker_registration_intent
             SET pod_uid = COALESCE(?, pod_uid), secret_uid = ?
             WHERE launch_id = ? AND handoff = ? AND publication_target = ?
             AND pod_uid IS ? AND secret_uid IS NULL
             AND EXISTS (
                 SELECT 1 FROM launch WHERE id = worker_registration_intent.launch_id
                 AND connection = ? AND external_id = ? AND worker_id = ?
                 AND state = 'dispatched' AND swapped = 0 AND registration_pending = 1
                 AND cleanup_outcome IS NULL
             )",
        )
        .bind(pod_uid)
        .bind(secret_uid)
        .bind(launch.id.to_string())
        .bind(handoff)
        .bind(target.0.as_slice())
        .bind(expected_pod_uid)
        .bind(&launch.connection)
        .bind(&launch.external_id)
        .bind(worker_id.to_string())
        .execute(&self.0)
        .await?;
        anyhow::ensure!(
            updated.rows_affected() == 1,
            "publication acknowledgement does not match the pending launch checkpoint"
        );
        Ok(())
    }

    pub(crate) async fn advance_publication(
        &self,
        launch: &Launch,
        worker_id: Uuid,
        target: &KubernetesPublicationTarget,
        pod_uid: &str,
        transition: PublicationTransition,
    ) -> anyhow::Result<bool> {
        let (previous, next) = match transition {
            PublicationTransition::PublishSecret => ("publishing", "publishing_secret"),
            PublicationTransition::ClaimPodCleanup => ("publishing", "cleaning_pod"),
            PublicationTransition::AcceptPodDeletion => ("cleaning_pod", "pod_delete_accepted"),
        };
        Ok(sqlx::query(
            "UPDATE worker_registration_intent SET handoff = ?
             WHERE launch_id = ? AND handoff = ? AND publication_target = ?
             AND pod_uid = ? AND secret_uid IS NULL
             AND EXISTS (
                 SELECT 1 FROM launch WHERE id = worker_registration_intent.launch_id
                 AND connection = ? AND external_id = ? AND worker_id = ?
                 AND state = 'dispatched' AND swapped = 0 AND registration_pending = 1
                 AND cleanup_outcome IS NULL
             )",
        )
        .bind(next)
        .bind(launch.id.to_string())
        .bind(previous)
        .bind(target.0.as_slice())
        .bind(pod_uid)
        .bind(&launch.connection)
        .bind(&launch.external_id)
        .bind(worker_id.to_string())
        .execute(&self.0)
        .await?
        .rows_affected()
            == 1)
    }

    pub(crate) async fn begin_registration_retirement(
        &self,
        launch: &Launch,
        stored: &StoredRegistrationIntent,
    ) -> anyhow::Result<bool> {
        Ok(
            claim_registration_handoff(&self.0, launch, stored, RegistrationHandoff::Retiring)
                .await?,
        )
    }

    pub(crate) async fn finish_registration_retirement(
        &self,
        launch: &Launch,
        stored: &StoredRegistrationIntent,
        receipt: &Receipt,
    ) -> anyhow::Result<bool> {
        let intent = &stored.intent;
        anyhow::ensure!(
            receipt.status == RegistrationStatus::Deleted
                && receipt.request_id == launch.id
                && intent.request_id == launch.id
                && receipt.peer_id == intent.scope.team_id
                && launch
                    .worker_id
                    .is_none_or(|worker| worker == receipt.worker_id),
            "retirement did not confirm the original registration"
        );
        let handoff = if launch.worker_id.is_some() {
            "pod_delete_accepted"
        } else {
            "retiring"
        };
        Ok(sqlx::query(
            "UPDATE launch SET state = 'failed', registration_pending = 0, updated_at = ?
             WHERE id = ? AND connection = ? AND state = 'dispatched' AND swapped = 0
             AND external_id = ? AND registration_pending = 1 AND worker_id IS ? AND cleanup_outcome IS NULL
             AND EXISTS (
                 SELECT 1 FROM worker_registration_intent
                 WHERE launch_id = launch.id AND intent = ? AND handoff = ?
             )",
        )
        .bind(now())
        .bind(launch.id.to_string())
        .bind(&launch.connection)
        .bind(&launch.external_id)
        .bind(launch.worker_id.map(|id| id.to_string()))
        .bind(&stored.encoded)
        .bind(handoff)
        .execute(&self.0)
        .await?
        .rows_affected()
            == 1)
    }

    pub async fn finish_registration(&self, launch: &Launch) -> anyhow::Result<()> {
        let updated = retry_sqlite_busy(|| async move {
            sqlx::query(
                "UPDATE launch SET registration_pending = 0, updated_at = ?
                 WHERE id = ? AND connection = ? AND registration_pending = 1 AND state IN (?, ?, ?, ?)
                 AND NOT EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = launch.id)",
            )
            .bind(now())
            .bind(launch.id.to_string())
            .bind(&launch.connection)
            .bind(OPEN_STATES[0].as_str())
            .bind(OPEN_STATES[1].as_str())
            .bind(OPEN_STATES[2].as_str())
            .bind(OPEN_STATES[3].as_str())
            .execute(&self.0)
            .await
        })
        .await?
        .rows_affected();
        anyhow::ensure!(updated == 1, "registration is not pending for this launch");
        Ok(())
    }

    pub async fn fail_registration(&self, launch: &Launch, worker_id: Uuid) -> anyhow::Result<()> {
        let updated = retry_sqlite_busy(|| async move {
            sqlx::query(
                "UPDATE launch SET worker_id = ?, registration_pending = 0, cleanup_outcome = 'failed', updated_at = ?
                 WHERE id = ? AND connection = ? AND registration_pending = 1
                 AND (worker_id IS NULL OR worker_id = ?) AND cleanup_outcome IS NULL AND state IN (?, ?, ?, ?)
                 AND NOT EXISTS (SELECT 1 FROM worker_registration_intent WHERE launch_id = launch.id)",
            )
            .bind(worker_id.to_string())
            .bind(now())
            .bind(launch.id.to_string())
            .bind(&launch.connection)
            .bind(worker_id.to_string())
            .bind(OPEN_STATES[0].as_str())
            .bind(OPEN_STATES[1].as_str())
            .bind(OPEN_STATES[2].as_str())
            .bind(OPEN_STATES[3].as_str())
            .execute(&self.0)
            .await
        })
        .await?
        .rows_affected();
        anyhow::ensure!(
            updated == 1,
            "failed registration could not retain its worker identity"
        );
        Ok(())
    }

    pub async fn profile(&self, connection: &str, label: &str) -> anyhow::Result<Option<Profile>> {
        let raw: Option<String> =
            sqlx::query_scalar("SELECT profile FROM profile WHERE connection = ? AND label = ?")
                .bind(connection)
                .bind(label)
                .fetch_optional(&self.0)
                .await?;
        Ok(raw.map(|raw| serde_json::from_str(&raw)).transpose()?)
    }

    pub async fn put_profile(
        &self,
        connection: &str,
        label: &str,
        profile: &Profile,
    ) -> anyhow::Result<()> {
        sqlx::query(
            "INSERT INTO profile (connection, label, profile) VALUES (?, ?, ?)
             ON CONFLICT (connection, label) DO UPDATE SET profile = excluded.profile",
        )
        .bind(connection)
        .bind(label)
        .bind(serde_json::to_string(profile)?)
        .execute(&self.0)
        .await?;
        Ok(())
    }

    pub async fn secret(
        &self,
        connection: &str,
        kind: SecretKind,
    ) -> anyhow::Result<Option<String>> {
        Ok(
            sqlx::query_scalar("SELECT value FROM secret WHERE connection = ? AND kind = ?")
                .bind(connection)
                .bind(kind.as_str())
                .fetch_optional(&self.0)
                .await?,
        )
    }

    pub async fn put_secret(
        &self,
        connection: &str,
        kind: SecretKind,
        value: &str,
    ) -> anyhow::Result<()> {
        if value.is_empty() {
            bail!("refusing to store an empty {} secret", kind.as_str());
        }
        sqlx::query(
            "INSERT INTO secret (connection, kind, value) VALUES (?, ?, ?)
             ON CONFLICT (connection, kind) DO UPDATE SET value = excluded.value",
        )
        .bind(connection)
        .bind(kind.as_str())
        .bind(value)
        .execute(&self.0)
        .await?;
        Ok(())
    }

    pub async fn failures_since(
        &self,
        connection: &str,
        label: &str,
        since: OffsetDateTime,
    ) -> anyhow::Result<u32> {
        let count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM launch WHERE connection = ? AND label = ? AND state = ? AND updated_at >= ?",
        )
        .bind(connection)
        .bind(label)
        .bind(LaunchState::Failed.as_str())
        .bind(since.unix_timestamp())
        .fetch_one(&self.0)
        .await?;
        Ok(u32::try_from(count)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use time::Duration;

    #[tokio::test]
    async fn mark_swapped_only_once() {
        let state = State::memory().await.unwrap();
        let launch = Launch::new("a", "7", "ubuntu-latest");
        state.insert_launch(&launch).await.unwrap();
        let first_worker = Uuid::new_v4();

        assert!(
            state
                .mark_swapped(launch.id, Some(first_worker))
                .await
                .unwrap()
        );
        assert!(
            !state
                .mark_swapped(launch.id, Some(Uuid::new_v4()))
                .await
                .unwrap()
        );

        let stored = state.launch("a", launch.id).await.unwrap().unwrap();
        assert_eq!(stored.worker_id, Some(first_worker));
        assert!(stored.swapped);
    }

    #[tokio::test]
    async fn a_claimed_swap_binds_only_its_returned_worker() {
        let state = State::memory().await.unwrap();
        let launch = Launch::new("a", "7", "ubuntu-latest");
        state.insert_launch(&launch).await.unwrap();
        assert!(state.mark_swapped(launch.id, None).await.unwrap());
        assert!(!state.mark_swapped(launch.id, None).await.unwrap());
        let stored = state.launch("a", launch.id).await.unwrap().unwrap();
        assert!(stored.swapped);
        assert_eq!(stored.worker_id, None);

        let worker_id = Uuid::new_v4();
        assert!(state.begin_registration(&launch).await.unwrap());
        state.bind_worker(&launch, worker_id).await.unwrap();
        state.bind_worker(&launch, worker_id).await.unwrap();
        assert!(state.bind_worker(&launch, Uuid::new_v4()).await.is_err());
        let mut foreign = launch.clone();
        foreign.connection = "other".into();
        assert!(state.bind_worker(&foreign, worker_id).await.is_err());
        assert_eq!(
            state
                .launch("a", launch.id)
                .await
                .unwrap()
                .unwrap()
                .worker_id,
            Some(worker_id)
        );
        state.finish_registration(&launch).await.unwrap();
        state
            .close_launch(launch.id, LaunchState::Failed)
            .await
            .unwrap();
        assert!(state.bind_worker(&launch, worker_id).await.is_err());
    }

    #[tokio::test]
    async fn completion_cannot_close_registration_or_use_a_stale_worker_identity() {
        let state = State::memory().await.unwrap();
        let launch = Launch::new("a", "7", "ubuntu-latest");
        state.insert_launch(&launch).await.unwrap();
        assert!(state.begin_registration(&launch).await.unwrap());
        assert!(!state.begin_registration(&launch).await.unwrap());
        assert!(
            !state
                .begin_cleanup(&launch, LaunchState::Failed)
                .await
                .unwrap()
        );
        assert!(!state.claim_cancel(&launch).await.unwrap());
        assert!(
            !state
                .close_launch(launch.id, LaunchState::Failed)
                .await
                .unwrap()
        );
        assert!(
            state
                .advance_launch(launch.id, LaunchState::Failed)
                .await
                .is_err()
        );
        let worker_id = Uuid::new_v4();
        state.bind_worker(&launch, worker_id).await.unwrap();
        assert!(
            !state
                .begin_cleanup(&launch, LaunchState::Failed)
                .await
                .unwrap()
        );
        state.finish_registration(&launch).await.unwrap();
        assert!(
            !state
                .begin_cleanup(&launch, LaunchState::Failed)
                .await
                .unwrap()
        );
        assert!(!state.claim_cancel(&launch).await.unwrap());
        let current = state.launch("a", launch.id).await.unwrap().unwrap();
        assert!(
            state
                .begin_cleanup(&current, LaunchState::Failed)
                .await
                .unwrap()
        );
        assert!(!state.begin_registration(&current).await.unwrap());
        assert!(
            !state
                .advance_launch(launch.id, LaunchState::Connected)
                .await
                .unwrap()
        );
        assert!(
            !state
                .close_launch(launch.id, LaunchState::Completed)
                .await
                .unwrap()
        );
        assert!(
            state
                .close_launch(launch.id, LaunchState::Failed)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn registration_and_cleanup_claims_survive_reopening_state() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let state = State::open(file.path()).await.unwrap();
        let launch = Launch::new("a", "7", "ubuntu-latest");
        state.insert_launch(&launch).await.unwrap();
        assert!(state.begin_registration(&launch).await.unwrap());
        state.0.close().await;

        let state = State::open(file.path()).await.unwrap();
        let pending = state.launch("a", launch.id).await.unwrap().unwrap();
        assert!(pending.registration_pending);
        assert!(!state.begin_registration(&pending).await.unwrap());
        let worker_id = Uuid::new_v4();
        state.fail_registration(&pending, worker_id).await.unwrap();
        state.0.close().await;

        let state = State::open(file.path()).await.unwrap();
        let cleanup = state.launch("a", launch.id).await.unwrap().unwrap();
        assert_eq!(cleanup.worker_id, Some(worker_id));
        assert_eq!(cleanup.cleanup_outcome, Some(LaunchState::Failed));
        assert!(!cleanup.registration_pending);
        assert_eq!(state.open_launches("a").await.unwrap().len(), 1);
        assert!(!state.begin_registration(&cleanup).await.unwrap());
        assert!(
            state
                .begin_cleanup(&cleanup, LaunchState::Failed)
                .await
                .unwrap()
        );
        assert!(
            state
                .close_launch(launch.id, LaunchState::Failed)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn known_registration_finalization_retries_sqlite_busy() {
        use sqlx::Connection as _;

        let file = tempfile::NamedTempFile::new().unwrap();
        let options = SqliteConnectOptions::new()
            .filename(file.path())
            .busy_timeout(std::time::Duration::from_millis(20));
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(options.clone())
            .await
            .unwrap();
        let state = State::migrated(pool).await.unwrap();
        let launch = Launch::new("a", "7", "ubuntu-latest");
        state.insert_launch(&launch).await.unwrap();
        assert!(state.begin_registration(&launch).await.unwrap());
        let mut blocker = sqlx::SqliteConnection::connect_with(&options)
            .await
            .unwrap();
        sqlx::query("BEGIN EXCLUSIVE")
            .execute(&mut blocker)
            .await
            .unwrap();
        let (finished, ()) = tokio::join!(state.finish_registration(&launch), async {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
            sqlx::query("COMMIT").execute(&mut blocker).await.unwrap();
        });
        finished.unwrap();
        assert!(
            !state
                .launch("a", launch.id)
                .await
                .unwrap()
                .unwrap()
                .registration_pending
        );
    }

    fn registration_intent(launch: &Launch) -> RegistrationIntent {
        serde_json::from_value(serde_json::json!({
            "request_id": launch.id,
            "server_url": "https://gradient.example.com/",
            "team": "ops",
            "scope": {
                "team_id": "00000000-0000-0000-0000-000000000001",
                "api_key_id": "00000000-0000-0000-0000-000000000002",
                "user_id": "00000000-0000-0000-0000-000000000003"
            },
            "request": {
                "display_name": "Builder", "enable_build": true, "enable_network": false,
                "enable_secrets": false, "enable_exec": true, "enable_eval": false
            }
        }))
        .unwrap()
    }

    fn created_registration(intent: &RegistrationIntent) -> RegistrationResult {
        let worker_id = Uuid::new_v4();
        serde_json::from_value(serde_json::json!({
            "state": "created",
            "receipt": {
                "request_id": intent.request_id, "worker_id": worker_id,
                "peer_id": intent.scope.team_id, "registered_at": "2026-01-02T03:04:05",
                "registration_status": "current"
            },
            "registration": {
                "id": worker_id, "peer_id": intent.scope.team_id,
                "name": "Builder", "url": "", "token": "worker-token", "nixos_configuration": ""
            }
        }))
        .unwrap()
    }

    fn publication_target(namespace: &str) -> KubernetesPublicationTarget {
        crate::kubernetes::client::KubernetesClient::with_api_url(
            "https://kubernetes.example.com/k8s/clusters/c%2F1/"
                .parse()
                .unwrap(),
            "unused".into(),
            namespace,
        )
        .publication_target()
        .unwrap()
    }

    #[tokio::test]
    async fn publication_and_retirement_claims_exclude_each_other_across_connections() {
        for publication_first in [true, false] {
            let file = tempfile::NamedTempFile::new().unwrap();
            let publisher = State::open(file.path()).await.unwrap();
            let retirement = State::open(file.path()).await.unwrap();
            let launch = Launch::new("a", "pod", "x86");
            publisher.insert_launch(&launch).await.unwrap();
            let intent = registration_intent(&launch);
            assert!(
                publisher
                    .begin_receipted_registration(&launch, &intent)
                    .await
                    .unwrap()
            );
            let stored = retirement
                .stored_registration_intent("a", launch.id)
                .await
                .unwrap()
                .unwrap();
            let result = created_registration(&intent);
            let target = publication_target("ci");

            let publish =
                publisher.begin_registration_publication(&launch, &intent, &result, &target);
            let retire = retirement.begin_registration_retirement(&launch, &stored);
            let (publishing, retiring) = if publication_first {
                (publish.await, retire.await)
            } else {
                tokio::join!(publish, retire)
            };
            let publishing = publishing.unwrap();
            let retiring = retiring.unwrap();
            assert_ne!(publishing, retiring);
            if publication_first {
                assert!(publishing);
            }

            publisher.0.close().await;
            retirement.0.close().await;
            let reopened = State::open(file.path()).await.unwrap();
            assert!(
                !reopened
                    .begin_registration_publication(
                        &launch,
                        &intent,
                        &result,
                        &publication_target("other")
                    )
                    .await
                    .unwrap()
            );
            assert_eq!(
                reopened
                    .begin_registration_retirement(&launch, &stored)
                    .await
                    .unwrap(),
                retiring
            );
            let saved = reopened.launch("a", launch.id).await.unwrap().unwrap();
            let RegistrationResult::Created { receipt, .. } = result else {
                unreachable!()
            };
            assert_eq!(saved.worker_id, publishing.then_some(receipt.worker_id));
            let saved_target = reopened
                .registration_publication_target("a", launch.id)
                .await
                .unwrap();
            assert_eq!(saved_target, publishing.then_some(target));
            if let Some(saved_target) = saved_target {
                assert_eq!(
                    hex::encode(saved_target.0),
                    "901ed9e4d159067308dabfe8ba312f2e70cffa8a2ebb39a1c87d7b03b041e964"
                );
            }
            assert_eq!(
                reopened
                    .registration_publication_target("other", launch.id)
                    .await
                    .unwrap(),
                None
            );
            assert!(saved.registration_pending);
        }
    }

    #[tokio::test]
    async fn publication_requires_created_registration_and_atomically_binds_its_worker() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let state = State::open(file.path()).await.unwrap();
        let launch = Launch::new("a", "pod", "x86");
        state.insert_launch(&launch).await.unwrap();
        let intent = registration_intent(&launch);
        assert!(
            state
                .begin_receipted_registration(&launch, &intent)
                .await
                .unwrap()
        );
        let result = created_registration(&intent);
        let target = publication_target("ci");
        let RegistrationResult::Created { receipt, .. } = &result else {
            unreachable!()
        };
        let existing = RegistrationResult::Existing {
            receipt: receipt.clone(),
        };
        assert!(
            !state
                .begin_registration_publication(&launch, &intent, &existing, &target)
                .await
                .unwrap()
        );
        let mut changed = intent.clone();
        changed.scope.api_key_id = Uuid::new_v4();
        assert!(
            state
                .begin_registration_publication(&launch, &changed, &result, &target)
                .await
                .is_err()
        );

        sqlx::query("CREATE TRIGGER reject_binding BEFORE UPDATE OF worker_id ON launch BEGIN SELECT RAISE(ABORT, 'binding rejected'); END")
            .execute(&state.0).await.unwrap();
        assert!(
            state
                .begin_registration_publication(&launch, &intent, &result, &target)
                .await
                .is_err()
        );
        state.0.close().await;
        let state = State::open(file.path()).await.unwrap();
        let saved = state.launch("a", launch.id).await.unwrap().unwrap();
        assert_eq!(saved.worker_id, None);
        let checkpoint: (String, Option<Vec<u8>>) = sqlx::query_as(
            "SELECT handoff, publication_target
             FROM worker_registration_intent WHERE launch_id = ?",
        )
        .bind(launch.id.to_string())
        .fetch_one(&state.0)
        .await
        .unwrap();
        assert_eq!(checkpoint, ("unpublished".to_owned(), None));
    }

    #[tokio::test]
    async fn publication_acknowledgements_require_the_current_claim_and_are_write_once() {
        use PublicationAcknowledgement::{Pod, Secret};

        let state = State::memory().await.unwrap();
        let launch = Launch::new("a", "pod", "x86");
        state.insert_launch(&launch).await.unwrap();
        let intent = registration_intent(&launch);
        assert!(
            state
                .begin_receipted_registration(&launch, &intent)
                .await
                .unwrap()
        );
        let result = created_registration(&intent);
        let RegistrationResult::Created { receipt, .. } = &result else {
            unreachable!()
        };
        let worker = receipt.worker_id;
        let target = publication_target("ci");
        let record = |ack| state.record_publication_acknowledgement(&launch, worker, &target, ack);
        assert!(record(Pod { uid: "pod-uid" }).await.is_err());
        assert!(
            state
                .begin_registration_publication(&launch, &intent, &result, &target)
                .await
                .unwrap()
        );

        let secret = || Secret {
            uid: "secret-uid",
            owner_uid: "pod-uid",
        };
        assert!(record(secret()).await.is_err());
        assert!(record(Pod { uid: " " }).await.is_err());
        let wrong_target = publication_target("other");
        let wrong_connection = Launch {
            connection: "other".into(),
            ..launch.clone()
        };
        let wrong_name = Launch {
            external_id: "other".into(),
            ..launch.clone()
        };
        for (launch, worker, target) in [
            (&wrong_connection, worker, &target),
            (&wrong_name, worker, &target),
            (&launch, Uuid::nil(), &target),
            (&launch, worker, &wrong_target),
        ] {
            assert!(
                state
                    .record_publication_acknowledgement(
                        launch,
                        worker,
                        target,
                        Pod { uid: "pod-uid" }
                    )
                    .await
                    .is_err()
            );
        }
        record(Pod { uid: "pod-uid" }).await.unwrap();
        assert!(record(Pod { uid: "replacement" }).await.is_err());
        assert!(record(secret()).await.is_err());
        assert!(
            state
                .advance_publication(
                    &launch,
                    worker,
                    &target,
                    "pod-uid",
                    PublicationTransition::PublishSecret
                )
                .await
                .unwrap()
        );
        assert!(
            record(Secret {
                uid: "secret-uid",
                owner_uid: "replacement"
            })
            .await
            .is_err()
        );
        record(secret()).await.unwrap();
        assert!(
            record(Secret {
                uid: "replacement",
                owner_uid: "pod-uid"
            })
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn intent_migration_preserves_populated_legacy_state() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .connect_with(SqliteConnectOptions::new().filename(file.path()))
            .await
            .unwrap();
        let mut old = sqlx::migrate!("./migrations");
        old.migrations = old
            .iter()
            .filter(|migration| migration.version < 4)
            .cloned()
            .collect::<Vec<_>>()
            .into();
        old.run(&pool).await.unwrap();
        let state = State(pool, Arc::default());
        let dispatched_at = OffsetDateTime::from_unix_timestamp(now()).unwrap();
        let pending = Launch {
            worker_id: Some(Uuid::new_v4()),
            registration_pending: true,
            dispatched_at,
            ..Launch::new("a", "7", "x86")
        };
        let closed = Launch {
            state: LaunchState::Failed,
            dispatched_at,
            ..Launch::new("a", "8", "x86")
        };
        state.insert_launch(&pending).await.unwrap();
        state.insert_launch(&closed).await.unwrap();
        let profile = Profile {
            systems: vec!["x86_64-linux".into()],
            features: vec!["kvm".into()],
            max_jobs: 4,
            ram_mb: Some(16384),
        };
        state.put_profile("a", "x86", &profile).await.unwrap();
        state
            .put_secret("a", SecretKind::GradientHook, "legacy-hook")
            .await
            .unwrap();
        state.0.close().await;

        let state = State::open(file.path()).await.unwrap();
        assert!(matches!(
            old.run(&state.0).await,
            Err(sqlx::migrate::MigrateError::VersionMissing(4))
        ));
        assert_eq!(
            state.launch("a", pending.id).await.unwrap(),
            Some(pending.clone())
        );
        assert_eq!(state.launch("a", closed.id).await.unwrap(), Some(closed));
        assert_eq!(state.profile("a", "x86").await.unwrap(), Some(profile));
        assert_eq!(
            state
                .secret("a", SecretKind::GradientHook)
                .await
                .unwrap()
                .as_deref(),
            Some("legacy-hook")
        );
        assert!(
            state
                .registration_intent("a", pending.id)
                .await
                .unwrap()
                .is_none()
        );
        state
            .bind_worker(&pending, pending.worker_id.unwrap())
            .await
            .unwrap();
        state.finish_registration(&pending).await.unwrap();
        assert!(
            state
                .close_launch(pending.id, LaunchState::Completed)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn pod_cleanup_and_secret_authorization_exclude_each_other_across_connections() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let state = State::open(file.path()).await.unwrap();
        let other = State::open(file.path()).await.unwrap();
        let target = KubernetesPublicationTarget([1; 32]);
        for (first, second, expected) in [
            (
                PublicationTransition::PublishSecret,
                PublicationTransition::ClaimPodCleanup,
                "publishing_secret",
            ),
            (
                PublicationTransition::ClaimPodCleanup,
                PublicationTransition::PublishSecret,
                "cleaning_pod",
            ),
        ] {
            let launch = Launch::new("a", expected, "x86");
            let intent = registration_intent(&launch);
            let result = created_registration(&intent);
            let RegistrationResult::Created { receipt, .. } = &result else {
                unreachable!()
            };
            let worker_id = receipt.worker_id;
            state.insert_launch(&launch).await.unwrap();
            assert!(
                state
                    .begin_receipted_registration(&launch, &intent)
                    .await
                    .unwrap()
            );
            assert!(
                state
                    .begin_registration_publication(&launch, &intent, &result, &target)
                    .await
                    .unwrap()
            );
            state
                .record_publication_acknowledgement(
                    &launch,
                    worker_id,
                    &target,
                    PublicationAcknowledgement::Pod { uid: "pod-uid" },
                )
                .await
                .unwrap();
            assert!(
                state
                    .advance_publication(&launch, worker_id, &target, "pod-uid", first)
                    .await
                    .unwrap()
            );
            assert!(
                !other
                    .advance_publication(&launch, worker_id, &target, "pod-uid", second)
                    .await
                    .unwrap()
            );
            let handoff: String = sqlx::query_scalar(
                "SELECT handoff FROM worker_registration_intent WHERE launch_id = ?",
            )
            .bind(launch.id.to_string())
            .fetch_one(&other.0)
            .await
            .unwrap();
            assert_eq!(handoff, expected);
        }
    }

    #[tokio::test]
    async fn registration_intent_survives_restart_and_cannot_be_replaced_or_finalized_as_legacy() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let state = State::open(file.path()).await.unwrap();
        let launch = Launch::new("a", "7", "x86");
        state.insert_launch(&launch).await.unwrap();
        let intent = registration_intent(&launch);
        assert!(
            state
                .begin_receipted_registration(&launch, &intent)
                .await
                .unwrap()
        );
        assert!(
            !state
                .begin_receipted_registration(&launch, &intent)
                .await
                .unwrap()
        );
        let mut changed = intent.clone();
        changed.scope.api_key_id = Uuid::new_v4();
        assert!(
            !state
                .begin_receipted_registration(&launch, &changed)
                .await
                .unwrap()
        );
        changed = intent.clone();
        changed.request.display_name = "Reconfigured builder".into();
        assert!(
            !state
                .begin_receipted_registration(&launch, &changed)
                .await
                .unwrap()
        );
        let worker = Uuid::new_v4();
        assert!(!state.begin_registration(&launch).await.unwrap());
        assert!(state.bind_worker(&launch, worker).await.is_err());
        assert!(state.finish_registration(&launch).await.is_err());
        assert!(state.fail_registration(&launch, worker).await.is_err());
        assert!(!state.claim_cancel(&launch).await.unwrap());
        assert!(
            !state
                .begin_cleanup(&launch, LaunchState::Failed)
                .await
                .unwrap()
        );
        assert!(
            !state
                .close_launch(launch.id, LaunchState::Failed)
                .await
                .unwrap()
        );
        assert!(
            state
                .registration_intent("other", launch.id)
                .await
                .unwrap()
                .is_none()
        );
        state.0.close().await;

        let state = State::open(file.path()).await.unwrap();
        assert_eq!(
            state.registration_intent("a", launch.id).await.unwrap(),
            Some(intent)
        );
        let pending = state.launch("a", launch.id).await.unwrap().unwrap();
        assert!(pending.registration_pending);
        assert_eq!(pending.worker_id, None);
        assert_eq!(state.open_launches("a").await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_failed_intent_insert_rolls_back_the_registration_claim() {
        let state = State::memory().await.unwrap();
        let launch = Launch::new("a", "7", "x86");
        state.insert_launch(&launch).await.unwrap();
        sqlx::query("CREATE TRIGGER reject_intent BEFORE INSERT ON worker_registration_intent BEGIN SELECT RAISE(ABORT, 'intent rejected'); END")
            .execute(&state.0).await.unwrap();
        assert!(
            state
                .begin_receipted_registration(&launch, &registration_intent(&launch))
                .await
                .is_err()
        );
        assert!(
            state
                .registration_intent("a", launch.id)
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            !state
                .launch("a", launch.id)
                .await
                .unwrap()
                .unwrap()
                .registration_pending
        );
        assert!(state.begin_registration(&launch).await.unwrap());
    }

    #[tokio::test]
    async fn registration_intent_requires_its_open_unclaimed_launch_and_request_identity() {
        for condition in [
            "missing",
            "foreign",
            "closed",
            "closing",
            "legacy",
            "queued",
            "swapped",
            "wrong name",
        ] {
            let state = State::memory().await.unwrap();
            let mut launch = Launch::new("a", "7", "x86");
            if condition == "closed" {
                launch.state = LaunchState::Failed;
            }
            if condition == "queued" {
                launch.state = LaunchState::Queued;
            }
            if condition == "swapped" {
                launch.swapped = true;
            }
            if condition != "missing" {
                state.insert_launch(&launch).await.unwrap();
            }
            if condition == "closing" {
                assert!(state.claim_cancel(&launch).await.unwrap());
            }
            if condition == "legacy" {
                assert!(state.begin_registration(&launch).await.unwrap());
            }
            if condition == "foreign" {
                launch.connection = "other".into();
            }
            if condition == "wrong name" {
                launch.external_id = "different".into();
            }
            assert!(
                !state
                    .begin_receipted_registration(&launch, &registration_intent(&launch))
                    .await
                    .unwrap(),
                "{condition}"
            );
            let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM worker_registration_intent")
                .fetch_one(&state.0)
                .await
                .unwrap();
            assert_eq!(count, 0, "{condition}");
        }
        let state = State::memory().await.unwrap();
        let launch = Launch::new("a", "7", "x86");
        state.insert_launch(&launch).await.unwrap();
        let mut wrong = registration_intent(&launch);
        wrong.request_id = Uuid::new_v4();
        assert!(
            state
                .begin_receipted_registration(&launch, &wrong)
                .await
                .is_err()
        );
        assert!(state.begin_registration(&launch).await.unwrap());
    }

    #[tokio::test]
    async fn malformed_intent_is_an_error_not_a_legacy_launch() {
        let state = State::memory().await.unwrap();
        let launch = Launch::new("a", "7", "x86");
        state.insert_launch(&launch).await.unwrap();
        assert!(
            state
                .begin_receipted_registration(&launch, &registration_intent(&launch))
                .await
                .unwrap()
        );
        let mut missing_capability = serde_json::to_value(registration_intent(&launch)).unwrap();
        missing_capability["request"]
            .as_object_mut()
            .unwrap()
            .remove("enable_secrets");
        for encoded in [
            "not JSON".to_owned(),
            serde_json::to_string(&registration_intent(&Launch::new("a", "8", "x86"))).unwrap(),
            missing_capability.to_string(),
        ] {
            sqlx::query("UPDATE worker_registration_intent SET intent = ? WHERE launch_id = ?")
                .bind(encoded)
                .bind(launch.id.to_string())
                .execute(&state.0)
                .await
                .unwrap();
            assert!(state.registration_intent("a", launch.id).await.is_err());
            assert!(!state.begin_registration(&launch).await.unwrap());
            assert!(state.finish_registration(&launch).await.is_err());
        }
        sqlx::query("UPDATE launch SET registration_pending = 0 WHERE id = ?")
            .bind(launch.id.to_string())
            .execute(&state.0)
            .await
            .unwrap();
        let open = state.open_launches("a").await.unwrap();
        assert!(open[0].has_registration_intent);
        assert!(!state.claim_cancel(&launch).await.unwrap());
        assert!(!state.mark_swapped(launch.id, None).await.unwrap());
        assert!(
            !state
                .advance_launch(launch.id, LaunchState::Running)
                .await
                .unwrap()
        );
        assert!(
            !state
                .close_launch(launch.id, LaunchState::Failed)
                .await
                .unwrap()
        );
        assert!(
            !state
                .begin_cleanup(&launch, LaunchState::Failed)
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn cancel_and_swap_exclude_each_other() {
        let state = State::memory().await.unwrap();
        let swapped = Launch::new("a", "1", "ubuntu-latest");
        let cancelled = Launch::new("a", "2", "ubuntu-latest");
        state.insert_launch(&swapped).await.unwrap();
        state.insert_launch(&cancelled).await.unwrap();

        assert!(
            state
                .mark_swapped(swapped.id, Some(Uuid::new_v4()))
                .await
                .unwrap()
        );
        assert!(!state.claim_cancel(&swapped).await.unwrap());

        assert!(state.claim_cancel(&cancelled).await.unwrap());
        assert!(
            !state
                .mark_swapped(cancelled.id, Some(Uuid::new_v4()))
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn launch_state_never_moves_backwards_or_reopens() {
        let state = State::memory().await.unwrap();
        let launch = Launch::new("a", "1", "ubuntu-latest");
        state.insert_launch(&launch).await.unwrap();
        let current = |state: &State| {
            let state = state.clone();
            async move { state.launch("a", launch.id).await.unwrap().unwrap().state }
        };

        assert!(
            state
                .advance_launch(launch.id, LaunchState::Connected)
                .await
                .unwrap()
        );
        assert!(
            !state
                .advance_launch(launch.id, LaunchState::Running)
                .await
                .unwrap()
        );
        assert_eq!(current(&state).await, LaunchState::Connected);

        assert!(
            state
                .close_launch(launch.id, LaunchState::Completed)
                .await
                .unwrap()
        );
        assert!(
            !state
                .advance_launch(launch.id, LaunchState::Connected)
                .await
                .unwrap()
        );
        assert!(
            !state
                .close_launch(launch.id, LaunchState::Failed)
                .await
                .unwrap()
        );
        assert_eq!(current(&state).await, LaunchState::Completed);
    }

    #[tokio::test]
    async fn launches_are_per_connection() {
        let state = State::memory().await.unwrap();
        let own = Launch::new("team-a", "1", "ubuntu-latest");
        let other = Launch::new("team-b", "2", "ubuntu-latest");
        state.insert_launch(&own).await.unwrap();
        state.insert_launch(&other).await.unwrap();

        let open = state.open_launches("team-a").await.unwrap();
        assert_eq!(open.iter().map(|l| l.id).collect::<Vec<_>>(), [own.id]);
        assert!(
            state
                .launch_by_external_id("team-a", "2")
                .await
                .unwrap()
                .is_none()
        );
        assert!(state.launch("team-a", other.id).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn closed_launches_are_not_open() {
        let state = State::memory().await.unwrap();
        let launch = Launch::new("a", "1", "ubuntu-latest");
        state.insert_launch(&launch).await.unwrap();
        assert!(
            state
                .close_launch(launch.id, LaunchState::Failed)
                .await
                .unwrap()
        );

        assert!(state.open_launches("a").await.unwrap().is_empty());
        let hour_ago = OffsetDateTime::now_utc() - Duration::hours(1);
        assert_eq!(
            state
                .failures_since("a", "ubuntu-latest", hour_ago)
                .await
                .unwrap(),
            1
        );
        assert_eq!(
            state
                .failures_since("a", "ubuntu-24.04-arm", hour_ago)
                .await
                .unwrap(),
            0
        );
    }

    #[tokio::test]
    async fn secrets_and_profiles_are_per_connection() {
        let state = State::memory().await.unwrap();
        state
            .put_secret("a", SecretKind::GitHubHook, "one")
            .await
            .unwrap();
        state
            .put_secret("a", SecretKind::GitHubHook, "two")
            .await
            .unwrap();
        let profile = Profile {
            systems: vec!["x86_64-linux".into()],
            features: vec!["kvm".into()],
            max_jobs: 4,
            ram_mb: Some(16000),
        };
        state
            .put_profile("a", "ubuntu-latest", &profile)
            .await
            .unwrap();

        assert_eq!(
            state
                .secret("a", SecretKind::GitHubHook)
                .await
                .unwrap()
                .as_deref(),
            Some("two")
        );
        assert_eq!(
            state.secret("b", SecretKind::GitHubHook).await.unwrap(),
            None
        );
        assert_eq!(
            state.secret("a", SecretKind::GradientHook).await.unwrap(),
            None
        );
        assert_eq!(
            state.profile("a", "ubuntu-latest").await.unwrap(),
            Some(profile)
        );
        assert_eq!(state.profile("b", "ubuntu-latest").await.unwrap(), None);
    }
}
