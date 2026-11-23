use crate::capacity::CapabilityProfile;
use crate::config::Connection;
use crate::gradient::GradientClient;
use crate::kinds::{Kind, apply_learned};
use crate::launcher::Launcher;
use crate::state::{Launch, State};
use std::sync::RwLock;
use time::OffsetDateTime;
use tokio::sync::{Mutex, Notify};
use url::Url;

pub struct ConnectionService {
    pub conn: Connection,
    pub public_url: Url,
    pub gradient: GradientClient,
    pub launcher: Launcher,
    pub state: State,
    pub wake: Notify,
    /// Pagination has single-instance affinity; restart resets this in-memory cursor.
    pub(crate) joint_preview_cursor: Mutex<Option<String>>,
    discovered_kinds: RwLock<Vec<Kind>>,
}

impl ConnectionService {
    pub(crate) fn starting_profile<'a>(
        &self,
        launch: &'a Launch,
        now: OffsetDateTime,
    ) -> Option<&'a CapabilityProfile> {
        let profile = launch.starting_profile(now)?;
        let spec = launch.build_intent.as_ref()?.kubernetes.as_ref()?;
        (launch.connection == self.conn.name
            && self
                .conn
                .worker_capabilities
                .permits(profile.registration_capabilities())
            && spec.gradient_url == *self.gradient.base_url()
            && spec.team == self.conn.team)
            .then_some(profile)
    }

    pub fn ensure_mutations_allowed(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.conn.is_preview(),
            "worker changes are disabled in build scaling preview"
        );
        Ok(())
    }

    pub fn new(
        conn: Connection,
        public_url: Url,
        gradient: GradientClient,
        launcher: Launcher,
        state: State,
    ) -> ConnectionService {
        let discovered_kinds = RwLock::new(launcher.initial_kinds());
        ConnectionService {
            conn,
            public_url,
            gradient,
            launcher,
            state,
            wake: Notify::new(),
            joint_preview_cursor: Mutex::new(None),
            discovered_kinds,
        }
    }

    pub fn endpoint(&self, kind: &str) -> String {
        let base = self.public_url.as_str().trim_end_matches('/');
        format!("{base}/c/{}/{kind}", self.conn.name)
    }

    pub fn set_kinds(&self, kinds: Vec<Kind>) {
        *self.discovered_kinds.write().expect("kinds lock") = kinds;
    }

    pub async fn kinds(&self) -> anyhow::Result<Vec<Kind>> {
        let mut kinds = self.discovered_kinds.read().expect("kinds lock").clone();
        let labels: Vec<String> = kinds.iter().map(|kind| kind.label.clone()).collect();
        for label in labels {
            if let Some(profile) = self.state.profile(&self.conn.name, &label).await? {
                apply_learned(&mut kinds, &label, profile);
            }
        }

        Ok(kinds)
    }
}
