pub mod client;
pub mod pod;

use crate::config::{Kubernetes, Pool};
use crate::events::{finish_launch, learn_profile};
use crate::gradient::{
    RegistrationIntent, RegistrationResult, RegistrationStatus, WorkerRegistrationRequest,
    worker_server_url,
};
use crate::kinds::{Kind, Profile};
use crate::launcher::{Launcher, Progress};
use crate::service::ConnectionService;
use crate::setup::report;
use crate::state::{
    Launch, LaunchState, PublicationAcknowledgement, PublicationStage, PublicationTransition,
};
use anyhow::{Context, ensure};
use client::{KubernetesClient, KubernetesPublicationTarget, PublicationPodObservation};
use pod::{
    CONNECTION_LABEL, LAUNCH_LABEL, WorkerPod, nix_config, peers_secret, pod_launch_id, pod_name,
    progress_of,
};
use std::collections::HashSet;
use std::future::{Future, pending};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

const PENDING_LIMIT: Duration = Duration::minutes(30);

pub struct KubernetesLauncher {
    pub config: Kubernetes,
    pub client: KubernetesClient,
    observation_start: AtomicUsize,
}

struct PublicationPlan<'a> {
    pool: &'a Pool,
    server_url: String,
    target: KubernetesPublicationTarget,
}

impl KubernetesLauncher {
    pub fn new(config: Kubernetes, client: KubernetesClient) -> KubernetesLauncher {
        KubernetesLauncher {
            config,
            client,
            observation_start: AtomicUsize::new(0),
        }
    }

    pub fn kinds(&self) -> Vec<Kind> {
        self.config
            .pools
            .iter()
            .map(|(name, pool)| Kind {
                label: name.clone(),
                cost: 0,
                profile: Some(Profile {
                    systems: vec![pool.system.clone()],
                    features: pool.features.clone(),
                    max_jobs: pool.max_jobs,
                    ram_mb: None,
                }),
            })
            .collect()
    }

    pub fn allowed_kinds(&self) -> Vec<String> {
        self.config.pools.keys().cloned().collect()
    }

    pub async fn setup(&self, svc: &ConnectionService) -> Option<Vec<Kind>> {
        report(
            svc,
            "cleanup of leftover worker pods",
            "list and delete on pods in the namespace",
            self.remove_leftover_pods(svc).await,
        );
        None
    }

    pub async fn launch(
        &self,
        svc: &Arc<ConnectionService>,
        kinds: &[&Kind],
    ) -> anyhow::Result<()> {
        for kind in kinds {
            if !svc.accepting_launches() {
                break;
            }
            match self.start_pod(svc, kind).await {
                Ok(launch_id) => {
                    let learner = svc.clone();
                    tokio::spawn(async move { learn_profile(&learner, launch_id).await });
                }
                Err(error) => {
                    tracing::error!(connection = %svc.conn.name, pool = %kind.label, "starting worker pod: {error:#}")
                }
            }
        }

        Ok(())
    }

    pub async fn progress(&self, launch: &Launch) -> anyhow::Result<Progress> {
        let pod = self.client.pod(&launch.external_id).await?;
        let progress = progress_of(pod.as_ref());
        if progress == Progress::Waiting
            && OffsetDateTime::now_utc() - launch.dispatched_at > PENDING_LIMIT
        {
            tracing::warn!(pod = %launch.external_id, "worker pod is still pending after {PENDING_LIMIT}");
            return Ok(Progress::Ended);
        }

        Ok(progress)
    }

    pub async fn remove(&self, launch: &Launch) -> anyhow::Result<()> {
        self.client.delete_pod(&launch.external_id).await
    }

    pub(crate) async fn observe_publications(&self, svc: &ConnectionService) -> anyhow::Result<()> {
        let mut pending: Vec<_> = svc
            .state
            .open_launches(&svc.conn.name)
            .await?
            .into_iter()
            .filter_map(|launch| {
                let worker_id = launch.worker_id?;
                (launch.has_registration_intent
                    && launch.registration_pending
                    && launch.state == LaunchState::Dispatched
                    && !launch.swapped
                    && launch.cleanup_outcome.is_none()
                    && launch.external_id == pod_name(launch.id))
                .then_some((launch, worker_id))
            })
            .collect();
        let count = pending.len();
        if count > 1 {
            pending.rotate_left(self.observation_start.fetch_add(1, Ordering::Relaxed) % count);
        }
        for (launch, worker_id) in pending {
            let observation = async {
                let checkpoint = svc
                    .state
                    .registration_publication_checkpoint(&svc.conn.name, launch.id)
                    .await?
                    .context("publication checkpoint is missing")?;
                if checkpoint.pod_uid.is_some()
                    && !matches!(checkpoint.stage, PublicationStage::PublishingSecret)
                {
                    return Ok(None);
                }
                self.client
                    .observe_publication_pod(&checkpoint, &svc.conn.name, launch.id, worker_id)
                    .await
                    .map(Some)
            }
            .await;
            match observation {
                Ok(Some(observation)) => {
                    tracing::debug!(connection = %svc.conn.name, launch = %launch.id, ?observation, "observed unresolved Kubernetes publication")
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(connection = %svc.conn.name, launch = %launch.id, "observing unresolved Kubernetes publication: {error:#}")
                }
            }
        }
        Ok(())
    }

    pub(crate) async fn recover_unpublished_registration(
        &self,
        svc: &ConnectionService,
        launch: &Launch,
    ) -> anyhow::Result<()> {
        if launch.worker_id.is_some() {
            return Ok(());
        }
        let Some(_reservation) = svc.state.try_reserve_publication(launch.id) else {
            return Ok(());
        };
        ensure!(
            launch.external_id == pod_name(launch.id),
            "unexpected pod name for registration"
        );
        let stored = svc
            .state
            .stored_registration_intent(&svc.conn.name, launch.id)
            .await?
            .context("registration intent is missing")?;
        let intent = &stored.intent;
        ensure!(
            intent.team == svc.conn.team,
            "registration belongs to a different team"
        );
        svc.gradient.validate_registration_intent(intent)?;
        if !svc
            .state
            .begin_registration_retirement(launch, &stored)
            .await?
        {
            return Ok(());
        }
        let receipt = svc.gradient.delete_registration(intent).await?;
        if svc
            .state
            .finish_registration_retirement(launch, &stored, &receipt)
            .await?
        {
            tracing::info!(connection = %svc.conn.name, launch = %launch.id, "retired unpublished worker registration");
        }
        Ok(())
    }

    /// Recovers only a publication that never obtained permission to send its Secret.
    pub async fn recover_pod_publication(
        svc: &ConnectionService,
        launch_id: Uuid,
    ) -> anyhow::Result<bool> {
        Self::recover_pod_publication_until(svc, launch_id, pending()).await
    }

    pub(crate) async fn recover_pod_publication_until(
        svc: &ConnectionService,
        launch_id: Uuid,
        stop: impl Future<Output = ()>,
    ) -> anyhow::Result<bool> {
        let Launcher::Kubernetes(launcher) = &svc.launcher else {
            anyhow::bail!("publication recovery requires a Kubernetes launcher");
        };
        let Some(_reservation) = svc.state.try_reserve_publication(launch_id) else {
            return Ok(false);
        };
        let verify = async {
            let Some(launch) = svc.state.launch(&svc.conn.name, launch_id).await? else {
                return Ok(None);
            };
            let Some(worker_id) = launch.worker_id else {
                return Ok(None);
            };
            if !launch.registration_pending
                || launch.state != LaunchState::Dispatched
                || launch.swapped
                || launch.cleanup_outcome.is_some()
            {
                return Ok(None);
            }
            ensure!(
                launch.external_id == pod_name(launch.id),
                "unexpected Pod name for publication"
            );
            let Some(checkpoint) = svc
                .state
                .registration_publication_checkpoint(&svc.conn.name, launch.id)
                .await?
            else {
                return Ok(None);
            };
            if checkpoint.pod_uid.is_none()
                || matches!(checkpoint.stage, PublicationStage::PublishingSecret)
            {
                return Ok(None);
            }
            let pod_delete_accepted =
                matches!(checkpoint.stage, PublicationStage::PodDeleteAccepted);
            ensure!(
                pod_delete_accepted || launcher.client.publication_target()? == checkpoint.target,
                "publication recovery target changed"
            );
            let stored = svc
                .state
                .stored_registration_intent(&svc.conn.name, launch.id)
                .await?
                .context("registration intent is missing")?;
            let intent = &stored.intent;
            ensure!(
                intent.team == svc.conn.team,
                "registration belongs to a different team"
            );
            let receipt = svc.gradient.get_registration(intent).await?;
            ensure!(
                receipt.worker_id == worker_id && receipt.status != RegistrationStatus::Replaced,
                "publication recovery registration identity mismatch"
            );
            if !pod_delete_accepted {
                let observation = launcher
                    .client
                    .observe_publication_pod(&checkpoint, &svc.conn.name, launch.id, worker_id)
                    .await?;
                ensure!(
                    observation == PublicationPodObservation::MatchingPod,
                    "publication recovery cannot verify the Pod: {observation:?}"
                );
            }
            Ok(Some((launch, worker_id, checkpoint, stored)))
        };
        let verified = tokio::select! {
            biased;
            () = stop => return Ok(false),
            verified = verify => verified?,
        };
        let Some((launch, worker_id, checkpoint, stored)) = verified else {
            return Ok(false);
        };
        if !matches!(checkpoint.stage, PublicationStage::PodDeleteAccepted) {
            let pod_uid = checkpoint
                .pod_uid
                .as_deref()
                .context("publication Pod UID is missing")?;
            if matches!(checkpoint.stage, PublicationStage::Publishing)
                && !svc
                    .state
                    .advance_publication(
                        &launch,
                        worker_id,
                        &checkpoint.target,
                        pod_uid,
                        PublicationTransition::ClaimPodCleanup,
                    )
                    .await?
            {
                return Ok(false);
            }
            launcher
                .client
                .delete_publication_pod(&launch, pod_uid)
                .await?;
            if !svc
                .state
                .advance_publication(
                    &launch,
                    worker_id,
                    &checkpoint.target,
                    pod_uid,
                    PublicationTransition::AcceptPodDeletion,
                )
                .await?
            {
                return Ok(false);
            }
        }
        let receipt = svc.gradient.delete_registration(&stored.intent).await?;
        svc.state
            .finish_registration_retirement(&launch, &stored, &receipt)
            .await
    }

    async fn start_pod(&self, svc: &ConnectionService, kind: &Kind) -> anyhow::Result<Uuid> {
        let pool = self
            .config
            .pools
            .get(&kind.label)
            .with_context(|| format!("pool {} is not configured", kind.label))?;
        let launch_id = Uuid::new_v4();
        let launch = Launch {
            id: launch_id,
            ..Launch::new(&svc.conn.name, &pod_name(launch_id), &kind.label)
        };
        svc.state.insert_launch(&launch).await?;
        if let Err(error) = self.create_pod(svc, &launch, pool).await {
            if let Err(cleanup) = finish_launch(svc, &launch).await {
                tracing::warn!(connection = %svc.conn.name, pod = %launch.external_id, "cleaning up the failed launch: {cleanup:#}");
            }

            return Err(error);
        }

        tracing::info!(connection = %svc.conn.name, pod = %launch.external_id, pool = %kind.label, "started worker pod");
        Ok(launch_id)
    }

    async fn create_pod(
        &self,
        svc: &ConnectionService,
        launch: &Launch,
        pool: &Pool,
    ) -> anyhow::Result<()> {
        let display_name = format!(
            "k8s-{}-{}",
            launch.label,
            &launch.id.simple().to_string()[..8]
        );
        let server_url = worker_server_url(&svc.conn.gradient_url)?;
        let registered = crate::events::register_worker(
            &svc.state,
            &svc.conn,
            &svc.gradient,
            launch,
            &display_name,
        )
        .await?;
        let manifest = self
            .worker_pod(svc, launch, pool, &server_url, registered.worker_id)
            .manifest();
        let published = async {
            let pod = self.client.create_pod(&manifest).await?;
            let secret = peers_secret(&pod.metadata, registered.team, &registered.token);
            self.client.create_secret(&secret).await
        }
        .await;
        svc.state.finish_registration(launch).await?;
        published
    }

    /// Registers and publishes an inserted launch without completing its journal handoff.
    pub async fn register_and_publish_worker(
        svc: &ConnectionService,
        launch: &Launch,
    ) -> anyhow::Result<bool> {
        let Launcher::Kubernetes(launcher) = &svc.launcher else {
            anyhow::bail!("worker publication requires a Kubernetes launcher");
        };
        let Some(_reservation) = svc.state.try_reserve_publication(launch.id) else {
            return Ok(false);
        };
        let display_name = format!(
            "k8s-{}-{}",
            launch.label,
            &launch.id.simple().to_string()[..8]
        );
        let intent = svc
            .gradient
            .prepare_registration(
                &svc.conn.team,
                launch.id,
                &display_name,
                svc.conn.worker_capabilities,
            )
            .await?;
        let plan = launcher.publication_plan(svc, launch, &intent)?;
        if !svc
            .state
            .begin_receipted_registration(launch, &intent)
            .await?
        {
            return Ok(false);
        }
        let result = svc.gradient.put_registration(&intent).await?;
        launcher
            .publish_registration(svc, launch, &intent, &result, plan)
            .await
    }

    /// Records create acknowledgements without completing the registration or enabling recovery.
    pub async fn publish_registered_worker(
        svc: &ConnectionService,
        launch: &Launch,
        intent: &RegistrationIntent,
        result: &RegistrationResult,
    ) -> anyhow::Result<bool> {
        if !matches!(result, RegistrationResult::Created { .. }) {
            return Ok(false);
        }
        let Launcher::Kubernetes(launcher) = &svc.launcher else {
            anyhow::bail!("worker publication requires a Kubernetes launcher");
        };
        let plan = launcher.publication_plan(svc, launch, intent)?;
        let Some(_reservation) = svc.state.try_reserve_publication(launch.id) else {
            return Ok(false);
        };
        launcher
            .publish_registration(svc, launch, intent, result, plan)
            .await
    }

    fn publication_plan(
        &self,
        svc: &ConnectionService,
        launch: &Launch,
        intent: &RegistrationIntent,
    ) -> anyhow::Result<PublicationPlan<'_>> {
        ensure!(
            launch.connection == svc.conn.name
                && launch.external_id == pod_name(launch.id)
                && intent.team == svc.conn.team,
            "invalid Kubernetes publication launch or team"
        );
        svc.gradient.validate_registration_intent(intent)?;
        ensure!(
            intent.request
                == WorkerRegistrationRequest::new(
                    &intent.request.display_name,
                    svc.conn.worker_capabilities,
                ),
            "registration capabilities differ from the worker configuration"
        );
        let pool = self
            .config
            .pools
            .get(&launch.label)
            .context("publication pool is not configured")?;
        Ok(PublicationPlan {
            pool,
            server_url: worker_server_url(&intent.server_url)?,
            target: self.client.publication_target()?,
        })
    }

    async fn publish_registration(
        &self,
        svc: &ConnectionService,
        launch: &Launch,
        intent: &RegistrationIntent,
        result: &RegistrationResult,
        plan: PublicationPlan<'_>,
    ) -> anyhow::Result<bool> {
        let RegistrationResult::Created { registration, .. } = result else {
            return Ok(false);
        };
        let PublicationPlan {
            pool,
            server_url,
            target,
        } = plan;
        let worker_id = registration.id;
        let manifest = self
            .worker_pod(svc, launch, pool, &server_url, worker_id)
            .manifest();
        let request = self
            .client
            .publication_create_request("pods", &manifest)
            .await?;
        if !svc
            .state
            .begin_registration_publication(launch, intent, result, &target)
            .await?
        {
            return Ok(false);
        }
        let pod = self
            .client
            .create_publication_pod(request, launch, worker_id)
            .await?;
        svc.state
            .record_publication_acknowledgement(
                launch,
                worker_id,
                &target,
                PublicationAcknowledgement::Pod { uid: &pod.uid },
            )
            .await?;

        let secret = peers_secret(&pod, registration.peer_id, &registration.token);
        let request = self
            .client
            .publication_create_request("secrets", &secret)
            .await?;
        if !svc
            .state
            .advance_publication(
                launch,
                worker_id,
                &target,
                &pod.uid,
                PublicationTransition::PublishSecret,
            )
            .await?
        {
            return Ok(false);
        }
        let secret_uid = self.client.create_publication_secret(request, &pod).await?;
        svc.state
            .record_publication_acknowledgement(
                launch,
                worker_id,
                &target,
                PublicationAcknowledgement::Secret {
                    uid: &secret_uid,
                    owner_uid: &pod.uid,
                },
            )
            .await?;
        Ok(true)
    }

    fn worker_pod<'a>(
        &'a self,
        svc: &'a ConnectionService,
        launch: &'a Launch,
        pool: &'a Pool,
        server_url: &'a str,
        worker_id: Uuid,
    ) -> WorkerPod<'a> {
        WorkerPod {
            capabilities: svc.conn.worker_capabilities,
            connection: &svc.conn.name,
            launch_id: launch.id,
            pool_name: &launch.label,
            pool,
            cluster: &self.config,
            server_url,
            worker_id,
            idle_timeout: svc.conn.idle_timeout,
            max_lifetime: svc.conn.max_lifetime,
            nix_config: nix_config(
                &svc.conn.worker_substituters,
                &svc.conn.worker_trusted_public_keys,
            ),
        }
    }

    async fn remove_leftover_pods(&self, svc: &ConnectionService) -> anyhow::Result<()> {
        let open: HashSet<String> = svc
            .state
            .open_launches(&svc.conn.name)
            .await?
            .into_iter()
            .map(|launch| launch.id.to_string())
            .collect();
        let selector = format!("{CONNECTION_LABEL}={}", svc.conn.name);
        for pod in self.client.pods(&selector).await? {
            let launch = pod.metadata.labels.get(LAUNCH_LABEL);
            if launch.is_some_and(|launch| open.contains(launch)) {
                continue;
            }
            let labeled = launch.and_then(|label| label.parse::<Uuid>().ok());
            let named = pod_launch_id(&pod.metadata.name);
            let mut journaled = false;
            for id in named
                .into_iter()
                .chain(labeled.filter(|id| Some(*id) != named))
            {
                if svc.state.has_registration_intent(id).await? {
                    journaled = true;
                    break;
                }
            }
            if journaled {
                continue;
            }
            self.client.delete_pod(&pod.metadata.name).await?;
            tracing::info!(connection = %svc.conn.name, pod = %pod.metadata.name, "deleted leftover worker pod");
        }

        Ok(())
    }
}
