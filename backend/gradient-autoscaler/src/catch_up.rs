use crate::events::{advance, finish_launch, record_connected_workers};
use crate::kubernetes::KubernetesLauncher;
use crate::launcher::{Launcher, Progress};
use crate::rest::status_of;
use crate::scaler::scale;
use crate::service::ConnectionService;
use crate::setup::setup;
use crate::state::LaunchState;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio::time::{MissedTickBehavior, sleep, timeout};

const DEBOUNCE: Duration = Duration::from_secs(2);
const OBSERVATION_BUDGET: Duration = Duration::from_secs(2);

pub async fn run_connection(svc: Arc<ConnectionService>, interval: Duration) {
    let (_stop, shutdown) = watch::channel(());
    let reconcile = run_reconciliation(svc.clone(), interval, shutdown.clone());
    if matches!(&svc.launcher, Launcher::Kubernetes(_)) {
        let recovery = recover_publications(svc, interval, shutdown);
        tokio::join!(reconcile, recovery);
    } else {
        reconcile.await;
    }
}

pub async fn run_reconciliation(
    svc: Arc<ConnectionService>,
    interval: Duration,
    mut shutdown: watch::Receiver<()>,
) {
    let stop = shutdown.changed();
    tokio::pin!(stop);
    let mut ticker = tokio::time::interval(interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    loop {
        let periodic = tokio::select! {
            biased;
            _ = &mut stop => return,
            periodic = async {
                tokio::select! {
                    _ = ticker.tick() => true,
                    () = svc.wake.notified() => false,
                }
            } => periodic,
        };
        if periodic {
            catch_up(&svc).await;
        } else {
            tokio::select! {
                biased;
                _ = &mut stop => return,
                () = sleep(DEBOUNCE) => {}
            }
            let _ = timeout(Duration::ZERO, svc.wake.notified()).await;
            reconcile_and_scale(&svc).await;
        }
    }
}

pub async fn recover_publications(
    svc: Arc<ConnectionService>,
    interval: Duration,
    mut shutdown: watch::Receiver<()>,
) {
    let mut idle_shutdown = shutdown.clone();
    let stop = idle_shutdown.changed();
    tokio::pin!(stop);
    let mut after = None;
    loop {
        let next = tokio::select! {
            biased;
            _ = &mut stop => return,
            next = svc.state.next_publication_recovery(&svc.conn.name, after) => next,
        };
        match next {
            Ok(Some(id)) => {
                after = Some(id);
                let result = KubernetesLauncher::recover_pod_publication_until(&svc, id, async {
                    let _ = shutdown.changed().await;
                })
                .await;
                match result {
                    Ok(true) => {
                        tracing::info!(connection = %svc.conn.name, launch = %id, "retired unpublished Kubernetes worker");
                        svc.wake.notify_one();
                    }
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(
                            connection = %svc.conn.name,
                            launch = %id,
                            http_status = status_of(&error).map(|status| status.as_u16()),
                            "recovering Kubernetes publication: {error:#}"
                        )
                    }
                }
            }
            Ok(None) => after = None,
            Err(error) => {
                tracing::warn!(connection = %svc.conn.name, "selecting Kubernetes publication for recovery: {error:#}")
            }
        }
        tokio::select! {
            biased;
            _ = &mut stop => return,
            () = sleep(interval) => {}
        }
    }
}

pub async fn catch_up(svc: &Arc<ConnectionService>) {
    setup(svc).await;
    if let Launcher::Kubernetes(kubernetes) = &svc.launcher {
        let (_, observation) = tokio::join!(
            reconcile_and_scale(svc),
            timeout(OBSERVATION_BUDGET, kubernetes.observe_publications(svc)),
        );
        match observation {
            Ok(Ok(())) => {}
            Ok(Err(error)) => {
                tracing::warn!(connection = %svc.conn.name, "observing Kubernetes publications: {error:#}")
            }
            Err(_) => {
                tracing::warn!(connection = %svc.conn.name, "Kubernetes publication observation timed out")
            }
        }
    } else {
        reconcile_and_scale(svc).await;
    }
}

async fn reconcile_and_scale(svc: &Arc<ConnectionService>) {
    if let Err(error) = reconcile(svc).await {
        tracing::warn!(connection = %svc.conn.name, "reconciling launches: {error:#}");
    }

    if let Err(error) = scale(svc).await {
        tracing::warn!(connection = %svc.conn.name, "scaling: {error:#}");
    }
}

async fn reconcile(svc: &ConnectionService) -> anyhow::Result<()> {
    if let Err(error) = record_connected_workers(svc).await {
        tracing::warn!(connection = %svc.conn.name, "reading team workers: {error:#}");
    }

    for launch in svc.state.open_launches(&svc.conn.name).await? {
        if launch.has_registration_intent {
            if let Launcher::Kubernetes(kubernetes) = &svc.launcher
                && let Err(error) = kubernetes
                    .recover_unpublished_registration(svc, &launch)
                    .await
            {
                tracing::warn!(connection = %svc.conn.name, launch = %launch.id, "recovering unpublished worker registration: {error:#}");
            }
            continue;
        }
        if launch.cleanup_outcome.is_some() {
            if let Err(error) = finish_launch(svc, &launch).await {
                tracing::warn!(connection = %svc.conn.name, external_id = %launch.external_id, "retrying launch cleanup: {error:#}");
            }
            continue;
        }
        let progress = match svc.launcher.progress(&launch).await {
            Ok(progress) => progress,
            Err(error) => {
                tracing::warn!(connection = %svc.conn.name, external_id = %launch.external_id, "reading launch progress: {error:#}");
                continue;
            }
        };
        let result = match progress {
            Progress::Ended => finish_launch(svc, &launch).await,
            Progress::Running => advance(svc, &launch, LaunchState::Running).await,
            Progress::Waiting => advance(svc, &launch, LaunchState::Queued).await,
        };
        if let Err(error) = result {
            tracing::warn!(connection = %svc.conn.name, external_id = %launch.external_id, "closing launch: {error:#}");
        }
    }

    Ok(())
}
