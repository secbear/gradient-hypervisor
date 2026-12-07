use crate::config::Connection;
use crate::gradient::{GradientClient, RegisteredWorker};
use crate::kinds::Profile;
use crate::launcher::Progress;
use crate::rest::status_of;
use crate::service::ConnectionService;
use crate::state::{Launch, LaunchState, State};
use reqwest::StatusCode;
use std::time::Duration;
use uuid::Uuid;

const LEARN_INTERVAL: Duration = Duration::from_secs(10);

pub async fn register_worker(
    state: &State,
    conn: &Connection,
    gradient: &GradientClient,
    launch: &Launch,
    display_name: &str,
) -> anyhow::Result<RegisteredWorker> {
    anyhow::ensure!(
        launch.connection == conn.name,
        "launch belongs to a different connection"
    );
    anyhow::ensure!(
        state.begin_registration(launch).await?,
        "registration is already claimed or launch is closing"
    );
    let registered = match gradient
        .register_team_worker_with_capabilities(&conn.team, display_name, conn.worker_capabilities)
        .await
    {
        Ok(registered) => registered,
        Err(error) => {
            if matches!(
                status_of(&error),
                Some(
                    StatusCode::BAD_REQUEST
                        | StatusCode::UNAUTHORIZED
                        | StatusCode::FORBIDDEN
                        | StatusCode::NOT_FOUND
                        | StatusCode::METHOD_NOT_ALLOWED
                        | StatusCode::UNPROCESSABLE_ENTITY
                        | StatusCode::TOO_MANY_REQUESTS
                )
            ) {
                state.finish_registration(launch).await?;
            }
            return Err(error);
        }
    };
    if let Err(error) = state.bind_worker(launch, registered.worker_id).await {
        match gradient
            .delete_team_worker(&conn.team, registered.worker_id)
            .await
        {
            Ok(()) => state.finish_registration(launch).await?,
            Err(cleanup) => {
                state
                    .fail_registration(launch, registered.worker_id)
                    .await
                    .map_err(|persist| {
                        persist.context(format!(
                            "issued worker {} requires cleanup after {cleanup:#}",
                            registered.worker_id
                        ))
                    })?;
            }
        }
        return Err(error);
    }
    Ok(registered)
}

pub async fn advance(
    svc: &ConnectionService,
    launch: &Launch,
    to: LaunchState,
) -> anyhow::Result<()> {
    svc.state.advance_launch(launch.id, to).await?;
    Ok(())
}

pub async fn finish_launch(svc: &ConnectionService, launch: &Launch) -> anyhow::Result<()> {
    let Some(launch) = svc.state.launch(&svc.conn.name, launch.id).await? else {
        return Ok(());
    };

    if !launch.state.is_open() {
        return Ok(());
    }

    let outcome = launch
        .cleanup_outcome
        .unwrap_or(if launch.state == LaunchState::Connected {
            LaunchState::Completed
        } else {
            LaunchState::Failed
        });
    anyhow::ensure!(
        svc.state.begin_cleanup(&launch, outcome).await?,
        "registration is pending or launch ownership changed"
    );
    if outcome == LaunchState::Cancelled
        && (svc.launcher.github().is_none()
            || svc.launcher.progress(&launch).await? != Progress::Ended)
    {
        svc.launcher.cancel(&launch).await?;
    }
    delete_worker(svc, &launch).await?;
    if outcome != LaunchState::Cancelled {
        svc.launcher.clean_up(&launch).await?;
    }
    if outcome == LaunchState::Failed {
        tracing::warn!(connection = %svc.conn.name, external_id = %launch.external_id, label = %launch.label, "launch ended before its worker connected");
    }
    svc.state.close_launch(launch.id, outcome).await?;
    Ok(())
}

async fn delete_worker(svc: &ConnectionService, launch: &Launch) -> anyhow::Result<()> {
    let Some(worker_id) = launch.worker_id else {
        return Ok(());
    };

    match svc
        .gradient
        .delete_team_worker(&svc.conn.team, worker_id)
        .await
    {
        Err(error) if status_of(&error) != Some(StatusCode::NOT_FOUND) => Err(error),
        _ => Ok(()),
    }
}

pub async fn learn_profile(svc: &ConnectionService, launch_id: Uuid) {
    let attempts = (svc.conn.max_lifetime + 600) / LEARN_INTERVAL.as_secs();
    for _ in 0..attempts {
        tokio::time::sleep(LEARN_INTERVAL).await;
        match svc.state.launch(&svc.conn.name, launch_id).await {
            Ok(Some(launch)) if launch.state < LaunchState::Connected => {}
            Ok(_) => return,
            Err(error) => tracing::warn!(connection = %svc.conn.name, "reading launch: {error:#}"),
        }

        if let Err(error) = record_connected_workers(svc).await {
            tracing::warn!(connection = %svc.conn.name, "reading team workers: {error:#}");
        }
    }
}

pub async fn record_connected_workers(svc: &ConnectionService) -> anyhow::Result<()> {
    let waiting: Vec<Launch> = svc
        .state
        .open_launches(&svc.conn.name)
        .await?
        .into_iter()
        .filter(|launch| {
            !launch.has_registration_intent
                && launch.worker_id.is_some()
                && launch.state < LaunchState::Connected
        })
        .collect();
    if waiting.is_empty() {
        return Ok(());
    }

    let workers = svc.gradient.team_workers(&svc.conn.team).await?;
    for launch in waiting {
        let worker_id = launch.worker_id.map(|id| id.to_string());
        let live = workers
            .iter()
            .find(|worker| Some(&worker.worker_id) == worker_id.as_ref())
            .and_then(|worker| worker.live.clone());
        if let Some(live) = live {
            let profile = Profile {
                systems: live.architectures,
                features: live.system_features,
                max_jobs: live.max_concurrent_builds,
                ram_mb: live.ram_total_mb,
            };
            svc.state
                .put_profile(&svc.conn.name, &launch.label, &profile)
                .await?;
            svc.state
                .advance_launch(launch.id, LaunchState::Connected)
                .await?;
            tracing::info!(connection = %svc.conn.name, label = %launch.label, ?profile, "worker connected; profile learned");
        }
    }

    Ok(())
}
