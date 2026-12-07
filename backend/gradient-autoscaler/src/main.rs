use anyhow::Context;
use clap::Parser;
use gradient_autoscaler::catch_up::{recover_publications, run_reconciliation};
use gradient_autoscaler::config::{Config, Connection, LauncherConfig};
use gradient_autoscaler::github::GitHubLauncher;
use gradient_autoscaler::github::client::GitHubClient;
use gradient_autoscaler::github::oidc::OidcVerifier;
use gradient_autoscaler::gradient::GradientClient;
use gradient_autoscaler::http::{App, router};
use gradient_autoscaler::kubernetes::KubernetesLauncher;
use gradient_autoscaler::kubernetes::client::KubernetesClient;
use gradient_autoscaler::launcher::Launcher;
use gradient_autoscaler::service::ConnectionService;
use gradient_autoscaler::state::State;
use std::fs::File;
use std::future::{Future, IntoFuture};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio::time::timeout;
use tracing_subscriber::EnvFilter;
use url::Url;

const RECOVERY_DRAIN_BUDGET: Duration = Duration::from_secs(45);

#[derive(Parser)]
#[command(version, about)]
struct Args {
    #[arg(long, env = "GRADIENT_AUTOSCALER_CONFIG")]
    config: PathBuf,
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    let config = Config::load(&Args::parse().config)?;
    std::fs::create_dir_all(&config.state_dir)
        .with_context(|| format!("creating state directory {}", config.state_dir.display()))?;
    let path = config.state_dir.join("state.lock");
    let owner = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)
        .with_context(|| format!("opening {}", path.display()))?;
    rustix::fs::flock(&owner, rustix::fs::FlockOperation::NonBlockingLockExclusive)
        .with_context(|| format!("taking exclusive ownership of {}", path.display()))?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run(config))
}

async fn run(config: Config) -> anyhow::Result<()> {
    let shutdown = shutdown_signal()?;
    let state = State::open(&config.state_dir.join("state.sqlite")).await?;

    let mut services = Vec::new();
    for conn in &config.connections {
        services.push(Arc::new(service(
            conn.clone(),
            &config.public_url,
            state.clone(),
        )?));
    }

    let (stop, mut http_shutdown) = watch::channel(());
    let listener = tokio::net::TcpListener::bind(config.listen)
        .await
        .with_context(|| format!("listening on {}", config.listen))?;
    let mut connections = JoinSet::new();
    let mut recovery = JoinSet::new();
    let interval = Duration::from_secs(config.catch_up_interval);
    let app = Arc::new(App::new(services.clone(), OidcVerifier::github()));
    tracing::info!(listen = %listener.local_addr()?, connections = services.len(), "gradient-autoscaler started");
    let server = axum::serve(listener, router(app))
        .with_graceful_shutdown(async move {
            let _ = http_shutdown.changed().await;
        })
        .into_future();
    tokio::pin!(server);
    let server_result = tokio::select! {
        biased;
        () = shutdown => None,
        result = async {
            for svc in &services {
                connections.spawn(run_reconciliation(svc.clone(), interval, stop.subscribe()));
                if matches!(&svc.launcher, Launcher::Kubernetes(_)) {
                    recovery.spawn(recover_publications(svc.clone(), interval, stop.subscribe()));
                }
            }
            (&mut server).await
        } => Some(result),
    };
    for svc in &services {
        svc.stop_launching();
    }
    stop.send_replace(());

    let http = async {
        match server_result {
            Some(result) => result,
            None => server.await,
        }
    };
    let drain_recovery = async move {
        while let Some(result) = recovery.join_next().await {
            if let Err(error) = result {
                tracing::error!(%error, "publication recovery task failed");
            }
        }
    };
    let drain = async {
        if timeout(RECOVERY_DRAIN_BUDGET, drain_recovery)
            .await
            .is_err()
        {
            tracing::warn!("shutdown deadline reached; abandoning unfinished publication recovery");
        }
    };
    let (result, ()) = tokio::join!(http, drain);
    result?;
    Ok(())
}

fn service(conn: Connection, public_url: &Url, state: State) -> anyhow::Result<ConnectionService> {
    let gradient = GradientClient::new(conn.gradient_url.clone(), read_secret(&conn.api_key_file)?);
    let launcher = match &conn.launcher {
        LauncherConfig::GitHubActions(github) => {
            let token = read_secret(&github.token_file)?;
            let client = GitHubClient::new(token, github.repository.clone());
            Launcher::GitHub(GitHubLauncher::new(github.clone(), client))
        }
        LauncherConfig::Kubernetes(kubernetes) => {
            let client = KubernetesClient::new(kubernetes)
                .with_context(|| format!("connection {}: Kubernetes API", conn.name))?;
            Launcher::Kubernetes(KubernetesLauncher::new(kubernetes.clone(), client))
        }
    };
    Ok(ConnectionService::new(
        conn,
        public_url.clone(),
        gradient,
        launcher,
        state,
    ))
}

fn read_secret(path: &Path) -> anyhow::Result<String> {
    let secret =
        std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
    Ok(secret.trim().to_owned())
}

fn shutdown_signal() -> anyhow::Result<impl Future<Output = ()>> {
    let mut terminate =
        signal(SignalKind::terminate()).context("installing the SIGTERM handler")?;
    let mut interrupt = signal(SignalKind::interrupt()).context("installing the SIGINT handler")?;
    Ok(async move {
        tokio::select! {
            _ = interrupt.recv() => {}
            _ = terminate.recv() => {}
        }
    })
}
