mod common;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use gradient_autoscaler::catch_up::{
    catch_up, recover_publications, run_connection, run_reconciliation,
};
use gradient_autoscaler::config::{LauncherConfig, WorkerCapabilities};
use gradient_autoscaler::github::oidc::OidcVerifier;
use gradient_autoscaler::gradient::{
    GradientClient, RegistrationIntent, RegistrationResult, RegistrationScope,
    WorkerRegistrationRequest,
};
use gradient_autoscaler::http::{App, router};
use gradient_autoscaler::kubernetes::KubernetesLauncher;
use gradient_autoscaler::kubernetes::client::{KubernetesClient, KubernetesPublicationTarget};
use gradient_autoscaler::kubernetes::pod::pod_name;
use gradient_autoscaler::launcher::Launcher;
use gradient_autoscaler::scaler::scale;
use gradient_autoscaler::service::ConnectionService;
use gradient_autoscaler::setup::setup;
use gradient_autoscaler::state::{Launch, LaunchState, State};
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection};
use std::sync::{Arc, OnceLock};
use std::time::{Duration as StdDuration, Instant};
use time::{Duration, OffsetDateTime};
use tower::ServiceExt;
use url::Url;
use uuid::Uuid;
use wiremock::matchers::{header, method, path, query_param};
use wiremock::{Mock, MockServer, Request as Received, ResponseTemplate};

const PODS: &str = "/api/v1/namespaces/ci/pods";
const SECRETS: &str = "/api/v1/namespaces/ci/secrets";
const REGISTRATIONS: &str = "/api/v1/teams/ops/workers/registrations";
const WORKER_ID: Uuid = Uuid::from_u128(7);

fn envelope(message: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({ "error": false, "message": message }))
}

async fn mount(
    server: &MockServer,
    verb: &str,
    route: &str,
    response: ResponseTemplate,
    times: Option<u64>,
) {
    let mock = Mock::given(method(verb))
        .and(path(route))
        .respond_with(response);
    match times {
        Some(times) => mock.expect(times).mount(server).await,
        None => mock.mount(server).await,
    }
}

async fn demand(server: &MockServer, builds: Value) {
    let body = json!({ "builds": builds, "network": 0, "secrets": 0, "eval": 0 });
    mount(
        server,
        "GET",
        "/api/v1/teams/ops/workers/demand",
        envelope(body),
        None,
    )
    .await;
}

async fn received(server: &MockServer, verb: &str, route: &str) -> Vec<Received> {
    server
        .received_requests()
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.method.as_str() == verb && r.url.path() == route)
        .collect()
}

fn json_of(request: &Received) -> Value {
    serde_json::from_slice(&request.body).unwrap()
}

fn pod(name: &str, phase: &str, waiting: Option<&str>) -> ResponseTemplate {
    let state = match waiting {
        Some(reason) => json!({ "waiting": { "reason": reason } }),
        None => json!({ "running": {} }),
    };
    ResponseTemplate::new(200).set_body_json(json!({
        "metadata": { "name": name, "uid": "uid-1" },
        "status": { "phase": phase, "containerStatuses": [{ "state": state }] },
    }))
}

async fn open_launch(
    svc: &gradient_autoscaler::service::ConnectionService,
    state: LaunchState,
) -> Launch {
    open_launch_since(svc, state, OffsetDateTime::now_utc()).await
}

async fn open_launch_since(
    svc: &gradient_autoscaler::service::ConnectionService,
    state: LaunchState,
    dispatched_at: OffsetDateTime,
) -> Launch {
    let id = Uuid::new_v4();
    let launch = Launch {
        id,
        state,
        worker_id: Some(Uuid::new_v4()),
        dispatched_at,
        ..Launch::new("ops", &format!("gradient-worker-{id}"), "x86")
    };
    svc.state.insert_launch(&launch).await.unwrap();
    launch
}

#[tokio::test]
async fn scale_starts_a_pod_whose_secret_holds_the_registered_token() {
    let server = MockServer::start().await;
    let mut config = common::kubernetes();
    config.pools.get_mut("x86").unwrap().pod_options = serde_json::from_value(json!({
        "volumes": [{"name": "fetch-auth", "secret": {"secretName": "worker-fetch-auth"}}],
        "volumeMounts": [{"name": "fetch-auth", "mountPath": "/creds", "readOnly": true}],
        "env": [{"name": "FETCH_MODE", "valueFrom": {"configMapKeyRef": {"name": "worker-config", "key": "mode"}}}]
    })).unwrap();
    let mut fixture = common::kubernetes_service_with_config(&server.uri(), config).await;
    Arc::get_mut(&mut fixture.svc)
        .unwrap()
        .conn
        .worker_capabilities = WorkerCapabilities {
        eval: false,
        secrets: false,
        exec: true,
        ..Default::default()
    };
    let svc = &fixture.svc;
    demand(
        &server,
        json!([{ "architecture": "x86_64-linux", "required_features": ["kvm"], "build_count": 3 }]),
    )
    .await;
    let team = Uuid::from_u128(5);
    let registered = envelope(json!({ "id": WORKER_ID, "peer_id": team, "token": "worker-token" }));
    mount(
        &server,
        "POST",
        "/api/v1/teams/ops/workers",
        registered,
        Some(1),
    )
    .await;
    Mock::given(method("POST"))
        .and(path(PODS))
        .and(header("Authorization", "Bearer service-account-token"))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "metadata": { "name": "created", "uid": "pod-uid", "labels": { "gradient.wavelens.io/connection": "ops" } },
        })))
        .expect(1)
        .mount(&server)
        .await;
    mount(
        &server,
        "POST",
        SECRETS,
        ResponseTemplate::new(201),
        Some(1),
    )
    .await;

    scale(svc).await.unwrap();

    let launches = svc.state.open_launches("ops").await.unwrap();
    assert_eq!(launches.len(), 1);
    let launch = &launches[0];
    assert_eq!(launch.label, "x86");
    assert!(!launch.swapped);

    let registration = json_of(&received(&server, "POST", "/api/v1/teams/ops/workers").await[0]);
    let worker_id = WORKER_ID.to_string();
    assert_eq!(launch.worker_id, Some(WORKER_ID));
    assert!(registration.get("worker_id").is_none());
    assert!(registration.get("token").is_none());
    assert_eq!(registration["enable_build"], true);
    assert_eq!(registration["enable_network"], true);
    assert_eq!(registration["enable_eval"], false);
    assert_eq!(registration["enable_secrets"], false);
    assert_eq!(registration["enable_exec"], true);

    let manifest = json_of(&received(&server, "POST", PODS).await[0]);
    assert_eq!(manifest["metadata"]["name"], launch.external_id);
    assert_eq!(
        manifest["metadata"]["labels"]["gradient.wavelens.io/launch"],
        launch.id.to_string()
    );
    let env = manifest["spec"]["containers"][0]["env"].as_array().unwrap();
    assert!(
        env.iter()
            .any(|var| var["name"] == "GRADIENT_WORKER_ID" && var["value"] == worker_id)
    );
    assert!(!manifest.to_string().contains("worker-token"));
    for (role, enabled) in [
        ("BUILD", "true"),
        ("NETWORK", "true"),
        ("EVAL", "false"),
        ("SECRETS", "false"),
        ("EXEC", "true"),
    ] {
        assert!(env.iter().any(|var| {
            var["name"] == format!("GRADIENT_WORKER_CAPABILITIES_{role}") && var["value"] == enabled
        }));
    }
    assert!(
        manifest["spec"]["volumes"].as_array().unwrap().contains(
            &json!({"name": "fetch-auth", "secret": {"secretName": "worker-fetch-auth"}})
        )
    );
    assert!(
        manifest["spec"]["containers"][0]["volumeMounts"]
            .as_array()
            .unwrap()
            .contains(&json!({"name": "fetch-auth", "mountPath": "/creds", "readOnly": true}))
    );
    assert!(env.iter().any(|var| var
        == &json!({
            "name": "FETCH_MODE",
            "valueFrom": {"configMapKeyRef": {"name": "worker-config", "key": "mode"}}
        })));

    let secret = json_of(&received(&server, "POST", SECRETS).await[0]);
    assert_eq!(
        secret["stringData"]["peers"],
        format!("{team}:worker-token\n")
    );
    assert_eq!(secret["metadata"]["ownerReferences"][0]["uid"], "pod-uid");
}

#[tokio::test]
async fn rejected_pod_unregisters_its_worker_and_records_no_launch() {
    let server = MockServer::start().await;
    let fixture = common::kubernetes_service(&server.uri()).await;
    demand(
        &server,
        json!([{ "architecture": "aarch64-linux", "required_features": [], "build_count": 1 }]),
    )
    .await;
    let registered =
        envelope(json!({ "id": WORKER_ID, "peer_id": Uuid::nil(), "token": "worker-token" }));
    mount(
        &server,
        "POST",
        "/api/v1/teams/ops/workers",
        registered,
        Some(1),
    )
    .await;
    mount(&server, "POST", PODS, ResponseTemplate::new(403), Some(1)).await;
    mount(
        &server,
        "POST",
        SECRETS,
        ResponseTemplate::new(201),
        Some(0),
    )
    .await;
    Mock::given(method("DELETE"))
        .and(path(format!("/api/v1/teams/ops/workers/{WORKER_ID}")))
        .respond_with(envelope(json!("deleted")))
        .expect(1)
        .mount(&server)
        .await;

    scale(&fixture.svc).await.unwrap();

    assert!(
        fixture
            .svc
            .state
            .open_launches("ops")
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn rejected_pod_releases_registration_after_temporary_sqlite_contention() {
    use sqlx::Connection as _;

    let server = MockServer::start().await;
    let mut fixture = common::kubernetes_service(&server.uri()).await;
    let file = tempfile::NamedTempFile::new().unwrap();
    let state = gradient_autoscaler::state::State::open(file.path())
        .await
        .unwrap();
    Arc::get_mut(&mut fixture.svc).unwrap().state = state;
    let options = sqlx::sqlite::SqliteConnectOptions::new().filename(file.path());
    let blocker = Arc::new(tokio::sync::Mutex::new(
        sqlx::SqliteConnection::connect_with(&options)
            .await
            .unwrap(),
    ));
    let (published, mut publications) = tokio::sync::mpsc::channel(1);
    let removals = Arc::new(std::sync::Mutex::new(Vec::new()));
    let api = axum::Router::new()
        .route(
            PODS,
            axum::routing::post({
                let blocker = blocker.clone();
                move |axum::Json(manifest): axum::Json<Value>| async move {
                    sqlx::query("BEGIN EXCLUSIVE")
                        .execute(&mut *blocker.lock().await)
                        .await
                        .unwrap();
                    let launch_id: Uuid =
                        manifest["metadata"]["labels"]["gradient.wavelens.io/launch"]
                            .as_str()
                            .unwrap()
                            .parse()
                            .unwrap();
                    published.send(launch_id).await.unwrap();
                    StatusCode::FORBIDDEN
                }
            }),
        )
        .route(
            &format!("{PODS}/{{pod}}"),
            axum::routing::delete({
                let removals = removals.clone();
                move |axum::extract::Path(pod): axum::extract::Path<String>| async move {
                    removals.lock().unwrap().push(pod);
                    StatusCode::OK
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let api_url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
    let api_server = tokio::spawn(async move { axum::serve(listener, api).await.unwrap() });
    let config = common::kubernetes();
    let mut token = tempfile::NamedTempFile::new().unwrap();
    std::io::Write::write_all(&mut token, b"service-account-token").unwrap();
    Arc::get_mut(&mut fixture.svc).unwrap().launcher =
        gradient_autoscaler::launcher::Launcher::Kubernetes(
            gradient_autoscaler::kubernetes::KubernetesLauncher::new(
                config,
                KubernetesClient::with_api_url(api_url, token.path().to_owned(), "ci"),
            ),
        );
    demand(
        &server,
        json!([{ "architecture": "aarch64-linux", "required_features": [], "build_count": 1 }]),
    )
    .await;
    mount(
        &server,
        "POST",
        "/api/v1/teams/ops/workers",
        envelope(json!({ "id": WORKER_ID, "peer_id": Uuid::nil(), "token": "worker-token" })),
        Some(1),
    )
    .await;
    mount(
        &server,
        "DELETE",
        &format!("/api/v1/teams/ops/workers/{WORKER_ID}"),
        envelope(json!("deleted")),
        Some(1),
    )
    .await;

    let svc = fixture.svc.clone();
    let mut scaling = tokio::spawn(async move { scale(&svc).await });
    let deadline = std::time::Duration::from_secs(10);
    let launch_id = tokio::time::timeout(deadline, async {
        tokio::select! {
            launch_id = publications.recv() => launch_id.expect("Pod handler sent the launch ID"),
            result = &mut scaling => panic!("scaling ended before Pod publication: {result:?}"),
        }
    })
    .await
    .expect("Pod publication reached the SQLite lock");
    tokio::time::sleep(std::time::Duration::from_secs(6)).await;
    sqlx::query("COMMIT")
        .execute(&mut *blocker.lock().await)
        .await
        .unwrap();
    tokio::time::timeout(deadline, scaling)
        .await
        .expect("cleanup finished after the lock was released")
        .unwrap()
        .unwrap();
    api_server.abort();

    let stored = fixture
        .svc
        .state
        .launch("ops", launch_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.state, LaunchState::Failed);
    assert_eq!(stored.worker_id, Some(WORKER_ID));
    assert!(!stored.registration_pending);
    assert!(
        fixture
            .svc
            .state
            .open_launches("ops")
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(*removals.lock().unwrap(), [stored.external_id]);
}

#[tokio::test]
async fn registration_refuses_a_closed_launch_before_creating_a_worker() {
    let server = MockServer::start().await;
    let fixture = common::kubernetes_service(&server.uri()).await;
    let svc = &fixture.svc;
    let launch = Launch::new("ops", "expired", "x86");
    svc.state.insert_launch(&launch).await.unwrap();
    svc.state
        .close_launch(launch.id, LaunchState::Failed)
        .await
        .unwrap();

    assert!(
        gradient_autoscaler::events::register_worker(
            &svc.state,
            &svc.conn,
            &svc.gradient,
            &launch,
            "Builder",
        )
        .await
        .is_err()
    );
    let stored = svc.state.launch("ops", launch.id).await.unwrap().unwrap();
    assert_eq!(stored.worker_id, None);
    assert_eq!(stored.state, LaunchState::Failed);
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn failed_registration_cleanup_retains_the_issued_worker_for_retry() {
    let server = MockServer::start().await;
    let fixture = common::kubernetes_service(&server.uri()).await;
    let svc = &fixture.svc;
    let launch = Launch::new("ops", "cleanup", "x86");
    svc.state.insert_launch(&launch).await.unwrap();
    assert!(svc.state.begin_registration(&launch).await.unwrap());
    svc.state
        .fail_registration(&launch, WORKER_ID)
        .await
        .unwrap();
    let worker_path = format!("/api/v1/teams/ops/workers/{WORKER_ID}");
    mount(
        &server,
        "DELETE",
        &worker_path,
        ResponseTemplate::new(500),
        Some(1),
    )
    .await;
    assert!(
        gradient_autoscaler::events::finish_launch(svc, &launch)
            .await
            .is_err()
    );
    let current = svc.state.launch("ops", launch.id).await.unwrap().unwrap();
    assert_eq!(current.worker_id, Some(WORKER_ID));
    assert_eq!(current.cleanup_outcome, Some(LaunchState::Failed));
    assert!(current.state.is_open());
    assert_eq!(svc.state.open_launches("ops").await.unwrap().len(), 1);
    server.reset().await;
    mount(
        &server,
        "DELETE",
        &worker_path,
        envelope(json!("deleted")),
        Some(1),
    )
    .await;
    mount(
        &server,
        "DELETE",
        &format!("{PODS}/{}", launch.external_id),
        ResponseTemplate::new(200),
        Some(1),
    )
    .await;
    gradient_autoscaler::events::finish_launch(svc, &launch)
        .await
        .unwrap();
    assert!(svc.state.open_launches("ops").await.unwrap().is_empty());
}

#[tokio::test]
async fn registration_rejection_releases_the_claim_but_an_ambiguous_failure_does_not() {
    for (status, pending) in [(403, false), (500, true)] {
        let server = MockServer::start().await;
        let fixture = common::kubernetes_service(&server.uri()).await;
        let svc = &fixture.svc;
        let launch = Launch::new("ops", "registration", "x86");
        svc.state.insert_launch(&launch).await.unwrap();
        mount(
            &server,
            "POST",
            "/api/v1/teams/ops/workers",
            ResponseTemplate::new(status),
            Some(1),
        )
        .await;
        assert!(
            gradient_autoscaler::events::register_worker(
                &svc.state,
                &svc.conn,
                &svc.gradient,
                &launch,
                "Builder"
            )
            .await
            .is_err()
        );
        let current = svc.state.launch("ops", launch.id).await.unwrap().unwrap();
        assert_eq!(current.registration_pending, pending);
        assert_eq!(current.worker_id, None);
        if pending {
            assert!(
                gradient_autoscaler::events::register_worker(
                    &svc.state,
                    &svc.conn,
                    &svc.gradient,
                    &launch,
                    "Builder"
                )
                .await
                .is_err()
            );
            assert!(
                !svc.state
                    .begin_cleanup(&current, LaunchState::Failed)
                    .await
                    .unwrap()
            );
        }
    }
}

#[tokio::test]
async fn registration_refuses_a_foreign_connection_before_creating_a_worker() {
    let server = MockServer::start().await;
    let fixture = common::kubernetes_service(&server.uri()).await;
    let svc = &fixture.svc;
    let launch = Launch::new("other", "foreign", "x86");
    svc.state.insert_launch(&launch).await.unwrap();
    assert!(
        gradient_autoscaler::events::register_worker(
            &svc.state,
            &svc.conn,
            &svc.gradient,
            &launch,
            "Builder",
        )
        .await
        .is_err()
    );
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn pending_pod_is_removed_once_demand_is_gone() {
    let server = MockServer::start().await;
    let fixture = common::kubernetes_service(&server.uri()).await;
    let svc = &fixture.svc;
    demand(&server, json!([])).await;
    let launch = open_launch(svc, LaunchState::Queued).await;
    let pod_path = format!("{PODS}/{}", launch.external_id);
    mount(
        &server,
        "DELETE",
        &pod_path,
        ResponseTemplate::new(200),
        Some(1),
    )
    .await;
    let worker_path = format!("/api/v1/teams/ops/workers/{}", launch.worker_id.unwrap());
    mount(
        &server,
        "DELETE",
        &worker_path,
        envelope(json!("deleted")),
        Some(1),
    )
    .await;

    scale(svc).await.unwrap();

    let stored = svc.state.launch("ops", launch.id).await.unwrap().unwrap();
    assert_eq!(stored.state, LaunchState::Cancelled);
}

#[tokio::test]
async fn catch_up_follows_pod_phases() {
    let server = MockServer::start().await;
    let fixture = common::kubernetes_service(&server.uri()).await;
    let svc = &fixture.svc;
    demand(&server, json!([])).await;
    let finished = open_launch(svc, LaunchState::Connected).await;
    let broken_image = open_launch(svc, LaunchState::Queued).await;
    let running = open_launch(svc, LaunchState::Running).await;
    let hour_ago = OffsetDateTime::now_utc() - Duration::hours(1);
    let never_scheduled = open_launch_since(svc, LaunchState::Queued, hour_ago).await;
    let open_pods: Vec<Value> = [&finished, &broken_image, &running, &never_scheduled]
        .iter()
        .map(|launch| json!({ "metadata": { "name": launch.external_id, "labels": { "gradient.wavelens.io/launch": launch.id.to_string() } } }))
        .collect();
    Mock::given(method("GET"))
        .and(path(PODS))
        .and(query_param(
            "labelSelector",
            "gradient.wavelens.io/connection=ops",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "items": open_pods })))
        .mount(&server)
        .await;
    mount(
        &server,
        "GET",
        "/api/v1/teams/ops/workers",
        envelope(json!([])),
        None,
    )
    .await;
    for (launch, phase, waiting) in [
        (&finished, "Succeeded", None),
        (&broken_image, "Pending", Some("ImagePullBackOff")),
        (&running, "Running", None),
        (&never_scheduled, "Pending", Some("ContainerCreating")),
    ] {
        let pod_path = format!("{PODS}/{}", launch.external_id);
        mount(
            &server,
            "GET",
            &pod_path,
            pod(&launch.external_id, phase, waiting),
            None,
        )
        .await;
        let removals = if launch.id == running.id { 0 } else { 1 };
        mount(
            &server,
            "DELETE",
            &pod_path,
            ResponseTemplate::new(200),
            Some(removals),
        )
        .await;
        let worker_path = format!("/api/v1/teams/ops/workers/{}", launch.worker_id.unwrap());
        mount(
            &server,
            "DELETE",
            &worker_path,
            envelope(json!("deleted")),
            Some(removals),
        )
        .await;
    }

    catch_up(svc).await;

    let state = |id| async move { svc.state.launch("ops", id).await.unwrap().unwrap().state };
    assert_eq!(state(finished.id).await, LaunchState::Completed);
    assert_eq!(state(broken_image.id).await, LaunchState::Failed);
    assert_eq!(state(running.id).await, LaunchState::Running);
    assert_eq!(state(never_scheduled.id).await, LaunchState::Failed);
}

#[tokio::test]
async fn api_server_path_prefix_is_kept() {
    let server = MockServer::start().await;
    let mut token = tempfile::NamedTempFile::new().unwrap();
    std::io::Write::write_all(&mut token, b"t").unwrap();
    let client = |prefix, token_file: &std::path::Path, namespace| {
        let api = Url::parse(&format!("{}{prefix}", server.uri())).unwrap();
        KubernetesClient::with_api_url(api, token_file.to_owned(), namespace)
    };
    let configured = client("/k8s/clusters/c%2F1/", token.path(), "ci");
    Mock::given(method("GET"))
        .and(path("/k8s/clusters/c%2F1/api/v1/namespaces/ci/pods/p"))
        .respond_with(pod("p", "Running", None))
        .expect(1)
        .mount(&server)
        .await;

    assert!(configured.pod("p").await.unwrap().is_some());
    let target = configured.publication_target().unwrap();
    assert_eq!(
        target,
        client(
            "/k8s/clusters/c%2F1",
            "/unused/rotated-token".as_ref(),
            "ci"
        )
        .publication_target()
        .unwrap()
    );
    for (prefix, namespace) in [
        ("/k8s/clusters/c-2", "ci"),
        ("/k8s/clusters/c%2F1", "other"),
    ] {
        assert_ne!(
            target,
            client(prefix, token.path(), namespace)
                .publication_target()
                .unwrap()
        );
    }
}

#[test]
fn publication_target_rejects_unsafe_api_urls_and_invalid_namespaces() {
    for (api, namespace) in [
        ("https://user:password@kubernetes.example.com/", "ci"),
        ("https://kubernetes.example.com/?key=credential", "ci"),
        ("https://kubernetes.example.com/#fragment", "ci"),
        ("http://kubernetes.example.com/", "ci"),
        ("file:///tmp/kubernetes", "ci"),
        ("https://kubernetes.example.com/", "ci/../other"),
    ] {
        let client =
            KubernetesClient::with_api_url(api.parse().unwrap(), "unused".into(), namespace);
        assert!(client.publication_target().is_err());
    }
}

#[tokio::test]
async fn setup_deletes_pods_without_an_open_launch() {
    let server = MockServer::start().await;
    let fixture = common::kubernetes_service(&server.uri()).await;
    let svc = &fixture.svc;
    let kept = open_launch(svc, LaunchState::Running).await;
    let pods = json!({ "items": [
        { "metadata": { "name": kept.external_id, "labels": { "gradient.wavelens.io/launch": kept.id.to_string() } } },
        { "metadata": { "name": "gradient-worker-lost", "labels": { "gradient.wavelens.io/launch": Uuid::new_v4().to_string() } } },
    ] });
    mount(
        &server,
        "GET",
        PODS,
        ResponseTemplate::new(200).set_body_json(pods),
        None,
    )
    .await;
    mount(
        &server,
        "DELETE",
        &format!("{PODS}/gradient-worker-lost"),
        ResponseTemplate::new(200),
        Some(1),
    )
    .await;
    mount(
        &server,
        "DELETE",
        &format!("{PODS}/{}", kept.external_id),
        ResponseTemplate::new(200),
        Some(0),
    )
    .await;

    setup(svc).await;
}

#[tokio::test]
async fn github_endpoints_do_not_exist_for_a_kubernetes_connection() {
    let server = MockServer::start().await;
    let fixture = common::kubernetes_service(&server.uri()).await;
    let app = Arc::new(App::new(
        vec![fixture.svc.clone()],
        OidcVerifier::new("https://issuer.invalid"),
    ));

    for endpoint in ["github", "swap"] {
        let request = Request::post(format!("/c/ops/{endpoint}"))
            .header("Content-Type", "application/json")
            .body(Body::from(
                r#"{"token":"t","launch_id":"00000000-0000-0000-0000-000000000000"}"#,
            ))
            .unwrap();
        let status = router(app.clone()).oneshot(request).await.unwrap().status();
        assert_eq!(status, StatusCode::NOT_FOUND, "{endpoint}");
    }
}

#[tokio::test]
async fn a_journal_owned_launch_cannot_use_legacy_registration_or_provider_cleanup() {
    use gradient_autoscaler::events::{finish_launch, register_worker};

    let server = MockServer::start().await;
    let fixture = common::kubernetes_service(&server.uri()).await;
    let svc = &fixture.svc;
    let (launch, intent) = unpublished_registration(&svc.state, &server.uri(), "ops").await;
    assert!(
        register_worker(&svc.state, &svc.conn, &svc.gradient, &launch, "Builder")
            .await
            .is_err()
    );
    assert!(finish_launch(svc, &launch).await.is_err());
    assert!(server.received_requests().await.unwrap().is_empty());
    let stored = svc.state.launch("ops", launch.id).await.unwrap().unwrap();
    assert!(stored.registration_pending);
    assert!(stored.cleanup_outcome.is_none());
    assert!(stored.state.is_open());
    assert_eq!(
        svc.state
            .registration_intent("ops", launch.id)
            .await
            .unwrap(),
        Some(intent)
    );
}

fn registration_fixture(origin: &str, team: &str) -> (Launch, RegistrationIntent) {
    let id = Uuid::new_v4();
    let launch = Launch {
        id,
        ..Launch::new("ops", &pod_name(id), "x86")
    };
    let intent = RegistrationIntent::new(
        id,
        Url::parse(origin).unwrap(),
        team,
        RegistrationScope {
            team_id: Uuid::new_v4(),
            api_key_id: Uuid::new_v4(),
            user_id: Uuid::new_v4(),
        },
        WorkerRegistrationRequest::new(
            format!("k8s-x86-{}", &id.simple().to_string()[..8]),
            WorkerCapabilities::default(),
        ),
    )
    .unwrap();
    (launch, intent)
}

async fn unpublished_registration(
    state: &State,
    origin: &str,
    team: &str,
) -> (Launch, RegistrationIntent) {
    let (launch, intent) = registration_fixture(origin, team);
    state.insert_launch(&launch).await.unwrap();
    assert!(
        state
            .begin_receipted_registration(&launch, &intent)
            .await
            .unwrap()
    );
    (launch, intent)
}

fn created_registration_message(intent: &RegistrationIntent) -> Value {
    json!({
        "state": "created",
        "receipt": {
            "request_id": intent.request_id, "worker_id": WORKER_ID, "peer_id": intent.scope.team_id,
            "registered_at": "2026-01-02T03:04:05", "registration_status": "current"
        },
        "registration": {
            "id": WORKER_ID, "peer_id": intent.scope.team_id, "name": intent.request.display_name,
            "url": "", "token": "worker-token", "nixos_configuration": ""
        }
    })
}

fn created_registration(intent: &RegistrationIntent) -> RegistrationResult {
    serde_json::from_value(created_registration_message(intent)).unwrap()
}

async fn mount_registration(
    server: &MockServer,
    intent: &RegistrationIntent,
    result: ResponseTemplate,
) {
    mount(
        server,
        "GET",
        &format!("{REGISTRATIONS}/scope"),
        envelope(json!(intent.scope)),
        Some(1),
    )
    .await;
    mount(
        server,
        "PUT",
        &format!("{REGISTRATIONS}/{}", intent.request_id),
        result,
        Some(1),
    )
    .await;
}

async fn pause_before_secret_authorization(db: &mut SqliteConnection) {
    sqlx::query(
        "CREATE TRIGGER pause_secret BEFORE UPDATE OF handoff ON worker_registration_intent
         WHEN NEW.handoff = 'publishing_secret' BEGIN SELECT RAISE(IGNORE); END",
    )
    .execute(db)
    .await
    .unwrap();
}

fn publication_pod(launch: &Launch, uid: &str, worker: Uuid) -> Value {
    json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {
            "name": launch.external_id, "namespace": "ci", "uid": uid,
            "labels": { "gradient.wavelens.io/connection": "ops", "gradient.wavelens.io/launch": launch.id },
        },
        "spec": { "containers": [{ "name": "worker", "env": [{
            "name": "GRADIENT_WORKER_ID", "value": worker,
        }] }] },
    })
}

fn recovery_receipt(intent: &RegistrationIntent, worker: Uuid, status: &str) -> ResponseTemplate {
    envelope(json!({
        "request_id": intent.request_id, "worker_id": worker, "peer_id": intent.scope.team_id,
        "registered_at": "2026-01-02T03:04:05", "registration_status": status,
    }))
}

fn publication_target(
    svc: &gradient_autoscaler::service::ConnectionService,
) -> KubernetesPublicationTarget {
    let gradient_autoscaler::launcher::Launcher::Kubernetes(launcher) = &svc.launcher else {
        panic!("expected Kubernetes launcher");
    };
    launcher.client.publication_target().unwrap()
}

#[tokio::test]
async fn catch_up_claims_retirement_before_deleting_the_registration() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let fixture = common::kubernetes_service(&origin).await;
    let state = fixture.svc.state.clone();
    let (launch, intent) = unpublished_registration(&state, &origin, "ops").await;
    let result = created_registration(&intent);
    let target = publication_target(&fixture.svc);
    let (attempted, mut publication) = tokio::sync::mpsc::channel(1);
    let api = axum::Router::new().route(
        &format!("/api/v1/teams/ops/workers/registrations/{}", launch.id),
        axum::routing::delete(move || async move {
            let allowed = state
                .begin_registration_publication(&launch, &intent, &result, &target)
                .await;
            attempted.send(allowed).await.unwrap();
            StatusCode::NOT_FOUND
        }),
    );
    let server = tokio::spawn(async move { axum::serve(listener, api).await.unwrap() });
    catch_up(&fixture.svc).await;
    assert!(!publication.try_recv().unwrap().unwrap());
    server.abort();
}

#[tokio::test]
async fn catch_up_cannot_retire_a_registration_while_its_put_is_in_flight() {
    use axum::http::Method;
    use axum::middleware::{Next, from_fn};
    use axum::routing::{get, put};
    use tokio::sync::oneshot;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", listener.local_addr().unwrap());
    let fixture = common::kubernetes_service(&origin).await;
    let svc = &fixture.svc;
    let (launch, intent) = registration_fixture(&origin, "ops");
    svc.state.insert_launch(&launch).await.unwrap();
    let (started, put_started) = oneshot::channel();
    let (release, allow_response) = oneshot::channel();
    let gate = Arc::new(std::sync::Mutex::new(Some((started, allow_response))));
    let (record_write, mut writes) = tokio::sync::mpsc::unbounded_channel();
    let scope = intent.scope;
    let receipt_route = format!("{REGISTRATIONS}/{}", launch.id);
    let api = axum::Router::new()
        .route(
            &format!("{REGISTRATIONS}/scope"),
            get(move || async move { axum::Json(json!({"error": false, "message": scope})) }),
        )
        .route(
            &receipt_route,
            put(move || {
                let (started, allow_response) = gate.lock().unwrap().take().unwrap();
                async move {
                    started.send(()).unwrap();
                    allow_response.await.unwrap();
                    StatusCode::INTERNAL_SERVER_ERROR
                }
            })
            .delete(|| async { StatusCode::NOT_FOUND }),
        )
        .fallback(|| async { StatusCode::NOT_FOUND })
        .layer(from_fn(move |request: Request<Body>, next: Next| {
            let record_write = record_write.clone();
            async move {
                if !request.method().is_safe() {
                    record_write
                        .send((request.method().clone(), request.uri().path().to_owned()))
                        .unwrap();
                }
                next.run(request).await
            }
        }));
    let server = tokio::spawn(async move { axum::serve(listener, api).await.unwrap() });
    let publication = KubernetesLauncher::register_and_publish_worker(svc, &launch);
    tokio::pin!(publication);
    tokio::time::timeout(StdDuration::from_secs(10), async {
        tokio::select! {
            started = put_started => started.unwrap(),
            result = &mut publication => panic!("publication ended before PUT: {result:?}"),
        }
        assert_eq!(
            writes.try_recv().unwrap(),
            (Method::PUT, receipt_route.clone())
        );
        assert_eq!(
            svc.state
                .registration_intent("ops", launch.id)
                .await
                .unwrap(),
            Some(intent)
        );
        catch_up(svc).await;
        assert!(writes.try_recv().is_err());
        assert!(
            !KubernetesLauncher::register_and_publish_worker(svc, &launch)
                .await
                .unwrap()
        );
        release.send(()).unwrap();
        assert!(publication.await.is_err());
        assert!(writes.try_recv().is_err());

        catch_up(svc).await;
        assert_eq!(writes.try_recv().unwrap(), (Method::DELETE, receipt_route));
        assert!(writes.try_recv().is_err());
        let saved = svc.state.launch("ops", launch.id).await.unwrap().unwrap();
        assert!(saved.registration_pending);
        assert_eq!(saved.worker_id, None);
        assert_eq!(saved.state, LaunchState::Dispatched);
    })
    .await
    .unwrap();
    server.abort();
}

#[tokio::test]
async fn registration_without_fresh_credentials_does_not_publish() {
    let server = MockServer::start().await;
    for status in [StatusCode::OK, StatusCode::NOT_FOUND] {
        server.reset().await;
        let fixture = common::kubernetes_service(&server.uri()).await;
        let svc = &fixture.svc;
        let (launch, intent) = registration_fixture(&server.uri(), "ops");
        svc.state.insert_launch(&launch).await.unwrap();
        let result = if status.is_success() {
            envelope(
                json!({"state": "existing", "receipt": created_registration_message(&intent)["receipt"]}),
            )
        } else {
            ResponseTemplate::new(status.as_u16())
        };
        mount_registration(&server, &intent, result).await;

        let result = KubernetesLauncher::register_and_publish_worker(svc, &launch).await;
        if status.is_success() {
            assert!(!result.unwrap());
        } else {
            assert!(result.is_err());
        }
        let saved = svc.state.launch("ops", launch.id).await.unwrap().unwrap();
        assert!(saved.registration_pending);
        assert_eq!(saved.worker_id, None);
        assert_eq!(
            svc.state
                .registration_intent("ops", launch.id)
                .await
                .unwrap(),
            Some(intent)
        );
        assert_eq!(server.received_requests().await.unwrap().len(), 2);
        server.verify().await;
    }
}

#[tokio::test]
async fn catch_up_retires_only_confirmed_unpublished_registrations_after_reopening_state() {
    let server = MockServer::start().await;
    let file = tempfile::NamedTempFile::new().unwrap();
    let state = State::open(file.path()).await.unwrap();
    let (launch, intent) = unpublished_registration(&state, &server.uri(), "ops").await;
    let (other_team, _) = unpublished_registration(&state, &server.uri(), "other").await;
    let (other_origin, _) =
        unpublished_registration(&state, "https://elsewhere.invalid/", "ops").await;
    let (inconsistent, _) = unpublished_registration(&state, &server.uri(), "ops").await;
    let (publishing, publishing_intent) =
        unpublished_registration(&state, &server.uri(), "ops").await;
    let mut fixture = common::kubernetes_service(&server.uri()).await;
    let target = KubernetesClient::with_api_url(
        format!("{}/original-gateway", server.uri())
            .parse()
            .unwrap(),
        "unused".into(),
        "ci",
    )
    .publication_target()
    .unwrap();
    assert!(
        state
            .begin_registration_publication(
                &publishing,
                &publishing_intent,
                &created_registration(&publishing_intent),
                &target,
            )
            .await
            .unwrap()
    );
    let mut db = SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(file.path()))
        .await
        .unwrap();
    sqlx::query("UPDATE launch SET registration_pending = 0 WHERE id = ?")
        .bind(inconsistent.id.to_string())
        .execute(&mut db)
        .await
        .unwrap();
    sqlx::query(
        "UPDATE worker_registration_intent SET intent = char(10) || intent WHERE launch_id = ?",
    )
    .bind(launch.id.to_string())
    .execute(&mut db)
    .await
    .unwrap();
    drop(state);
    let reopen = async || {
        let mut fixture = common::kubernetes_service(&server.uri()).await;
        Arc::get_mut(&mut fixture.svc).unwrap().state = State::open(file.path()).await.unwrap();
        fixture
    };
    Arc::get_mut(&mut fixture.svc).unwrap().state = State::open(file.path()).await.unwrap();
    demand(&server, json!([])).await;
    mount(&server, "GET", PODS, ResponseTemplate::new(200).set_body_json(json!({ "items": [
        { "metadata": { "name": launch.external_id } },
        { "metadata": { "name": "unexpected-pod", "labels": { "gradient.wavelens.io/launch": launch.id } } }
    ] })), None).await;

    let route = format!("/api/v1/teams/ops/workers/registrations/{}", launch.id);
    let receipt = |status: &str| {
        envelope(json!({
            "request_id": launch.id, "worker_id": WORKER_ID, "peer_id": intent.scope.team_id,
            "registered_at": "2026-01-02T03:04:05", "registration_status": status,
        }))
    };
    for (response, reject_close, closed) in [
        (ResponseTemplate::new(404), false, false),
        (ResponseTemplate::new(409), false, false),
        (ResponseTemplate::new(503), false, false),
        (receipt("current"), false, false),
        (receipt("deleted"), true, false),
        (receipt("deleted"), false, true),
    ] {
        if reject_close {
            sqlx::query("CREATE TRIGGER reject_close BEFORE UPDATE ON launch WHEN NEW.state = 'failed' BEGIN SELECT RAISE(ABORT, 'close rejected'); END")
                .execute(&mut db).await.unwrap();
        }
        let _retirement = Mock::given(method("DELETE"))
            .and(path(&route))
            .and(query_param("team_id", intent.scope.team_id.to_string()))
            .and(query_param(
                "api_key_id",
                intent.scope.api_key_id.to_string(),
            ))
            .and(query_param("user_id", intent.scope.user_id.to_string()))
            .respond_with(response)
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        catch_up(&fixture.svc).await;
        let stored = fixture
            .svc
            .state
            .launch("ops", launch.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            stored.state,
            if closed {
                LaunchState::Failed
            } else {
                LaunchState::Dispatched
            }
        );
        assert_eq!(stored.registration_pending, !closed);
        assert!(stored.worker_id.is_none());
        if reject_close {
            drop(fixture);
            sqlx::query("DROP TRIGGER reject_close")
                .execute(&mut db)
                .await
                .unwrap();
            fixture = reopen().await;
        }
    }
    let svc = &fixture.svc;
    catch_up(svc).await;
    let published_or_unknown = svc
        .state
        .launch("ops", publishing.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(published_or_unknown.state, LaunchState::Dispatched);
    assert_eq!(published_or_unknown.worker_id, Some(WORKER_ID));
    assert!(published_or_unknown.registration_pending);
    assert_eq!(
        svc.state
            .registration_publication_target("ops", publishing.id)
            .await
            .unwrap(),
        Some(target.clone())
    );
    assert!(
        !svc.state
            .begin_registration_publication(
                &publishing,
                &publishing_intent,
                &created_registration(&publishing_intent),
                &target,
            )
            .await
            .unwrap()
    );
    for pending in [other_team, other_origin] {
        assert!(
            svc.state
                .launch("ops", pending.id)
                .await
                .unwrap()
                .unwrap()
                .registration_pending
        );
        let handoff: String = sqlx::query_scalar(
            "SELECT handoff FROM worker_registration_intent WHERE launch_id = ?",
        )
        .bind(pending.id.to_string())
        .fetch_one(&mut db)
        .await
        .unwrap();
        assert_eq!(handoff, "unpublished");
    }
    let untouched = svc
        .state
        .launch("ops", inconsistent.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(untouched.state, LaunchState::Dispatched);
    assert!(untouched.cleanup_outcome.is_none());
    assert_eq!(
        svc.state
            .registration_intent("ops", launch.id)
            .await
            .unwrap(),
        Some(intent)
    );
    assert_eq!(
        svc.state
            .failures_since("ops", "x86", OffsetDateTime::UNIX_EPOCH)
            .await
            .unwrap(),
        1
    );
    let requests = server.received_requests().await.unwrap();
    let deletes: Vec<_> = requests
        .iter()
        .filter(|request| request.method.as_str() == "DELETE")
        .collect();
    assert_eq!(deletes.len(), 6);
    for request in requests {
        let method = request.method.as_str();
        let path = request.url.path();
        assert!(
            matches!(
                (method, path),
                (
                    "GET",
                    PODS | "/api/v1/teams/ops/webhooks" | "/api/v1/teams/ops/workers/demand"
                )
            ) || (method == "DELETE" && path == route),
            "unexpected request: {method} {path}"
        );
    }
}

#[tokio::test]
#[ignore = "requires the disposable Kind fixture in nix/tests/kubernetes-publication.sh"]
async fn publication_against_real_kubernetes() -> anyhow::Result<()> {
    let api = Url::parse(&std::env::var("GRADIENT_PUBLICATION_TEST_API")?)?;
    anyhow::ensure!(
        api.scheme() == "https" && api.host_str() == Some("127.0.0.1") && api.port().is_some(),
        "publication fixture requires a loopback HTTPS API"
    );
    let namespace = std::env::var("GRADIENT_PUBLICATION_TEST_NAMESPACE")?;
    let secret_uid_file = std::env::var("GRADIENT_PUBLICATION_TEST_SECRET_UID")?;
    anyhow::ensure!(
        namespace.starts_with("gradient-receipt-") && namespace.ends_with("-workers"),
        "publication fixture requires a disposable worker namespace"
    );

    let mut config = common::kubernetes();
    config.api_server = Some(api);
    config.namespace = namespace;
    config.ca_file = Some(std::env::var("GRADIENT_PUBLICATION_TEST_CA")?.into());
    config.token_file = std::env::var("GRADIENT_PUBLICATION_TEST_TOKEN")?.into();
    config.pools.get_mut("x86").unwrap().node_selector = [(
        "gradient.wavelens.io/fixture".into(),
        "never-schedule".into(),
    )]
    .into();
    let client = KubernetesClient::new(&config)?;

    let gradient = MockServer::start().await;
    let origin = gradient.uri();
    let conn = common::connection("ops", &origin, LauncherConfig::Kubernetes(config.clone()));
    let file = tempfile::NamedTempFile::new()?;
    let svc = ConnectionService::new(
        conn,
        Url::parse(common::PUBLIC_URL)?,
        GradientClient::new(Url::parse(&origin)?, "unused".into()),
        Launcher::Kubernetes(KubernetesLauncher::new(config, client)),
        State::open(file.path()).await?,
    );
    let (launch, intent) = registration_fixture(&origin, "ops");
    svc.state.insert_launch(&launch).await?;
    mount_registration(
        &gradient,
        &intent,
        envelope(created_registration_message(&intent)),
    )
    .await;
    assert!(KubernetesLauncher::register_and_publish_worker(&svc, &launch).await?);
    let saved = svc.state.launch("ops", launch.id).await?.unwrap();
    assert!(saved.registration_pending);
    assert_eq!(saved.worker_id, Some(WORKER_ID));

    let Launcher::Kubernetes(launcher) = &svc.launcher else {
        unreachable!()
    };
    let pod = launcher.client.pod(&launch.external_id).await?.unwrap();
    let options = SqliteConnectOptions::new().filename(file.path());
    let mut db = SqliteConnection::connect_with(&options).await?;
    let (pod_uid, secret_uid): (String, String) = sqlx::query_as(
        "SELECT pod_uid, secret_uid FROM worker_registration_intent
         WHERE launch_id = ? AND handoff = 'publishing_secret'",
    )
    .bind(launch.id.to_string())
    .fetch_one(&mut db)
    .await?;
    assert_eq!(pod_uid, pod.metadata.uid);
    assert!(!secret_uid.is_empty());
    std::fs::write(secret_uid_file, secret_uid)?;

    pause_before_secret_authorization(&mut db).await;
    let (interrupted, intent) = unpublished_registration(&svc.state, &origin, "ops").await;
    let result = created_registration(&intent);
    assert!(
        !KubernetesLauncher::publish_registered_worker(&svc, &interrupted, &intent, &result)
            .await?
    );
    assert!(
        launcher
            .client
            .pod(&interrupted.external_id)
            .await?
            .is_some()
    );
    sqlx::query("DROP TRIGGER pause_secret")
        .execute(&mut db)
        .await?;
    let route = format!("/api/v1/teams/ops/workers/registrations/{}", interrupted.id);
    mount(
        &gradient,
        "GET",
        &route,
        recovery_receipt(&intent, WORKER_ID, "current"),
        Some(1),
    )
    .await;
    mount(
        &gradient,
        "DELETE",
        &route,
        recovery_receipt(&intent, WORKER_ID, "deleted"),
        Some(1),
    )
    .await;
    assert!(KubernetesLauncher::recover_pod_publication(&svc, interrupted.id).await?);
    assert_eq!(
        svc.state
            .launch("ops", interrupted.id)
            .await?
            .unwrap()
            .state,
        LaunchState::Failed
    );
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        while launcher
            .client
            .pod(&interrupted.external_id)
            .await?
            .is_some()
        {
            tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        }
        anyhow::Ok(())
    })
    .await??;
    gradient.verify().await;
    Ok(())
}

#[test]
fn recovery_skips_a_live_publisher_then_recovers_its_abandoned_pod() {
    use axum::routing::{get, post};
    use tokio::sync::oneshot;

    async fn scenario() {
        let gradient = MockServer::start().await;
        let mut fixture = common::kubernetes_service(&gradient.uri()).await;
        let file = tempfile::NamedTempFile::new().unwrap();
        let token = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(token.path(), "service-account-token").unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let svc = Arc::get_mut(&mut fixture.svc).unwrap();
        svc.state = State::open(file.path()).await.unwrap();
        let Launcher::Kubernetes(launcher) = &mut svc.launcher else {
            unreachable!()
        };
        launcher.client = KubernetesClient::with_api_url(
            format!("http://{}", listener.local_addr().unwrap())
                .parse()
                .unwrap(),
            token.path().to_owned(),
            "ci",
        );
        let (launch, intent) = registration_fixture(&gradient.uri(), "ops");
        svc.state.insert_launch(&launch).await.unwrap();
        mount_registration(
            &gradient,
            &intent,
            envelope(created_registration_message(&intent)),
        )
        .await;
        let pod = publication_pod(&launch, "saved-uid", WORKER_ID);
        let pod_route = format!("{PODS}/{}", launch.external_id);
        let created = pod.clone();
        let observed = pod.clone();
        let (create_started, create_request) = oneshot::channel();
        let (ack, allow_ack) = oneshot::channel();
        let create_gate = Arc::new(std::sync::Mutex::new(Some((create_started, allow_ack))));
        let api = axum::Router::new()
            .route(
                PODS,
                post(move || {
                    let (create_started, allow_ack) = create_gate.lock().unwrap().take().unwrap();
                    async move {
                        create_started.send(()).unwrap();
                        allow_ack.await.unwrap();
                        (StatusCode::CREATED, axum::Json(created))
                    }
                }),
            )
            .route(
                &pod_route,
                get(move || async move { axum::Json(observed) })
                    .delete(move || async move { (StatusCode::ACCEPTED, axum::Json(pod)) }),
            );
        let provider = tokio::spawn(async move { axum::serve(listener, api).await.unwrap() });
        let opts = SqliteConnectOptions::new().filename(file.path());
        let mut db = SqliteConnection::connect_with(&opts).await.unwrap();
        let owner = fixture.svc.clone();
        let publication = tokio::spawn({
            let launch = launch.clone();
            async move { KubernetesLauncher::register_and_publish_worker(&owner, &launch).await }
        });
        create_request.await.unwrap();
        let (worker_id, handoff, target_set): (Option<String>, String, bool) = sqlx::query_as(
            "SELECT launch.worker_id, intent.handoff, intent.publication_target IS NOT NULL
             FROM launch JOIN worker_registration_intent AS intent ON intent.launch_id = launch.id
             WHERE launch.id = ?",
        )
        .bind(launch.id.to_string())
        .fetch_one(&mut db)
        .await
        .unwrap();
        assert_eq!(worker_id, Some(WORKER_ID.to_string()));
        assert_eq!(handoff, "publishing");
        assert!(target_set);

        let (blocked, blocking) = oneshot::channel();
        let (release, hold) = std::sync::mpsc::channel();
        let blocker = tokio::task::spawn_blocking(move || {
            let _ = blocked.send(());
            let _ = hold.recv_timeout(StdDuration::from_secs(10));
        });
        blocking.await.unwrap();
        ack.send(()).unwrap();
        loop {
            let uid: Option<String> = sqlx::query_scalar(
                        "SELECT pod_uid FROM worker_registration_intent WHERE launch_id = ? AND handoff = 'publishing'",
                    )
                    .bind(launch.id.to_string())
                    .fetch_one(&mut db)
                    .await
                    .unwrap();
            if uid.is_some() {
                break;
            }
            tokio::time::sleep(StdDuration::from_millis(10)).await;
        }
        assert!(!publication.is_finished());
        assert!(
            !KubernetesLauncher::recover_pod_publication(&fixture.svc, launch.id)
                .await
                .unwrap()
        );
        assert_eq!(gradient.received_requests().await.unwrap().len(), 2);

        publication.abort();
        assert!(publication.await.unwrap_err().is_cancelled());
        release.send(()).unwrap();
        blocker.await.unwrap();
        let receipt_route = format!("/api/v1/teams/ops/workers/registrations/{}", launch.id);
        mount(
            &gradient,
            "GET",
            &receipt_route,
            recovery_receipt(&intent, WORKER_ID, "current"),
            Some(1),
        )
        .await;
        mount(
            &gradient,
            "DELETE",
            &receipt_route,
            recovery_receipt(&intent, WORKER_ID, "deleted"),
            Some(1),
        )
        .await;
        assert!(
            KubernetesLauncher::recover_pod_publication(&fixture.svc, launch.id)
                .await
                .unwrap()
        );
        gradient.verify().await;
        provider.abort();
    }

    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(StdDuration::from_secs(10), scenario())
                .await
                .unwrap();
        });
}

#[tokio::test]
async fn publication_journals_only_verified_create_acknowledgements() {
    #[derive(Debug, PartialEq, Eq)]
    enum Case {
        Complete,
        WorkerBindingRejected,
        MissingPodResponse,
        MissingPodType,
        WrongPodWorker,
        PodCheckpointRejected,
        TokenMissingBeforeSecret,
        TokenBlankBeforeSecret,
        MissingSecretResponse,
        WrongSecretOwner,
        SecretRedirect,
        SecretConflict,
        SecretCheckpointRejected,
    }
    use Case::*;
    let server = MockServer::start().await;
    for case in [
        Complete,
        WorkerBindingRejected,
        MissingPodResponse,
        MissingPodType,
        WrongPodWorker,
        PodCheckpointRejected,
        TokenMissingBeforeSecret,
        TokenBlankBeforeSecret,
        MissingSecretResponse,
        WrongSecretOwner,
        SecretRedirect,
        SecretConflict,
        SecretCheckpointRejected,
    ] {
        server.reset().await;
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut fixture = common::kubernetes_service(&server.uri()).await;
        Arc::get_mut(&mut fixture.svc).unwrap().state = State::open(file.path()).await.unwrap();
        let token = tempfile::tempdir().unwrap();
        let token_fails = matches!(case, TokenMissingBeforeSecret | TokenBlankBeforeSecret);
        let token_blank = case == TokenBlankBeforeSecret;
        let disappearing_token = token_fails.then(|| {
            let path = token.path().join("token");
            std::fs::write(&path, "service-account-token").unwrap();
            let Launcher::Kubernetes(launcher) =
                &mut Arc::get_mut(&mut fixture.svc).unwrap().launcher
            else {
                unreachable!()
            };
            launcher.client = KubernetesClient::with_api_url(
                Url::parse(&server.uri()).unwrap(),
                path.clone(),
                "ci",
            );
            path
        });
        let svc = &fixture.svc;
        let (launch, intent) = registration_fixture(&server.uri(), "ops");
        svc.state.insert_launch(&launch).await.unwrap();
        mount_registration(
            &server,
            &intent,
            envelope(created_registration_message(&intent)),
        )
        .await;
        let options = SqliteConnectOptions::new().filename(file.path());
        let trigger = match case {
            WorkerBindingRejected => Some(
                "CREATE TRIGGER reject_worker_binding BEFORE UPDATE OF worker_id ON launch
                 WHEN NEW.worker_id IS NOT NULL BEGIN SELECT RAISE(ABORT, 'worker binding rejected'); END",
            ),
            PodCheckpointRejected => Some(
                "CREATE TRIGGER reject_pod_uid BEFORE UPDATE OF pod_uid ON worker_registration_intent
                 BEGIN SELECT RAISE(ABORT, 'Pod checkpoint rejected'); END",
            ),
            SecretCheckpointRejected => Some(
                "CREATE TRIGGER reject_secret_uid BEFORE UPDATE OF secret_uid ON worker_registration_intent
                 WHEN NEW.secret_uid IS NOT NULL
                 BEGIN SELECT RAISE(ABORT, 'Secret checkpoint rejected'); END",
            ),
            _ => None,
        };
        if let Some(trigger) = trigger {
            let mut db = SqliteConnection::connect_with(&options).await.unwrap();
            sqlx::query(trigger).execute(&mut db).await.unwrap();
        }
        let pod_response = if case == MissingPodResponse {
            ResponseTemplate::new(201)
        } else {
            let worker = if case == WrongPodWorker {
                Uuid::nil()
            } else {
                WORKER_ID
            };
            let mut pod = publication_pod(&launch, "pod-uid", worker);
            if case == MissingPodType {
                pod.as_object_mut().unwrap().remove("kind");
            }
            ResponseTemplate::new(201).set_body_json(pod)
        };
        let pod_posted = case != WorkerBindingRejected;
        Mock::given(method("POST"))
            .and(path(PODS))
            .and(header("Authorization", "Bearer service-account-token"))
            .respond_with(move |_: &Received| {
                if let Some(path) = &disappearing_token {
                    if token_blank {
                        std::fs::write(path, "\n").unwrap();
                    } else {
                        std::fs::remove_file(path).unwrap();
                    }
                }
                pod_response.clone()
            })
            .expect(u64::from(pod_posted))
            .mount(&server)
            .await;

        let pod_acknowledged = pod_posted
            && !matches!(
                case,
                MissingPodResponse | MissingPodType | WrongPodWorker | PodCheckpointRejected
            );
        let secret_posted = pod_acknowledged && !token_fails;
        let secret_response = match case {
            MissingSecretResponse => ResponseTemplate::new(201),
            SecretRedirect => ResponseTemplate::new(307)
                .insert_header("Location", "/must-not-follow")
                .set_body_string("worker-token"),
            SecretConflict => ResponseTemplate::new(409).set_body_string("worker-token"),
            _ => ResponseTemplate::new(201).set_body_json(json!({
                "apiVersion": "v1", "kind": "Secret",
                "metadata": {
                    "name": launch.external_id, "namespace": "ci", "uid": "secret-uid",
                    "ownerReferences": [{
                        "apiVersion": "v1", "kind": "Pod", "name": launch.external_id,
                        "uid": if case == WrongSecretOwner { "another-pod" } else { "pod-uid" },
                    }],
                },
                "data": { "peers": "d29ya2VyLXRva2Vu" },
            })),
        };
        Mock::given(method("POST"))
            .and(path(SECRETS))
            .and(header("Authorization", "Bearer service-account-token"))
            .respond_with(secret_response)
            .expect(u64::from(secret_posted))
            .mount(&server)
            .await;

        let publication = KubernetesLauncher::register_and_publish_worker(svc, &launch).await;
        if case == Complete {
            assert!(publication.unwrap());
        } else {
            let error = format!("{:#}", publication.unwrap_err());
            assert!(!error.contains("worker-token"), "{case:?}: {error}");
            if case == WorkerBindingRejected {
                assert!(error.contains("worker binding rejected"), "{error}");
            }
        }
        drop(fixture);
        let mut fixture = common::kubernetes_service(&server.uri()).await;
        Arc::get_mut(&mut fixture.svc).unwrap().state = State::open(file.path()).await.unwrap();
        let svc = &fixture.svc;
        if pod_posted {
            let result = created_registration(&intent);
            assert!(
                !KubernetesLauncher::publish_registered_worker(svc, &launch, &intent, &result)
                    .await
                    .unwrap()
            );
        }
        let saved = svc.state.launch("ops", launch.id).await.unwrap().unwrap();
        assert_eq!(saved.state, LaunchState::Dispatched, "{case:?}");
        assert_eq!(saved.worker_id, pod_posted.then_some(WORKER_ID), "{case:?}");
        assert!(saved.registration_pending, "{case:?}");
        let mut db = SqliteConnection::connect_with(&options).await.unwrap();
        let (handoff, pod_uid, secret_uid): (String, Option<String>, Option<String>) = sqlx::query_as(
            "SELECT handoff, pod_uid, secret_uid FROM worker_registration_intent WHERE launch_id = ?",
        )
        .bind(launch.id.to_string())
        .fetch_one(&mut db)
        .await
        .unwrap();
        assert_eq!(
            handoff,
            if !pod_posted {
                "unpublished"
            } else if secret_posted {
                "publishing_secret"
            } else {
                "publishing"
            }
        );
        assert_eq!(
            pod_uid.as_deref(),
            pod_acknowledged.then_some("pod-uid"),
            "{case:?}"
        );
        assert_eq!(
            secret_uid.as_deref(),
            (case == Complete).then_some("secret-uid"),
            "{case:?}"
        );

        if !token_fails {
            assert!(
                !KubernetesLauncher::recover_pod_publication(svc, launch.id)
                    .await
                    .unwrap()
            );
        }
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests.len(),
            2 + usize::from(pod_posted) + usize::from(secret_posted),
            "{case:?}"
        );
        assert_eq!(requests[0].method.as_str(), "GET");
        assert_eq!(requests[0].url.path(), format!("{REGISTRATIONS}/scope"));
        assert_eq!(requests[1].method.as_str(), "PUT");
        assert_eq!(
            requests[1].url.path(),
            format!("{REGISTRATIONS}/{}", launch.id)
        );
        assert_eq!(json_of(&requests[1]), json!(intent.request));
        if pod_posted {
            assert_eq!(requests[2].url.path(), PODS);
            assert!(!String::from_utf8_lossy(&requests[2].body).contains("worker-token"));
        }
        if secret_posted {
            assert_eq!(requests[3].url.path(), SECRETS);
            let secret = json_of(&requests[3]);
            assert_eq!(secret["metadata"]["ownerReferences"][0]["uid"], "pod-uid");
            assert_eq!(
                secret["stringData"]["peers"],
                format!("{}:worker-token\n", intent.scope.team_id)
            );
        }
        server.verify().await;
    }
}

#[tokio::test]
async fn pod_publication_recovery_requires_uid_and_scoped_retirement_evidence() {
    #[derive(Debug, PartialEq, Eq)]
    enum Case {
        RouteChanged,
        RegistrationReplaced,
        WrongReceiptWorker,
        MissingPod,
        MissingPodType,
        ReplacedPod,
        DeleteConflict,
        LostDeleteResponse,
        WrongDeletedPodUid,
        UncommittedPodDelete,
        WrongRetiredWorker,
        RetryRetirement,
    }
    use Case::*;

    let server = MockServer::start().await;
    for case in [
        RouteChanged,
        RegistrationReplaced,
        WrongReceiptWorker,
        MissingPod,
        MissingPodType,
        ReplacedPod,
        DeleteConflict,
        LostDeleteResponse,
        WrongDeletedPodUid,
        UncommittedPodDelete,
        WrongRetiredWorker,
        RetryRetirement,
    ] {
        server.reset().await;
        let file = tempfile::NamedTempFile::new().unwrap();
        let options = SqliteConnectOptions::new().filename(file.path());
        let mut fixture = common::kubernetes_service(&server.uri()).await;
        Arc::get_mut(&mut fixture.svc).unwrap().state = State::open(file.path()).await.unwrap();
        let (launch, intent) =
            unpublished_registration(&fixture.svc.state, &server.uri(), "ops").await;
        let mut db = SqliteConnection::connect_with(&options).await.unwrap();
        pause_before_secret_authorization(&mut db).await;
        let pod = publication_pod(&launch, "saved-uid", WORKER_ID);
        mount(
            &server,
            "POST",
            PODS,
            ResponseTemplate::new(201).set_body_json(&pod),
            Some(1),
        )
        .await;
        assert!(
            !KubernetesLauncher::publish_registered_worker(
                &fixture.svc,
                &launch,
                &intent,
                &created_registration(&intent),
            )
            .await
            .unwrap()
        );
        assert!(received(&server, "POST", SECRETS).await.is_empty());
        sqlx::query("DROP TRIGGER pause_secret")
            .execute(&mut db)
            .await
            .unwrap();
        if case == UncommittedPodDelete {
            sqlx::query(
                "CREATE TRIGGER pause_delete_ack BEFORE UPDATE OF handoff ON worker_registration_intent
                 WHEN NEW.handoff = 'pod_delete_accepted' BEGIN SELECT RAISE(IGNORE); END",
            )
            .execute(&mut db)
            .await
            .unwrap();
        }
        server.verify().await;
        server.reset().await;

        let restart = async || {
            let mut fixture = common::kubernetes_service(&server.uri()).await;
            Arc::get_mut(&mut fixture.svc).unwrap().state = State::open(file.path()).await.unwrap();
            fixture
        };
        drop(fixture);
        let mut fixture = restart().await;
        let receipt_route = format!("/api/v1/teams/ops/workers/registrations/{}", launch.id);
        let pod_route = format!("{PODS}/{}", launch.external_id);
        let reads_receipt = case != RouteChanged;
        let reads_pod = !matches!(
            case,
            RouteChanged | RegistrationReplaced | WrongReceiptWorker
        );
        let deletes_pod = reads_pod && !matches!(case, MissingPod | MissingPodType | ReplacedPod);
        let retires_worker = matches!(case, WrongRetiredWorker | RetryRetirement);
        let reroute = |svc: &mut Arc<ConnectionService>| {
            let Launcher::Kubernetes(launcher) = &mut Arc::get_mut(svc).unwrap().launcher else {
                unreachable!()
            };
            launcher.client = KubernetesClient::with_api_url(
                Url::parse(&format!("{}/different", server.uri())).unwrap(),
                "unused".into(),
                "ci",
            );
        };
        if case == RouteChanged {
            reroute(&mut fixture.svc);
        }
        if reads_receipt {
            let worker = if case == WrongReceiptWorker {
                Uuid::nil()
            } else {
                WORKER_ID
            };
            let status = if case == RegistrationReplaced {
                "replaced"
            } else {
                "current"
            };
            mount(
                &server,
                "GET",
                &receipt_route,
                recovery_receipt(&intent, worker, status),
                Some(1),
            )
            .await;
        }
        if reads_pod {
            let response = match case {
                MissingPod => ResponseTemplate::new(404),
                MissingPodType => {
                    let mut pod = pod.clone();
                    pod.as_object_mut().unwrap().remove("apiVersion");
                    ResponseTemplate::new(200).set_body_json(pod)
                }
                ReplacedPod => ResponseTemplate::new(200).set_body_json(publication_pod(
                    &launch,
                    "replacement",
                    WORKER_ID,
                )),
                _ => ResponseTemplate::new(200).set_body_json(&pod),
            };
            mount(&server, "GET", &pod_route, response, Some(1)).await;
        }
        if deletes_pod {
            let response =
                match case {
                    DeleteConflict => ResponseTemplate::new(409),
                    LostDeleteResponse => ResponseTemplate::new(200),
                    WrongDeletedPodUid => ResponseTemplate::new(200)
                        .set_body_json(publication_pod(&launch, "replacement", WORKER_ID)),
                    _ => ResponseTemplate::new(202).set_body_json(&pod),
                };
            Mock::given(method("DELETE"))
                .and(path(&pod_route))
                .and(header("Authorization", "Bearer service-account-token"))
                .respond_with(response)
                .expect(1)
                .mount(&server)
                .await;
        }
        if retires_worker {
            let response = if case == WrongRetiredWorker {
                recovery_receipt(&intent, Uuid::nil(), "deleted")
            } else {
                ResponseTemplate::new(503)
            };
            mount(&server, "DELETE", &receipt_route, response, Some(1)).await;
        }

        let result = KubernetesLauncher::recover_pod_publication(&fixture.svc, launch.id).await;
        if case == UncommittedPodDelete {
            assert!(!result.unwrap());
        } else {
            assert!(result.is_err(), "{case:?}");
        }
        let saved = fixture
            .svc
            .state
            .launch("ops", launch.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.state, LaunchState::Dispatched, "{case:?}");
        assert!(saved.registration_pending, "{case:?}");
        let requests = server.received_requests().await.unwrap();
        assert_eq!(
            requests.len(),
            [reads_receipt, reads_pod, deletes_pod, retires_worker]
                .into_iter()
                .filter(|flag| *flag)
                .count(),
            "{case:?}"
        );
        if deletes_pod {
            assert_eq!(
                json_of(&requests[2]),
                json!({
                    "apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": "saved-uid"},
                })
            );
        }
        server.verify().await;

        if matches!(case, LostDeleteResponse | RetryRetirement) {
            drop(fixture);
            let mut fixture = restart().await;
            server.reset().await;
            mount(
                &server,
                "GET",
                &receipt_route,
                recovery_receipt(&intent, WORKER_ID, "deleted"),
                Some(1),
            )
            .await;
            if case == RetryRetirement {
                reroute(&mut fixture.svc);
                Mock::given(method("DELETE"))
                    .and(path(&receipt_route))
                    .and(query_param("team_id", intent.scope.team_id.to_string()))
                    .and(query_param(
                        "api_key_id",
                        intent.scope.api_key_id.to_string(),
                    ))
                    .and(query_param("user_id", intent.scope.user_id.to_string()))
                    .respond_with(recovery_receipt(&intent, WORKER_ID, "deleted"))
                    .expect(1)
                    .mount(&server)
                    .await;
                assert!(
                    KubernetesLauncher::recover_pod_publication(&fixture.svc, launch.id)
                        .await
                        .unwrap()
                );
                let saved = fixture
                    .svc
                    .state
                    .launch("ops", launch.id)
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(saved.state, LaunchState::Failed);
                assert!(!saved.registration_pending);
            } else {
                mount(
                    &server,
                    "GET",
                    &pod_route,
                    ResponseTemplate::new(404),
                    Some(1),
                )
                .await;
                assert!(
                    KubernetesLauncher::recover_pod_publication(&fixture.svc, launch.id)
                        .await
                        .is_err()
                );
                assert_eq!(
                    fixture
                        .svc
                        .state
                        .launch("ops", launch.id)
                        .await
                        .unwrap()
                        .unwrap(),
                    saved
                );
            }
            assert_eq!(
                server.received_requests().await.unwrap().len(),
                2,
                "{case:?}"
            );
            server.verify().await;
        }
    }
}

#[tokio::test]
async fn periodic_recovery_rotates_past_failures_without_blocking_webhook_scaling() {
    let server = MockServer::start().await;
    let file = tempfile::NamedTempFile::new().unwrap();
    let mut fixture = common::kubernetes_service(&server.uri()).await;
    Arc::get_mut(&mut fixture.svc).unwrap().state = State::open(file.path()).await.unwrap();
    let svc = &fixture.svc;
    let mut db = SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(file.path()))
        .await
        .unwrap();
    pause_before_secret_authorization(&mut db).await;
    let mut pending = Vec::new();
    for uid in ["first-uid", "second-uid"] {
        let (launch, intent) = unpublished_registration(&svc.state, &server.uri(), "ops").await;
        let pod = publication_pod(&launch, uid, WORKER_ID);
        let _mock = Mock::given(method("POST"))
            .and(path(PODS))
            .respond_with(ResponseTemplate::new(201).set_body_json(&pod))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        assert!(
            !KubernetesLauncher::publish_registered_worker(
                svc,
                &launch,
                &intent,
                &created_registration(&intent)
            )
            .await
            .unwrap()
        );
        pending.push((launch, intent, pod));
    }
    pending.sort_unstable_by_key(|(launch, _, _)| launch.id);
    let [(blocked, _, _), (recoverable, intent, pod)] = pending.as_slice() else {
        unreachable!()
    };
    let blocked_route = format!("/api/v1/teams/ops/workers/registrations/{}", blocked.id);
    let receipt_route = format!("/api/v1/teams/ops/workers/registrations/{}", recoverable.id);
    let pod_route = format!("{PODS}/{}", recoverable.external_id);
    demand(&server, json!([])).await;
    let demand_route = "/api/v1/teams/ops/workers/demand";
    let prior_to_loop = server.received_requests().await.unwrap().len();
    {
        let _stall = Mock::given(method("GET"))
            .and(path(&blocked_route))
            .respond_with(ResponseTemplate::new(503).set_delay(StdDuration::from_secs(30)))
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        let check_webhook = async {
            while received(&server, "GET", &blocked_route).await.is_empty()
                || received(&server, "GET", demand_route).await.is_empty()
            {
                tokio::time::sleep(StdDuration::from_millis(20)).await;
            }
            svc.wake.notify_one();
            while received(&server, "GET", demand_route).await.len() < 2 {
                tokio::time::sleep(StdDuration::from_millis(20)).await;
            }
        };
        let (stop, shutdown) = tokio::sync::watch::channel(());
        let interval = StdDuration::from_secs(3600);
        tokio::time::timeout(StdDuration::from_secs(10), async {
            tokio::join!(
                recover_publications(svc.clone(), interval, shutdown.clone()),
                run_reconciliation(svc.clone(), interval, shutdown),
                async {
                    check_webhook.await;
                    stop.send_replace(());
                }
            );
        })
        .await
        .unwrap();
        assert!(received(&server, "GET", &receipt_route).await.is_empty());
    }

    let prior_requests = server.received_requests().await.unwrap().len();
    let first_attempt = Arc::new(OnceLock::new());
    let first = first_attempt.clone();
    Mock::given(method("GET"))
        .and(path(&blocked_route))
        .respond_with(move |_: &Received| {
            first.get_or_init(Instant::now);
            ResponseTemplate::new(503)
        })
        .mount(&server)
        .await;
    let second_attempt = Arc::new(OnceLock::new());
    let second = second_attempt.clone();
    let current = recovery_receipt(intent, WORKER_ID, "current");
    Mock::given(method("GET"))
        .and(path(&receipt_route))
        .respond_with(move |_: &Received| {
            second.get_or_init(Instant::now);
            current.clone()
        })
        .expect(1)
        .mount(&server)
        .await;
    mount(
        &server,
        "GET",
        &pod_route,
        ResponseTemplate::new(200).set_body_json(pod),
        Some(1),
    )
    .await;
    mount(
        &server,
        "DELETE",
        &pod_route,
        ResponseTemplate::new(202).set_body_json(pod),
        Some(1),
    )
    .await;
    mount(
        &server,
        "DELETE",
        &receipt_route,
        recovery_receipt(intent, WORKER_ID, "deleted"),
        Some(1),
    )
    .await;
    let wait_for_recovery = async {
        while svc
            .state
            .launch("ops", recoverable.id)
            .await
            .unwrap()
            .unwrap()
            .state
            != LaunchState::Failed
        {
            tokio::time::sleep(StdDuration::from_millis(20)).await;
        }
    };
    let interval = StdDuration::from_millis(250);
    tokio::select! {
        () = run_connection(svc.clone(), interval) => unreachable!(),
        result = tokio::time::timeout(StdDuration::from_secs(5), wait_for_recovery) => result.unwrap(),
    }
    let requests = server.received_requests().await.unwrap();
    let first_attempts: Vec<_> = requests[prior_requests..]
        .iter()
        .filter(|request| request.method.as_str() == "GET")
        .map(|request| request.url.path())
        .filter(|path| *path == blocked_route || *path == receipt_route)
        .take(2)
        .collect();
    assert_eq!(
        first_attempts,
        [blocked_route.as_str(), receipt_route.as_str()]
    );
    assert!(
        second_attempt
            .get()
            .unwrap()
            .duration_since(*first_attempt.get().unwrap())
            >= interval
    );
    let mutations: Vec<_> = requests[prior_to_loop..]
        .iter()
        .filter(|request| request.method.as_str() != "GET")
        .map(|request| (request.method.as_str(), request.url.path()))
        .collect();
    assert_eq!(
        mutations,
        [
            ("DELETE", pod_route.as_str()),
            ("DELETE", receipt_route.as_str())
        ]
    );
    server.verify().await;
}

#[tokio::test]
async fn sigterm_drains_admitted_pod_delete_and_keeps_daemon_ownership() {
    use axum::http::{HeaderMap, Method};
    use gradient_autoscaler::config::Config;
    use gradient_autoscaler::state::SecretKind;
    use std::io::{BufRead, BufReader, Read};
    use std::process::{Child, Command, ExitStatus, Stdio};
    use std::sync::Mutex;
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::{mpsc, oneshot};
    use tokio::time::{sleep, timeout};

    struct Daemon(Child);

    impl Daemon {
        async fn wait(&mut self) -> ExitStatus {
            loop {
                if let Some(status) = self.0.try_wait().unwrap() {
                    return status;
                }
                sleep(StdDuration::from_millis(20)).await;
            }
        }
    }

    impl Drop for Daemon {
        fn drop(&mut self) {
            if matches!(self.0.try_wait(), Ok(Some(_))) {
                return;
            }
            let _ = self.0.kill();
            let deadline = Instant::now() + StdDuration::from_secs(2);
            while matches!(self.0.try_wait(), Ok(None)) && Instant::now() < deadline {
                std::thread::sleep(StdDuration::from_millis(10));
            }
        }
    }

    let deadline = StdDuration::from_secs(10);
    let gradient = MockServer::start().await;
    let kube_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let kube_url = format!("http://{}", kube_listener.local_addr().unwrap());
    let dir = tempfile::tempdir().unwrap();
    let database = dir.path().join("state.sqlite");
    let config_path = dir.path().join("config.json");
    let api_key = dir.path().join("gradient-key");
    let token = dir.path().join("kubernetes-token");
    std::fs::write(&api_key, "GRADkey").unwrap();
    std::fs::write(&token, "service-account-token").unwrap();
    let config = json!({
        "listen": "127.0.0.1:0",
        "publicUrl": common::PUBLIC_URL,
        "stateDir": dir.path(),
        "catchUpInterval": 60,
        "connections": [{
            "name": "ops", "gradientUrl": gradient.uri(), "team": "ops", "apiKeyFile": api_key,
            "kubernetes": {
                "apiServer": kube_url, "tokenFile": token, "namespace": "ci",
                "image": "registry.example.com/gradient-worker:2.1.1",
                "pools": { "x86": { "system": "x86_64-linux" } },
            },
        }],
    })
    .to_string();
    std::fs::write(&config_path, &config).unwrap();
    let conn = Config::parse(&config).unwrap().connections.pop().unwrap();
    let LauncherConfig::Kubernetes(kube_config) = &conn.launcher else {
        unreachable!()
    };
    let launcher = KubernetesLauncher::new(
        kube_config.clone(),
        KubernetesClient::new(kube_config).unwrap(),
    );
    let state = State::open(&database).await.unwrap();
    let (launch, intent) = unpublished_registration(&state, &gradient.uri(), "ops").await;
    state
        .put_secret("ops", SecretKind::GradientHook, "fixture-webhook-secret")
        .await
        .unwrap();
    let svc = ConnectionService::new(
        conn,
        Url::parse(common::PUBLIC_URL).unwrap(),
        GradientClient::new(gradient.uri().parse().unwrap(), "GRADkey".into()),
        Launcher::Kubernetes(launcher),
        state,
    );
    let options = SqliteConnectOptions::new().filename(&database);
    let mut db = SqliteConnection::connect_with(&options).await.unwrap();
    pause_before_secret_authorization(&mut db).await;

    let pod = publication_pod(&launch, "saved-uid", WORKER_ID);
    let pod_route = format!("{PODS}/{}", launch.external_id);
    let (saw_delete, mut deletes) = mpsc::unbounded_channel();
    let kube_writes = Arc::new(Mutex::new(Vec::new()));
    let writes = kube_writes.clone();
    let kube = axum::Router::new()
        .route(
            PODS,
            axum::routing::get(|| async { axum::Json(json!({ "items": [] })) }).post({
                let pod = pod.clone();
                move || async move { (StatusCode::CREATED, axum::Json(pod)) }
            }),
        )
        .route(
            &pod_route,
            axum::routing::get({
                let pod = pod.clone();
                move || async move { axum::Json(pod) }
            })
            .delete(
                move |headers: HeaderMap, axum::Json(body): axum::Json<Value>| async move {
                    let (acknowledge, gate) = oneshot::channel::<()>();
                    saw_delete
                        .send((headers, body, acknowledge))
                        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
                    gate.await.map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
                    Ok::<_, StatusCode>((StatusCode::ACCEPTED, axum::Json(pod)))
                },
            ),
        )
        .layer(axum::middleware::from_fn(
            move |request: Request<Body>, next: axum::middleware::Next| {
                let writes = writes.clone();
                async move {
                    if request.method() != Method::GET {
                        writes
                            .lock()
                            .unwrap()
                            .push((request.method().clone(), request.uri().path().to_owned()));
                    }
                    next.run(request).await
                }
            },
        ));
    let kube_server = tokio::spawn(async move { axum::serve(kube_listener, kube).await.unwrap() });
    assert!(
        !KubernetesLauncher::publish_registered_worker(
            &svc,
            &launch,
            &intent,
            &created_registration(&intent),
        )
        .await
        .unwrap()
    );
    sqlx::query("DROP TRIGGER pause_secret")
        .execute(&mut db)
        .await
        .unwrap();
    db.close().await.unwrap();
    drop(svc);

    mount(
        &gradient,
        "GET",
        "/api/v1/teams/ops/webhooks",
        envelope(json!([{
            "id": Uuid::nil(), "name": "gradient-autoscaler",
            "url": format!("{}/c/ops/gradient", common::PUBLIC_URL), "events": ["worker.demand"],
        }])),
        None,
    )
    .await;
    mount(
        &gradient,
        "GET",
        "/api/v1/teams/ops/workers",
        envelope(json!([])),
        None,
    )
    .await;
    demand(&gradient, json!([])).await;
    let receipt_route = format!("/api/v1/teams/ops/workers/registrations/{}", launch.id);
    mount(
        &gradient,
        "GET",
        &receipt_route,
        recovery_receipt(&intent, WORKER_ID, "current"),
        Some(1),
    )
    .await;
    Mock::given(method("DELETE"))
        .and(path(&receipt_route))
        .and(header("Authorization", "Bearer GRADkey"))
        .and(query_param("team_id", intent.scope.team_id.to_string()))
        .and(query_param(
            "api_key_id",
            intent.scope.api_key_id.to_string(),
        ))
        .and(query_param("user_id", intent.scope.user_id.to_string()))
        .respond_with(ResponseTemplate::new(503))
        .expect(1)
        .mount(&gradient)
        .await;

    let command = || {
        let mut command = Command::new(env!("CARGO_BIN_EXE_gradient-autoscaler"));
        command
            .arg("--config")
            .arg(&config_path)
            .env("NO_PROXY", "127.0.0.1")
            .env("no_proxy", "127.0.0.1")
            .env("RUST_LOG", "info")
            .env("NO_COLOR", "1");
        command
    };
    let mut daemon = Daemon(command().stdout(Stdio::piped()).spawn().unwrap());
    let (ready, listener_address) = oneshot::channel();
    let stdout = daemon.0.stdout.take().unwrap();
    let log_reader = tokio::task::spawn_blocking(move || {
        let mut stdout = BufReader::new(stdout);
        let address = stdout
            .by_ref()
            .lines()
            .map_while(Result::ok)
            .find_map(|line| {
                line.split_whitespace().find_map(|field| {
                    field
                        .strip_prefix("listen=")?
                        .parse::<std::net::SocketAddr>()
                        .ok()
                })
            });
        let _ = ready.send(address);
        let _ = std::io::copy(&mut stdout, &mut std::io::sink());
    });
    let listen = timeout(deadline, listener_address)
        .await
        .expect("daemon did not report its listener address")
        .unwrap()
        .expect("daemon exited before binding");
    let (headers, body, acknowledge) = timeout(deadline, deletes.recv())
        .await
        .expect("daemon did not send Pod DELETE")
        .unwrap();
    assert_eq!(headers["authorization"], "Bearer service-account-token");
    assert_eq!(
        body,
        json!({"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": "saved-uid"}})
    );
    assert!(
        received(&gradient, "DELETE", &receipt_route)
            .await
            .is_empty()
    );
    drop(
        TcpStream::connect(listen)
            .await
            .expect("daemon listener was not open"),
    );
    assert!(
        Command::new("sh")
            .args([
                "-c",
                "kill -TERM \"$1\"",
                "kill",
                &daemon.0.id().to_string()
            ])
            .status()
            .unwrap()
            .success()
    );

    timeout(deadline, async {
        while TcpStream::connect(listen).await.is_ok() {
            sleep(StdDuration::from_millis(20)).await;
        }
        assert!(
            daemon.0.try_wait().unwrap().is_none(),
            "daemon exited before the Pod acknowledgement"
        );

        let mut duplicate = Daemon(
            command()
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap(),
        );
        assert!(!duplicate.wait().await.success());
        let mut stderr = String::new();
        duplicate
            .0
            .stderr
            .take()
            .unwrap()
            .read_to_string(&mut stderr)
            .unwrap();
        assert!(
            stderr.contains("taking exclusive ownership") && stderr.contains("state.lock"),
            "{stderr}"
        );

        acknowledge.send(()).unwrap();
        assert!(daemon.wait().await.success());
    })
    .await
    .expect("daemon did not drain after SIGTERM");
    log_reader.await.unwrap();

    let reopened = State::open(&database).await.unwrap();
    let saved = reopened.launch("ops", launch.id).await.unwrap().unwrap();
    assert_eq!(saved.state, LaunchState::Dispatched);
    assert_eq!(saved.worker_id, Some(WORKER_ID));
    assert!(saved.registration_pending);
    let mut db = SqliteConnection::connect_with(&options).await.unwrap();
    let checkpoint: (String, String, Option<String>) = sqlx::query_as(
        "SELECT handoff, pod_uid, secret_uid FROM worker_registration_intent WHERE launch_id = ?",
    )
    .bind(launch.id.to_string())
    .fetch_one(&mut db)
    .await
    .unwrap();
    assert_eq!(
        checkpoint,
        ("pod_delete_accepted".into(), "saved-uid".into(), None)
    );
    assert_eq!(
        *kube_writes.lock().unwrap(),
        [(Method::POST, PODS.into()), (Method::DELETE, pod_route)]
    );
    let requests = gradient.received_requests().await.unwrap();
    let writes: Vec<_> = requests
        .iter()
        .filter(|request| request.method.as_str() != "GET")
        .map(|request| (request.method.as_str(), request.url.path()))
        .collect();
    assert_eq!(writes, [("DELETE", receipt_route.as_str())]);
    gradient.verify().await;
    kube_server.abort();
}

#[tokio::test]
async fn catch_up_can_observe_a_publishing_pod_without_adopting_it_or_following_redirects() {
    let server = MockServer::start().await;
    let file = tempfile::NamedTempFile::new().unwrap();
    let state = State::open(file.path()).await.unwrap();
    let (launch, intent) = unpublished_registration(&state, &server.uri(), "ops").await;
    let mut fixture = common::kubernetes_service(&server.uri()).await;
    let target = publication_target(&fixture.svc);
    assert!(
        state
            .begin_registration_publication(
                &launch,
                &intent,
                &created_registration(&intent),
                &target
            )
            .await
            .unwrap()
    );
    let before = state.launch("ops", launch.id).await.unwrap().unwrap();
    drop(state);
    Arc::get_mut(&mut fixture.svc).unwrap().state = State::open(file.path()).await.unwrap();
    let svc = &fixture.svc;
    demand(&server, json!([])).await;
    mount(
        &server,
        "GET",
        PODS,
        ResponseTemplate::new(200).set_body_json(json!({"items": []})),
        None,
    )
    .await;
    let route = format!("{PODS}/{}", launch.external_id);
    let matching_pod = json!({
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {
            "name": launch.external_id, "namespace": "ci", "uid": "pod-uid",
            "labels": { "gradient.wavelens.io/connection": "ops", "gradient.wavelens.io/launch": launch.id },
        },
        "spec": { "containers": [{ "name": "worker", "env": [
            { "name": "GRADIENT_WORKER_ID", "value": WORKER_ID },
        ] }] },
        "status": { "phase": "Running" },
    });
    let mut foreign_pod = matching_pod.clone();
    foreign_pod["metadata"]["namespace"] = json!("other");
    for response in [
        ResponseTemplate::new(404),
        ResponseTemplate::new(200).set_body_json(matching_pod),
        ResponseTemplate::new(200).set_body_json(foreign_pod),
        ResponseTemplate::new(307).insert_header("Location", "/unexpected-redirect"),
        ResponseTemplate::new(503),
    ] {
        let _pod = Mock::given(method("GET"))
            .and(path(&route))
            .and(header("Authorization", "Bearer service-account-token"))
            .respond_with(response)
            .expect(1)
            .mount_as_scoped(&server)
            .await;
        catch_up(svc).await;
        assert_eq!(
            svc.state.launch("ops", launch.id).await.unwrap().unwrap(),
            before
        );
        assert_eq!(
            svc.state
                .registration_publication_target("ops", launch.id)
                .await
                .unwrap(),
            Some(target.clone())
        );
    }
    let mut db = SqliteConnection::connect_with(&SqliteConnectOptions::new().filename(file.path()))
        .await
        .unwrap();
    let mut snapshots = vec![before.clone()];
    for offset in [1, 2] {
        let (later, intent) = unpublished_registration(&svc.state, &server.uri(), "ops").await;
        assert!(
            svc.state
                .begin_registration_publication(
                    &later,
                    &intent,
                    &created_registration(&intent),
                    &target
                )
                .await
                .unwrap()
        );
        sqlx::query("UPDATE launch SET dispatched_at = ? WHERE id = ?")
            .bind(before.dispatched_at.unix_timestamp() + offset)
            .bind(later.id.to_string())
            .execute(&mut db)
            .await
            .unwrap();
        snapshots.push(svc.state.launch("ops", later.id).await.unwrap().unwrap());
    }
    let routes: Vec<_> = snapshots
        .iter()
        .map(|launch| format!("{PODS}/{}", launch.external_id))
        .collect();
    for route in &routes[..2] {
        mount(
            &server,
            "GET",
            route,
            ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(10)),
            None,
        )
        .await;
    }
    mount(&server, "GET", &routes[2], ResponseTemplate::new(404), None).await;
    for expected in &routes {
        let prior = server.received_requests().await.unwrap().len();
        catch_up(svc).await;
        let requests = server.received_requests().await.unwrap();
        let first_pod = requests[prior..]
            .iter()
            .map(|request| request.url.path())
            .find(|path| routes.iter().any(|route| *path == route.as_str()));
        assert_eq!(first_pod, Some(expected.as_str()));
    }
    for before in snapshots {
        assert_eq!(
            svc.state.launch("ops", before.id).await.unwrap().unwrap(),
            before
        );
    }
    for request in server.received_requests().await.unwrap() {
        let method = request.method.as_str();
        let path = request.url.path();
        assert!(
            method == "GET"
                && (matches!(
                    path,
                    PODS | "/api/v1/teams/ops/webhooks" | "/api/v1/teams/ops/workers/demand"
                ) || routes.iter().any(|route| path == route)),
            "unexpected request: {method} {path}"
        );
    }
}
