use gradient_autoscaler::config::WorkerCapabilities;
use gradient_autoscaler::github::client::{DispatchInputs, GitHubClient};
use gradient_autoscaler::gradient::{
    ApiError, GradientClient, Receipt, RegistrationIntent, RegistrationResult, RegistrationScope,
    RegistrationStatus, UnmetRequirement, WorkerRegistrationRequest,
};
use serde_json::json;
use url::Url;
use uuid::Uuid;
use wiremock::matchers::{
    body_json, body_partial_json, header, method, path, query_param, query_param_is_missing,
};
use wiremock::{Mock, MockServer, ResponseTemplate};

const DISPATCH_PATH: &str = "/repos/acme/runners/actions/workflows/gradient-worker.yml/dispatches";
const SECRET_RESPONSE_VALUE: &str = "services.gradient.worker.peers = \"opaque-worker-token\";";

fn github(server: &MockServer) -> GitHubClient {
    GitHubClient::with_api_url(
        Url::parse(&server.uri()).unwrap(),
        "ghp_test".into(),
        "acme/runners".into(),
    )
}

fn gradient(server: &MockServer) -> GradientClient {
    GradientClient::new(Url::parse(&server.uri()).unwrap(), "GRADkey".into())
}

fn inputs() -> DispatchInputs {
    DispatchInputs {
        runs_on: r#"["ubuntu-latest"]"#.into(),
        autoscaler_url: "https://scaler.example.com".into(),
        connection: "ops".into(),
        launch_id: Uuid::nil(),
        worker_flake: "github:wavelens/gradient/v2.0.0#gradient".into(),
        idle_timeout: 120,
        max_lifetime: 18000,
        substituters: String::new(),
        trusted_public_keys: String::new(),
    }
}

#[tokio::test]
async fn dispatch_returns_run_id_from_200() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(DISPATCH_PATH))
        .and(header("X-GitHub-Api-Version", "2026-03-10"))
        .and(header("Authorization", "Bearer ghp_test"))
        .and(body_partial_json(json!({
            "ref": "main",
            "inputs": { "connection": "ops", "idle_timeout": "120", "launch_id": Uuid::nil().to_string() }
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "workflow_run_id": 4242,
            "run_url": "https://api.github.com/repos/acme/runners/actions/runs/4242",
            "html_url": "https://github.com/acme/runners/actions/runs/4242"
        })))
        .expect(1)
        .mount(&server)
        .await;

    let run_id = github(&server)
        .dispatch("gradient-worker.yml", "main", &inputs())
        .await
        .unwrap();
    assert_eq!(run_id, 4242);
}

#[tokio::test]
async fn dispatch_errors_on_204_or_4xx() {
    for status in [204, 422] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(DISPATCH_PATH))
            .respond_with(
                ResponseTemplate::new(status).set_body_string("Unexpected inputs provided"),
            )
            .mount(&server)
            .await;

        let error = github(&server)
            .dispatch("gradient-worker.yml", "main", &inputs())
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(DISPATCH_PATH), "{status}: {error}");
        if status == 422 {
            assert!(
                error.contains("422") && error.contains("Unexpected inputs"),
                "{error}"
            );
        }
    }
}

#[tokio::test]
async fn register_team_worker_uses_server_generated_identity() {
    let worker_id = Uuid::new_v4();
    let team_id = Uuid::new_v4();
    for (capabilities, mut expected) in [
        (
            None,
            json!({
                "enable_build": true,
                "enable_network": true,
                "enable_eval": true,
                "enable_secrets": true,
                "enable_exec": false,
            }),
        ),
        (
            Some(WorkerCapabilities {
                build: false,
                network: false,
                secrets: false,
                exec: true,
                eval: false,
            }),
            json!({
                "enable_build": false,
                "enable_network": false,
                "enable_eval": false,
                "enable_secrets": false,
                "enable_exec": true,
            }),
        ),
    ] {
        let server = MockServer::start().await;
        expected["display_name"] = json!("gha-4242-1");
        Mock::given(method("POST"))
            .and(path("/api/v1/teams/ops/workers"))
            .and(header("Authorization", "Bearer GRADkey"))
            .and(body_json(expected))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "error": false,
                "message": {
                    "id": worker_id,
                    "name": "gha-4242-1",
                    "url": "https://gradient.example.com/team/ops/workers",
                    "peer_id": team_id,
                    "token": "secret-token",
                    "nixos_configuration": "services.gradient.worker.enable = true;"
                }
            })))
            .expect(1)
            .mount(&server)
            .await;

        let client = gradient(&server);
        let registered = match capabilities {
            Some(capabilities) => {
                client
                    .register_team_worker_with_capabilities("ops", "gha-4242-1", capabilities)
                    .await
            }
            None => client.register_team_worker("ops", "gha-4242-1").await,
        }
        .unwrap();
        assert_eq!(registered.worker_id, worker_id);
        assert_eq!(registered.team, team_id);
        assert_eq!(registered.token, "secret-token");
    }
}

#[tokio::test]
async fn registration_requires_the_server_identity_peer_and_token() {
    for message in [
        json!({"team": Uuid::new_v4(), "token": "secret-token"}),
        json!({"id": "invalid", "peer_id": Uuid::new_v4(), "token": "secret-token"}),
        json!({"id": Uuid::new_v4(), "peer_id": "invalid", "token": "secret-token"}),
        json!({"id": Uuid::new_v4(), "peer_id": Uuid::new_v4(), "token": null}),
    ] {
        let server = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/api/v1/teams/ops/workers"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "error": false, "message": message
            })))
            .expect(1)
            .mount(&server)
            .await;
        assert!(
            gradient(&server)
                .register_team_worker("ops", "Builder")
                .await
                .is_err()
        );
    }
}

fn registration_scope() -> RegistrationScope {
    RegistrationScope {
        team_id: Uuid::new_v4(),
        api_key_id: Uuid::new_v4(),
        user_id: Uuid::new_v4(),
    }
}

fn registration_intent(server: &MockServer) -> RegistrationIntent {
    RegistrationIntent::new(
        Uuid::new_v4(),
        Url::parse(&server.uri()).unwrap(),
        "ops",
        registration_scope(),
        WorkerRegistrationRequest::new("Builder", WorkerCapabilities::default()),
    )
    .unwrap()
}

fn receipt_json(intent: &RegistrationIntent, worker: Uuid, status: &str) -> serde_json::Value {
    json!({
        "request_id": intent.request_id,
        "worker_id": worker,
        "peer_id": intent.scope.team_id,
        "registered_at": "2026-12-07T12:00:00",
        "registration_status": status,
    })
}

fn created_registration_json(intent: &RegistrationIntent, worker: Uuid) -> serde_json::Value {
    json!({
        "state": "created",
        "receipt": receipt_json(intent, worker, "current"),
        "registration": {
            "id": worker,
            "name": "Builder",
            "url": "https://gradient.example.com/team/ops",
            "peer_id": intent.scope.team_id,
            "token": "opaque token / no prescribed format",
            "nixos_configuration": "services.gradient.worker.enable = true;",
        },
    })
}

#[tokio::test]
async fn registration_intent_uses_canonical_origin_saved_scope_and_full_native_wire() {
    let server = MockServer::start().await;
    let scope = registration_scope();
    let request_id = Uuid::new_v4();
    let worker = Uuid::new_v4();
    let team = "ops/blue?#%";
    let prefix = "/api/v1/teams/ops%2Fblue%3F%23%25/workers/registrations";
    Mock::given(method("GET"))
        .and(path(format!("{prefix}/scope")))
        .and(header("Authorization", "Bearer GTEAMoriginal"))
        .and(header("Accept", "application/json"))
        .and(query_param_is_missing("ignored"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "error": false,
            "message": {
                "team_id": scope.team_id,
                "api_key_id": scope.api_key_id,
                "user_id": scope.user_id,
            },
        })))
        .expect(1)
        .mount(&server)
        .await;
    let client = GradientClient::new(
        Url::parse(&format!(
            "{}/ignored/prefix?ignored=secret#fragment",
            server.uri()
        ))
        .unwrap(),
        "GTEAMoriginal".into(),
    );
    let intent = client
        .prepare_registration(
            team,
            request_id,
            "  Builder  ",
            WorkerCapabilities {
                build: true,
                network: false,
                secrets: true,
                exec: false,
                eval: false,
            },
        )
        .await
        .unwrap();
    assert_eq!(intent.request_id, request_id);
    assert_eq!(intent.scope, scope);
    assert_eq!(intent.server_url, Url::parse(&server.uri()).unwrap());
    assert_eq!(intent.team, team);
    let saved = serde_json::to_value(&intent).unwrap();
    assert!(saved.get("api_key").is_none());
    assert!(saved.get("token").is_none());
    let intent: RegistrationIntent = serde_json::from_value(saved).unwrap();
    let url = format!("{prefix}/{request_id}");
    let mut response = created_registration_json(&intent, worker);
    response["registration"]["name"] = json!(SECRET_RESPONSE_VALUE);
    response["registration"]["url"] =
        json!("wss://user:opaque-worker-token@worker.example.com/proto");
    response["registration"]["nixos_configuration"] = json!(SECRET_RESPONSE_VALUE);
    Mock::given(method("PUT"))
        .and(path(&url))
        .and(header("Authorization", "Bearer GTEAMoriginal"))
        .and(query_param("team_id", scope.team_id.to_string()))
        .and(query_param("api_key_id", scope.api_key_id.to_string()))
        .and(query_param("user_id", scope.user_id.to_string()))
        .and(query_param_is_missing("ignored"))
        .and(body_json(json!({
            "display_name": "Builder",
            "enable_network": false,
            "enable_secrets": true,
            "enable_exec": false,
            "enable_eval": false,
            "enable_build": true,
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "error": false, "message": response,
        })))
        .expect(1)
        .mount(&server)
        .await;
    let created = client.put_registration(&intent).await.unwrap();
    let debug = format!("{created:?}");
    assert!(!debug.contains("opaque token"), "{debug}");
    assert!(!debug.contains("opaque-worker-token"), "{debug}");
    assert!(!debug.contains("services.gradient"), "{debug}");
    assert!(!debug.contains("worker.example.com"), "{debug}");
    assert!(debug.contains("[REDACTED]"), "{debug}");
    let RegistrationResult::Created {
        receipt,
        registration,
    } = created
    else {
        panic!("first PUT must expose the native registration");
    };
    assert_eq!(receipt.status, RegistrationStatus::Current);
    assert_eq!(registration.id, worker);
    assert_eq!(registration.peer_id, scope.team_id);
    assert_eq!(registration.token, "opaque token / no prescribed format");
    assert_eq!(registration.name, SECRET_RESPONSE_VALUE);
    assert_eq!(
        registration.url,
        "wss://user:opaque-worker-token@worker.example.com/proto"
    );
    assert_eq!(registration.nixos_configuration, SECRET_RESPONSE_VALUE);
    Mock::given(method("GET"))
        .and(path(&url))
        .and(header("Authorization", "Bearer GTEAMrotated"))
        .and(query_param("team_id", scope.team_id.to_string()))
        .and(query_param("api_key_id", scope.api_key_id.to_string()))
        .and(query_param("user_id", scope.user_id.to_string()))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "error": false, "message": receipt_json(&intent, worker, "current"),
        })))
        .expect(1)
        .mount(&server)
        .await;
    let rotated = GradientClient::new(Url::parse(&server.uri()).unwrap(), "GTEAMrotated".into());
    assert_eq!(rotated.get_registration(&intent).await.unwrap(), receipt);
    Mock::given(method("DELETE"))
        .and(path(&url))
        .and(query_param("team_id", scope.team_id.to_string()))
        .and(query_param("api_key_id", scope.api_key_id.to_string()))
        .and(query_param("user_id", scope.user_id.to_string()))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "error": false, "message": receipt_json(&intent, worker, "deleted"),
        })))
        .expect(2)
        .mount(&server)
        .await;
    for _ in 0..2 {
        let deleted = client.delete_registration(&intent).await.unwrap();
        assert_eq!(deleted.status, RegistrationStatus::Deleted);
        assert_eq!(deleted.worker_id, worker);
    }
}

#[test]
fn registration_intent_roundtrips_native_wire_defaults_not_config_capabilities() {
    assert!(
        serde_json::from_value::<WorkerRegistrationRequest>(json!({
            "display_name": "Builder", "build": false,
        }))
        .is_err()
    );
    let defaults = WorkerRegistrationRequest::new("Builder", WorkerCapabilities::default());
    assert_eq!(
        serde_json::to_value(&defaults).unwrap(),
        json!({
            "display_name": "Builder", "enable_network": true, "enable_secrets": true,
            "enable_exec": false, "enable_eval": true, "enable_build": true,
        })
    );
    let wire = json!({
        "display_name": "  Builder  ",
        "enable_network": false, "enable_secrets": false, "enable_exec": true,
        "enable_eval": false, "enable_build": false,
    });
    let request: WorkerRegistrationRequest = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(serde_json::to_value(&request).unwrap(), wire);
    let intent = RegistrationIntent::new(
        Uuid::nil(),
        Url::parse("HTTPS://GRADIENT.Example.COM:443/ignored?query=secret#fragment").unwrap(),
        "ops",
        registration_scope(),
        request,
    )
    .unwrap();
    assert_eq!(intent.server_url.as_str(), "https://gradient.example.com/");
    assert_eq!(intent.request.display_name, "Builder");
    let encoded = serde_json::to_value(&intent).unwrap();
    assert_eq!(
        serde_json::from_value::<RegistrationIntent>(encoded.clone()).unwrap(),
        intent
    );
    assert_eq!(encoded["request"]["enable_exec"], true);
    assert_eq!(encoded["request"]["enable_eval"], false);
    assert!(encoded["request"].get("exec").is_none());
}

#[test]
fn registration_receipts_roundtrip_native_fractional_timestamps() {
    for registered_at in [
        "2026-12-07T12:00:00",
        "2026-12-07T12:00:00.123",
        "2026-12-07T12:00:00.123456",
        "2026-12-07T12:00:00.123456789",
        "2024-02-29T12:00:00.123456789",
    ] {
        let wire = json!({
            "request_id": Uuid::new_v4(),
            "worker_id": Uuid::new_v4(),
            "peer_id": Uuid::new_v4(),
            "registered_at": registered_at,
            "registration_status": "current",
        });
        let receipt: Receipt = serde_json::from_value(wire.clone()).unwrap();
        assert_eq!(serde_json::to_value(receipt).unwrap(), wire);
    }
}

#[test]
fn registration_intent_rejects_url_userinfo_and_invalid_server_schemes() {
    let scope = registration_scope();
    for team in ["", " ", ".", ".."] {
        assert!(
            RegistrationIntent::new(
                Uuid::new_v4(),
                Url::parse("https://gradient.example.com/").unwrap(),
                team,
                scope,
                WorkerRegistrationRequest::new("Builder", WorkerCapabilities::default()),
            )
            .is_err()
        );
    }
    for raw in [
        "https://user:secret@gradient.example.com/",
        "http://user@gradient.example.com/",
        "file:///gradient",
        "ws://gradient.example.com/",
        "ftp://gradient.example.com/",
        "mailto:ops@example.com",
    ] {
        assert!(
            RegistrationIntent::new(
                Uuid::new_v4(),
                Url::parse(raw).unwrap(),
                "ops",
                scope,
                WorkerRegistrationRequest::new("Builder", WorkerCapabilities::default()),
            )
            .is_err(),
            "{raw}"
        );
    }
    let intent = RegistrationIntent::new(
        Uuid::new_v4(),
        Url::parse("https://gradient.example.com/").unwrap(),
        "ops",
        scope,
        WorkerRegistrationRequest::new("Builder", WorkerCapabilities::default()),
    )
    .unwrap();
    let encoded = serde_json::to_value(intent).unwrap();
    let mut worker_url = encoded.clone();
    worker_url["request"]["url"] = json!("wss://worker.example.com/proto?auth=fixture-secret");
    assert!(serde_json::from_value::<RegistrationIntent>(worker_url).is_err());
    let mut secret_field = encoded;
    secret_field["token"] = json!("must-not-enter-the-journal");
    assert!(serde_json::from_value::<RegistrationIntent>(secret_field).is_err());
}

#[tokio::test]
async fn saved_registration_urls_are_not_rewritten_and_are_validated_before_requests() {
    let server = MockServer::start().await;
    let intent = registration_intent(&server);
    let client = gradient(&server);
    for change in ["path", "query", "fragment", "server_userinfo"] {
        let mut saved = serde_json::to_value(&intent).unwrap();
        let mut url = intent.server_url.clone();
        match change {
            "path" => url.set_path("/saved-prefix"),
            "query" => url.set_query(Some("saved=value")),
            "fragment" => url.set_fragment(Some("saved")),
            "server_userinfo" => {
                url.set_username("user").unwrap();
                url.set_password(Some("secret")).unwrap();
            }
            _ => unreachable!(),
        }
        saved["server_url"] = json!(url.as_str());
        let loaded: RegistrationIntent = serde_json::from_value(saved.clone()).unwrap();
        assert_eq!(serde_json::to_value(&loaded).unwrap(), saved, "{change}");
        assert!(client.get_registration(&loaded).await.is_err(), "{change}");
        assert!(client.put_registration(&loaded).await.is_err(), "{change}");
        assert!(
            client.delete_registration(&loaded).await.is_err(),
            "{change}"
        );
    }
    assert!(server.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn saved_registration_intents_cannot_be_sent_to_another_origin_or_with_userinfo() {
    let server = MockServer::start().await;
    let other = MockServer::start().await;
    let intent = registration_intent(&server);
    let original = Url::parse(&server.uri()).unwrap();
    let mut other_scheme = original.clone();
    other_scheme.set_scheme("https").unwrap();
    let mut other_host = original.clone();
    other_host.set_host(Some("localhost")).unwrap();
    let mut userinfo = original;
    userinfo.set_username("user").unwrap();
    userinfo.set_password(Some("secret")).unwrap();
    for base in [
        Url::parse(&other.uri()).unwrap(),
        other_scheme,
        other_host,
        userinfo,
    ] {
        let client = GradientClient::new(base, "GTEAMkey".into());
        assert!(client.get_registration(&intent).await.is_err());
        assert!(client.put_registration(&intent).await.is_err());
        assert!(client.delete_registration(&intent).await.is_err());
    }
    let client = gradient(&server);
    let mut secret_origin = intent.clone();
    secret_origin.server_url.set_username("user").unwrap();
    assert!(client.get_registration(&secret_origin).await.is_err());
    assert!(client.put_registration(&secret_origin).await.is_err());
    assert!(client.delete_registration(&secret_origin).await.is_err());
    assert!(server.received_requests().await.unwrap().is_empty());
    assert!(other.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn created_registration_replies_are_validated_before_exposing_a_token() {
    for change in [
        "request",
        "receipt_team",
        "worker",
        "registration_team",
        "deleted",
        "replaced",
        "empty_token",
        "blank_token",
        "missing_registration",
        "unknown_state",
        "existing_token",
        "invalid_uuid",
        "invalid_date",
        "invalid_time",
        "invalid_timestamp",
    ] {
        let server = MockServer::start().await;
        let intent = registration_intent(&server);
        let mut message = created_registration_json(&intent, Uuid::new_v4());
        match change {
            "request" => message["receipt"]["request_id"] = json!(Uuid::new_v4()),
            "receipt_team" => message["receipt"]["peer_id"] = json!(Uuid::new_v4()),
            "worker" => message["registration"]["id"] = json!(Uuid::new_v4()),
            "registration_team" => message["registration"]["peer_id"] = json!(Uuid::new_v4()),
            "deleted" | "replaced" => message["receipt"]["registration_status"] = json!(change),
            "empty_token" => message["registration"]["token"] = json!(""),
            "blank_token" => message["registration"]["token"] = json!(" \n\t"),
            "missing_registration" => {
                message.as_object_mut().unwrap().remove("registration");
            }
            "unknown_state" => message["state"] = json!(SECRET_RESPONSE_VALUE),
            "existing_token" => message["state"] = json!("existing"),
            "invalid_uuid" => message["registration"]["id"] = json!(SECRET_RESPONSE_VALUE),
            "invalid_date" => message["receipt"]["registered_at"] = json!("2026-02-30T12:00:00"),
            "invalid_time" => message["receipt"]["registered_at"] = json!("2026-12-07T25:00:00"),
            "invalid_timestamp" => {
                message["receipt"]["registered_at"] = json!(SECRET_RESPONSE_VALUE)
            }
            _ => unreachable!(),
        }
        Mock::given(method("PUT"))
            .and(path(format!(
                "/api/v1/teams/ops/workers/registrations/{}",
                intent.request_id
            )))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "error": false, "message": message,
            })))
            .expect(1)
            .mount(&server)
            .await;
        let error = gradient(&server)
            .put_registration(&intent)
            .await
            .unwrap_err();
        for rendered in [error.to_string(), format!("{error:?}")] {
            assert!(
                !rendered.contains("opaque-worker-token"),
                "{change}: {rendered}"
            );
            assert!(!rendered.contains("opaque token"), "{change}: {rendered}");
            assert!(
                !rendered.contains("services.gradient"),
                "{change}: {rendered}"
            );
        }
    }
}

#[tokio::test]
async fn existing_and_get_receipts_preserve_status_but_retirement_requires_deleted() {
    for status in ["current", "deleted", "replaced"] {
        let server = MockServer::start().await;
        let intent = registration_intent(&server);
        let worker = Uuid::new_v4();
        let receipt = receipt_json(&intent, worker, status);
        let url = format!(
            "/api/v1/teams/ops/workers/registrations/{}",
            intent.request_id
        );
        for method_name in ["GET", "DELETE"] {
            Mock::given(method(method_name))
                .and(path(&url))
                .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                    "error": false, "message": receipt,
                })))
                .expect(1)
                .mount(&server)
                .await;
        }
        Mock::given(method("PUT"))
            .and(path(&url))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "error": false, "message": { "state": "existing", "receipt": receipt },
            })))
            .expect(1)
            .mount(&server)
            .await;
        let client = gradient(&server);
        let read = client.get_registration(&intent).await.unwrap();
        let existing = client.put_registration(&intent).await.unwrap();
        assert_eq!(existing, RegistrationResult::Existing { receipt: read });
        let deleted = client.delete_registration(&intent).await;
        assert_eq!(deleted.is_ok(), status == "deleted");
    }
}

#[tokio::test]
async fn receipt_identity_and_strict_registration_envelopes_fail_closed() {
    for change in [
        "request",
        "team",
        "unknown_status",
        "invalid_uuid",
        "invalid_date",
        "invalid_time",
        "invalid_timestamp",
        "error",
        "missing_error",
    ] {
        let server = MockServer::start().await;
        let intent = registration_intent(&server);
        let mut receipt = receipt_json(&intent, Uuid::new_v4(), "deleted");
        match change {
            "request" => receipt["request_id"] = json!(Uuid::new_v4()),
            "team" => receipt["peer_id"] = json!(Uuid::new_v4()),
            "unknown_status" => receipt["registration_status"] = json!(SECRET_RESPONSE_VALUE),
            "invalid_uuid" => receipt["worker_id"] = json!(SECRET_RESPONSE_VALUE),
            "invalid_date" => receipt["registered_at"] = json!("2026-02-30T12:00:00"),
            "invalid_time" => receipt["registered_at"] = json!("2026-12-07T25:00:00"),
            "invalid_timestamp" => receipt["registered_at"] = json!(SECRET_RESPONSE_VALUE),
            _ => {}
        }
        for method_name in ["GET", "DELETE", "PUT"] {
            let message = if method_name == "PUT" {
                json!({ "state": "existing", "receipt": receipt })
            } else {
                receipt.clone()
            };
            let mut envelope = json!({ "error": change == "error", "message": message });
            if change == "missing_error" {
                envelope.as_object_mut().unwrap().remove("error");
            }
            Mock::given(method(method_name))
                .and(path(format!(
                    "/api/v1/teams/ops/workers/registrations/{}",
                    intent.request_id
                )))
                .respond_with(ResponseTemplate::new(200).set_body_json(envelope))
                .expect(1)
                .mount(&server)
                .await;
        }
        let client = gradient(&server);
        let errors = [
            client.get_registration(&intent).await.unwrap_err(),
            client.put_registration(&intent).await.unwrap_err(),
            client.delete_registration(&intent).await.unwrap_err(),
        ];
        for error in errors {
            for rendered in [error.to_string(), format!("{error:?}")] {
                assert!(
                    !rendered.contains("opaque-worker-token"),
                    "{change}: {rendered}"
                );
                assert!(
                    !rendered.contains("services.gradient"),
                    "{change}: {rendered}"
                );
            }
        }
    }
}

#[tokio::test]
async fn registration_http_errors_keep_native_status_without_refresh_or_fallback() {
    for (status, code) in [
        (400, "bad_request"),
        (400, "json_parsing"),
        (400, "input_validation"),
        (400, "validation"),
        (401, "unauthorized"),
        (401, "invalid_credentials"),
        (403, "forbidden"),
        (403, "forbidden_source_ip"),
        (404, "not_found"),
        (409, "conflict"),
        (429, "rate_limit_exceeded"),
        (503, "service_unavailable"),
        (500, "internal"),
    ] {
        let server = MockServer::start().await;
        let intent = registration_intent(&server);
        Mock::given(method("PUT"))
            .and(path(format!(
                "/api/v1/teams/ops/workers/registrations/{}",
                intent.request_id
            )))
            .and(query_param(
                "api_key_id",
                intent.scope.api_key_id.to_string(),
            ))
            .respond_with(ResponseTemplate::new(status).set_body_json(json!({
                "error": true, "code": code,
                "message": SECRET_RESPONSE_VALUE,
                "token": "opaque-worker-token",
                "extra": { "nixos_configuration": SECRET_RESPONSE_VALUE },
            })))
            .expect(1)
            .mount(&server)
            .await;
        let error = gradient(&server)
            .put_registration(&intent)
            .await
            .unwrap_err();
        let native = error.downcast_ref::<ApiError>().unwrap();
        assert_eq!(native.status.as_u16(), status);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&native.body).unwrap(),
            json!({ "code": code })
        );
        for rendered in [error.to_string(), format!("{error:?}")] {
            assert!(rendered.contains(code), "{rendered}");
            assert!(!rendered.contains("opaque-worker-token"), "{rendered}");
            assert!(!rendered.contains("services.gradient"), "{rendered}");
        }
        assert_eq!(server.received_requests().await.unwrap().len(), 1);
    }
}

#[tokio::test]
async fn registration_errors_omit_unknown_or_malformed_codes_and_all_response_data() {
    for body in [
        json!({
            "code": "opaque-worker-token",
            "message": "opaque-worker-token services.gradient.worker.enable = true;",
            "extra": { "token": "opaque-worker-token" },
        })
        .to_string(),
        json!({ "code": { "token": "opaque-worker-token" }, "message": "services.gradient" })
            .to_string(),
        json!({ "code": null, "message": "opaque-worker-token" }).to_string(),
        json!({ "message": "opaque-worker-token", "extra": "services.gradient" }).to_string(),
        "opaque-worker-token services.gradient".to_owned(),
        r#"{"code":"conflict","message":"opaque-worker-token""#.to_owned(),
    ] {
        let server = MockServer::start().await;
        let intent = registration_intent(&server);
        Mock::given(method("PUT"))
            .and(path(format!(
                "/api/v1/teams/ops/workers/registrations/{}",
                intent.request_id
            )))
            .respond_with(ResponseTemplate::new(500).set_body_string(&body))
            .expect(1)
            .mount(&server)
            .await;
        let error = gradient(&server)
            .put_registration(&intent)
            .await
            .unwrap_err();
        let native = error.downcast_ref::<ApiError>().unwrap();
        assert_eq!(native.status.as_u16(), 500);
        assert_eq!(native.body, "{}");
        for rendered in [error.to_string(), format!("{error:?}")] {
            assert!(!rendered.contains("opaque-worker-token"), "{rendered}");
            assert!(!rendered.contains("services.gradient"), "{rendered}");
            assert!(!rendered.contains("conflict"), "{rendered}");
        }
    }
}

#[tokio::test]
async fn scope_discovery_requires_a_success_envelope() {
    for error_field in [Some(true), None] {
        let server = MockServer::start().await;
        let scope = registration_scope();
        let mut envelope = json!({ "message": {
            "team_id": scope.team_id, "api_key_id": scope.api_key_id, "user_id": scope.user_id,
        }});
        if let Some(error) = error_field {
            envelope["error"] = json!(error);
        }
        Mock::given(method("GET"))
            .and(path("/api/v1/teams/ops/workers/registrations/scope"))
            .respond_with(ResponseTemplate::new(200).set_body_json(envelope))
            .expect(1)
            .mount(&server)
            .await;
        assert!(
            gradient(&server)
                .prepare_registration(
                    "ops",
                    Uuid::new_v4(),
                    "Builder",
                    WorkerCapabilities::default(),
                )
                .await
                .is_err()
        );
    }
}

#[tokio::test]
async fn registration_requests_reject_redirects_before_contacting_the_target() {
    for status in [301, 302, 303, 307, 308] {
        for same_origin in [true, false] {
            for operation in ["scope", "get", "put", "delete"] {
                let server = MockServer::start().await;
                let other = MockServer::start().await;
                let target = if same_origin { &server } else { &other };
                let intent = registration_intent(&server);
                let request_path = if operation == "scope" {
                    "/api/v1/teams/ops/workers/registrations/scope".to_owned()
                } else {
                    format!(
                        "/api/v1/teams/ops/workers/registrations/{}",
                        intent.request_id
                    )
                };
                let request_method = match operation {
                    "put" => "PUT",
                    "delete" => "DELETE",
                    _ => "GET",
                };
                Mock::given(path("/unapproved-receiver"))
                    .respond_with(
                        ResponseTemplate::new(200).set_body_json(json!({ "unexpected": true })),
                    )
                    .expect(0)
                    .mount(target)
                    .await;
                Mock::given(method(request_method))
                    .and(path(request_path))
                    .respond_with(
                        ResponseTemplate::new(status).insert_header(
                            "Location",
                            format!("{}/unapproved-receiver", target.uri()),
                        ),
                    )
                    .expect(1)
                    .mount(&server)
                    .await;
                let client = gradient(&server);
                let error = match operation {
                    "scope" => client
                        .prepare_registration(
                            "ops",
                            intent.request_id,
                            "Builder",
                            WorkerCapabilities::default(),
                        )
                        .await
                        .unwrap_err(),
                    "get" => client.get_registration(&intent).await.unwrap_err(),
                    "put" => client.put_registration(&intent).await.unwrap_err(),
                    "delete" => client.delete_registration(&intent).await.unwrap_err(),
                    _ => unreachable!(),
                };
                assert_eq!(
                    error.downcast_ref::<ApiError>().unwrap().status.as_u16(),
                    status
                );
                assert_eq!(server.received_requests().await.unwrap().len(), 1);
                assert!(other.received_requests().await.unwrap().is_empty());
            }
        }
    }
}

#[tokio::test]
async fn legacy_registration_keeps_accepting_minimal_envelopes() {
    let server = MockServer::start().await;
    let worker = Uuid::new_v4();
    let team = Uuid::new_v4();
    Mock::given(method("POST"))
        .and(path("/api/v1/teams/ops/workers"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "message": {
                "id": worker, "peer_id": team, "token": "legacy-token",
            }})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let registered = gradient(&server)
        .register_team_worker("ops", "Builder")
        .await
        .unwrap();
    assert_eq!(registered.worker_id, worker);
    assert_eq!(registered.team, team);
    assert_eq!(registered.token, "legacy-token");
}

#[tokio::test]
async fn legacy_registration_keeps_its_existing_error_body() {
    let server = MockServer::start().await;
    let body = r#"{"error":true,"code":"conflict","message":"legacy detail"}"#;
    Mock::given(method("POST"))
        .and(path("/api/v1/teams/ops/workers"))
        .respond_with(ResponseTemplate::new(409).set_body_string(body))
        .expect(1)
        .mount(&server)
        .await;
    let error = gradient(&server)
        .register_team_worker("ops", "Builder")
        .await
        .unwrap_err();
    let native = error.downcast_ref::<ApiError>().unwrap();
    assert_eq!(native.status.as_u16(), 409);
    assert_eq!(native.body, body);
    assert!(error.to_string().contains("legacy detail"));
}

#[tokio::test]
async fn legacy_registration_keeps_its_existing_redirect_policy() {
    let server = MockServer::start().await;
    let worker = Uuid::new_v4();
    let team = Uuid::new_v4();
    Mock::given(method("POST"))
        .and(path("/api/v1/teams/ops/workers"))
        .respond_with(
            ResponseTemplate::new(307)
                .insert_header("Location", format!("{}/legacy-receiver", server.uri())),
        )
        .expect(1)
        .mount(&server)
        .await;
    Mock::given(method("POST"))
        .and(path("/legacy-receiver"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({ "message": {
                "id": worker, "peer_id": team, "token": "legacy-token",
            }})),
        )
        .expect(1)
        .mount(&server)
        .await;
    let registered = gradient(&server)
        .register_team_worker("ops", "Builder")
        .await
        .unwrap();
    assert_eq!(registered.worker_id, worker);
    assert_eq!(registered.team, team);
    assert_eq!(registered.token, "legacy-token");
}

#[tokio::test]
async fn team_demand_parses_builds_and_eval_gaps() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v1/teams/ops/workers/demand"))
        .and(query_param("projects", "web,api"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "error": false,
            "message": {
                "builds": [{ "architecture": "aarch64-linux", "required_features": ["kvm"], "build_count": 3 }],
                "network": 0,
                "secrets": 0,
                "eval": 2
            }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let projects = vec!["web".to_string(), "api".to_string()];
    let demand = gradient(&server)
        .team_demand("ops", Some(&projects))
        .await
        .unwrap();
    assert_eq!(
        demand.builds,
        [UnmetRequirement {
            architecture: "aarch64-linux".into(),
            required_features: vec!["kvm".into()],
            build_count: 3,
        }]
    );
    assert_eq!((demand.network, demand.secrets, demand.eval), (0, 0, 2));
}

#[tokio::test]
async fn team_demand_without_allowlist_sends_no_projects_parameter() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/v1/teams/ops/workers/demand"))
        .and(query_param_is_missing("projects"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "error": false,
            "message": { "builds": [], "network": 1, "secrets": 0, "eval": 0 }
        })))
        .expect(1)
        .mount(&server)
        .await;

    let demand = gradient(&server).team_demand("ops", None).await.unwrap();
    assert_eq!(demand.network, 1);
}

#[tokio::test]
async fn put_file_sends_sha_when_updating() {
    let server = MockServer::start().await;
    Mock::given(method("PUT"))
        .and(path(
            "/repos/acme/runners/contents/.github/workflows/gradient-worker.yml",
        ))
        .and(body_json(json!({
            "message": "update gradient worker workflow",
            "content": "aGVsbG8=",
            "sha": "abc123"
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({})))
        .expect(1)
        .mount(&server)
        .await;

    github(&server)
        .put_file(
            ".github/workflows/gradient-worker.yml",
            "hello",
            Some("abc123"),
            "update gradient worker workflow",
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn file_decodes_content_and_treats_404_as_missing() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/repos/acme/runners/contents/present.yml"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "encoding": "base64",
            "content": "aGVs\nbG8=\n",
            "sha": "abc123"
        })))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/repos/acme/runners/contents/missing.yml"))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;

    let client = github(&server);
    assert_eq!(
        client.file("present.yml").await.unwrap(),
        Some(("hello".into(), "abc123".into()))
    );
    assert_eq!(client.file("missing.yml").await.unwrap(), None);
}
