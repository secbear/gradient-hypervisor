use crate::config::Kubernetes;
use crate::rest::{
    http_client, http_client_for_publication, http_client_trusting, send, status_of,
};
use crate::state::{Launch, PublicationCheckpoint};
use anyhow::{Context, anyhow, ensure};
use k8s_openapi::api::core::v1::Pod as NativePod;
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{
    DeleteOptions, ObjectMeta as NativeObjectMeta, Preconditions,
};
use reqwest::redirect::Policy;
use reqwest::{Client, Method, Request, RequestBuilder, StatusCode};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;
use url::{Host, Url};
use uuid::Uuid;

use super::pod::{matches_publication_pod, pod_name};

const IN_CLUSTER_CA: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";
const OBSERVATION_REQUEST_TIMEOUT: Duration = Duration::from_secs(1);
const PUBLICATION_TOKEN_TIMEOUT: Duration = Duration::from_secs(5);

#[derive(Clone)]
pub struct KubernetesClient {
    http: Client,
    publication_http: Client,
    api: Url,
    token_file: PathBuf,
    namespace: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KubernetesPublicationTarget(pub(crate) [u8; 32]);

#[derive(Debug, PartialEq, Eq)]
pub(super) enum PublicationPodObservation {
    TargetMismatch,
    HttpNotFound,
    IdentityMismatch,
    MatchingPod,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Pod {
    pub metadata: ObjectMeta,
    #[serde(default)]
    pub status: Option<PodStatus>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ObjectMeta {
    pub name: String,
    #[serde(default)]
    pub uid: String,
    #[serde(default)]
    pub labels: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PodStatus {
    #[serde(default)]
    pub phase: Option<String>,
    #[serde(default)]
    pub container_statuses: Vec<ContainerStatus>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ContainerStatus {
    #[serde(default)]
    pub state: Option<ContainerState>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ContainerState {
    #[serde(default)]
    pub waiting: Option<Waiting>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Waiting {
    #[serde(default)]
    pub reason: Option<String>,
}

#[derive(Deserialize)]
struct PodList {
    items: Vec<Pod>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ObjectAcknowledgement {
    api_version: String,
    kind: String,
    metadata: NativeObjectMeta,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PublicationPod {
    api_version: String,
    kind: String,
    #[serde(flatten)]
    pod: NativePod,
}

impl PublicationPod {
    fn is_v1_pod(&self) -> bool {
        self.api_version == "v1" && self.kind == "Pod"
    }
}

impl KubernetesClient {
    pub fn new(config: &Kubernetes) -> anyhow::Result<KubernetesClient> {
        let (api, ca_file) = match &config.api_server {
            Some(api) => (api.clone(), config.ca_file.clone()),
            None => (
                in_cluster_api()?,
                Some(
                    config
                        .ca_file
                        .clone()
                        .unwrap_or_else(|| PathBuf::from(IN_CLUSTER_CA)),
                ),
            ),
        };
        let direct_publication = api.scheme() == "http";
        let (http, publication_http) = match ca_file {
            Some(path) => {
                let ca =
                    std::fs::read(&path).with_context(|| format!("reading {}", path.display()))?;
                (
                    http_client_trusting(&ca, Policy::default())?,
                    http_client_for_publication(Some(&ca), direct_publication)?,
                )
            }
            None => (
                http_client(),
                http_client_for_publication(None, direct_publication)?,
            ),
        };
        Ok(KubernetesClient {
            http,
            publication_http,
            api,
            token_file: config.token_file.clone(),
            namespace: config.namespace.clone(),
        })
    }

    pub fn with_api_url(api: Url, token_file: PathBuf, namespace: &str) -> KubernetesClient {
        KubernetesClient {
            http: http_client(),
            publication_http: http_client_for_publication(None, api.scheme() == "http")
                .expect("TLS backend initializes"),
            api,
            token_file,
            namespace: namespace.to_owned(),
        }
    }

    /// A fingerprint of the configured route, not proof of cluster or namespace identity.
    pub fn publication_target(&self) -> anyhow::Result<KubernetesPublicationTarget> {
        let mut api = self.api.clone();
        let loopback = match api.host() {
            Some(Host::Ipv4(ip)) => ip.is_loopback(),
            Some(Host::Ipv6(ip)) => ip.is_loopback(),
            _ => false,
        };
        ensure!(
            (api.scheme() == "https" || (api.scheme() == "http" && loopback))
                && api.has_host()
                && api.username().is_empty()
                && api.password().is_none()
                && api.query().is_none()
                && api.fragment().is_none(),
            "invalid Kubernetes publication API URL"
        );
        let namespace = &self.namespace;
        ensure!(
            (1..=63).contains(&namespace.len())
                && !namespace.starts_with('-')
                && !namespace.ends_with('-')
                && namespace
                    .bytes()
                    .all(|b| { b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' }),
            "invalid Kubernetes publication namespace"
        );
        api.set_path(&self.namespaced_api_path());
        Ok(KubernetesPublicationTarget(
            Sha256::digest(api.as_str()).into(),
        ))
    }

    fn namespaced_api_path(&self) -> String {
        let prefix = self.api.path().trim_end_matches('/');
        format!("{prefix}/api/v1/namespaces/{}", self.namespace)
    }

    fn request(&self, method: Method, resource: &str) -> anyhow::Result<RequestBuilder> {
        let token = std::fs::read_to_string(&self.token_file)
            .with_context(|| format!("reading {}", self.token_file.display()))?;
        Ok(self.request_with(&self.http, method, resource, token.trim()))
    }

    async fn publication_request(
        &self,
        method: Method,
        resource: &str,
    ) -> anyhow::Result<RequestBuilder> {
        let token = tokio::time::timeout(
            PUBLICATION_TOKEN_TIMEOUT,
            tokio::fs::read_to_string(&self.token_file),
        )
        .await??;
        let token = token.trim();
        ensure!(!token.is_empty(), "empty Kubernetes publication token");
        Ok(self.request_with(&self.publication_http, method, resource, token))
    }

    fn request_with(
        &self,
        http: &Client,
        method: Method,
        resource: &str,
        token: &str,
    ) -> RequestBuilder {
        let mut url = self.api.clone();
        url.set_path(&format!("{}/{resource}", self.namespaced_api_path()));
        http.request(method, url)
            .bearer_auth(token)
            .header("Accept", "application/json")
    }

    pub(super) async fn observe_publication_pod(
        &self,
        checkpoint: &PublicationCheckpoint,
        connection: &str,
        launch_id: Uuid,
        worker_id: Uuid,
    ) -> anyhow::Result<PublicationPodObservation> {
        use PublicationPodObservation::*;

        if self.publication_target()? != checkpoint.target {
            return Ok(TargetMismatch);
        }
        let name = pod_name(launch_id);
        let response = self
            .publication_request(Method::GET, &format!("pods/{name}"))
            .await
            .map_err(|_| anyhow!("building publication Pod request"))?
            .timeout(OBSERVATION_REQUEST_TIMEOUT)
            .send()
            .await
            .map_err(|error| {
                if error.is_timeout() {
                    anyhow!("publication Pod request timed out")
                } else {
                    anyhow!("publication Pod request failed")
                }
            })?;
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(HttpNotFound);
        }
        ensure!(
            status == StatusCode::OK,
            "publication Pod request returned {status}"
        );
        let pod: PublicationPod = response
            .json()
            .await
            .map_err(|_| anyhow!("invalid publication Pod response"))?;
        Ok(
            if pod.is_v1_pod()
                && matches_publication_pod(
                    &pod.pod,
                    &name,
                    &self.namespace,
                    connection,
                    launch_id,
                    worker_id,
                    checkpoint.pod_uid.as_deref(),
                )
            {
                MatchingPod
            } else {
                IdentityMismatch
            },
        )
    }

    pub(super) async fn publication_create_request(
        &self,
        resource: &str,
        manifest: &Value,
    ) -> anyhow::Result<Request> {
        self.publication_request(Method::POST, resource)
            .await
            .and_then(|request| Ok(request.json(manifest).build()?))
            .map_err(|_| anyhow!("building publication request for {resource}"))
    }

    async fn create_for_publication<T: DeserializeOwned>(
        &self,
        resource: &str,
        request: Request,
    ) -> anyhow::Result<T> {
        let response = self
            .publication_http
            .execute(request)
            .await
            .map_err(|_| anyhow!("publication request for {resource} failed"))?;
        let status = response.status();
        ensure!(
            status == StatusCode::CREATED,
            "publication request for {resource} returned {status}"
        );
        response
            .json()
            .await
            .map_err(|_| anyhow!("invalid publication response for {resource}"))
    }

    pub(super) async fn create_publication_pod(
        &self,
        request: Request,
        launch: &Launch,
        worker_id: Uuid,
    ) -> anyhow::Result<ObjectMeta> {
        let pod: PublicationPod = self.create_for_publication("pods", request).await?;
        ensure!(
            pod.is_v1_pod()
                && matches_publication_pod(
                    &pod.pod,
                    &launch.external_id,
                    &self.namespace,
                    &launch.connection,
                    launch.id,
                    worker_id,
                    None,
                ),
            "publication Pod identity mismatch"
        );
        Ok(ObjectMeta {
            name: launch.external_id.clone(),
            uid: pod
                .pod
                .metadata
                .uid
                .context("publication Pod UID missing")?,
            labels: pod.pod.metadata.labels.unwrap_or_default(),
        })
    }

    pub(super) async fn create_publication_secret(
        &self,
        request: Request,
        pod: &ObjectMeta,
    ) -> anyhow::Result<String> {
        let secret: ObjectAcknowledgement = self.create_for_publication("secrets", request).await?;
        ensure!(
            secret.api_version == "v1"
                && secret.kind == "Secret"
                && secret.metadata.name.as_deref() == Some(&pod.name)
                && secret.metadata.namespace.as_deref() == Some(&self.namespace)
                && secret
                    .metadata
                    .owner_references
                    .as_deref()
                    .is_some_and(|owners| {
                        matches!(owners, [owner] if owner.api_version == "v1"
                        && owner.kind == "Pod" && owner.name == pod.name && owner.uid == pod.uid)
                    }),
            "publication Secret identity mismatch"
        );
        secret
            .metadata
            .uid
            .filter(|uid| !uid.trim().is_empty())
            .context("publication Secret UID missing")
    }

    pub(super) async fn delete_publication_pod(
        &self,
        launch: &Launch,
        pod_uid: &str,
    ) -> anyhow::Result<()> {
        let name = pod_name(launch.id);
        let options = DeleteOptions {
            api_version: Some("v1".into()),
            kind: Some("DeleteOptions".into()),
            preconditions: Some(Preconditions {
                uid: Some(pod_uid.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let response = self
            .publication_request(Method::DELETE, &format!("pods/{name}"))
            .await
            .map_err(|_| anyhow!("building publication Pod deletion request"))?
            .json(&options)
            .send()
            .await
            .map_err(|_| anyhow!("publication Pod deletion request failed"))?;
        let status = response.status();
        ensure!(
            matches!(status, StatusCode::OK | StatusCode::ACCEPTED),
            "publication Pod deletion returned {status}"
        );
        let pod: ObjectAcknowledgement = response
            .json()
            .await
            .map_err(|_| anyhow!("invalid publication Pod deletion response"))?;
        ensure!(
            pod.api_version == "v1"
                && pod.kind == "Pod"
                && pod.metadata.namespace.as_deref() == Some(&self.namespace)
                && pod.metadata.name.as_deref() == Some(&name)
                && pod.metadata.uid.as_deref() == Some(pod_uid),
            "publication Pod deletion identity mismatch"
        );
        Ok(())
    }

    pub async fn create_pod(&self, pod: &Value) -> anyhow::Result<Pod> {
        let request = self.request(Method::POST, "pods")?.json(pod);
        Ok(send(&self.http, request).await?.json().await?)
    }

    pub async fn create_secret(&self, secret: &Value) -> anyhow::Result<()> {
        let request = self.request(Method::POST, "secrets")?.json(secret);
        send(&self.http, request).await?;
        Ok(())
    }

    pub async fn pod(&self, name: &str) -> anyhow::Result<Option<Pod>> {
        let request = self.request(Method::GET, &format!("pods/{name}"))?;
        match send(&self.http, request).await {
            Ok(response) => Ok(Some(response.json().await?)),
            Err(error) if status_of(&error) == Some(StatusCode::NOT_FOUND) => Ok(None),
            Err(error) => Err(error),
        }
    }

    pub async fn pods(&self, label_selector: &str) -> anyhow::Result<Vec<Pod>> {
        let request = self
            .request(Method::GET, "pods")?
            .query(&[("labelSelector", label_selector)]);
        let list: PodList = send(&self.http, request).await?.json().await?;
        Ok(list.items)
    }

    pub async fn delete_pod(&self, name: &str) -> anyhow::Result<()> {
        let request = self.request(Method::DELETE, &format!("pods/{name}"))?;
        match send(&self.http, request).await {
            Err(error) if status_of(&error) != Some(StatusCode::NOT_FOUND) => Err(error),
            _ => Ok(()),
        }
    }
}

fn in_cluster_api() -> anyhow::Result<Url> {
    let host = std::env::var("KUBERNETES_SERVICE_HOST")
        .context("kubernetes.apiServer is unset and KUBERNETES_SERVICE_HOST is missing")?;
    let port = std::env::var("KUBERNETES_SERVICE_PORT").unwrap_or_else(|_| "443".to_owned());
    let host = if host.contains(':') {
        format!("[{host}]")
    } else {
        host
    };
    Ok(Url::parse(&format!("https://{host}:{port}"))?)
}
