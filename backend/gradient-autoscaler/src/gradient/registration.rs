use super::GradientClient;
use crate::config::WorkerCapabilities;
use crate::rest::send;
use anyhow::ensure;
use chrono::NaiveDateTime;
use reqwest::{Method, RequestBuilder};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::fmt;
use url::Url;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegistrationScope {
    pub team_id: Uuid,
    pub api_key_id: Uuid,
    pub user_id: Uuid,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerRegistrationRequest {
    pub display_name: String,
    pub enable_network: bool,
    pub enable_secrets: bool,
    pub enable_exec: bool,
    pub enable_eval: bool,
    pub enable_build: bool,
}

impl WorkerRegistrationRequest {
    pub fn new(display_name: impl Into<String>, capabilities: WorkerCapabilities) -> Self {
        Self {
            display_name: display_name.into(),
            enable_network: capabilities.network,
            enable_secrets: capabilities.secrets,
            enable_exec: capabilities.exec,
            enable_eval: capabilities.eval,
            enable_build: capabilities.build,
        }
    }
}

/// Persisted inputs only; worker credentials belong to the one-time response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RegistrationIntent {
    pub request_id: Uuid,
    pub server_url: Url,
    pub team: String,
    pub scope: RegistrationScope,
    pub request: WorkerRegistrationRequest,
}

impl RegistrationIntent {
    pub fn new(
        request_id: Uuid,
        server_url: Url,
        team: impl Into<String>,
        scope: RegistrationScope,
        mut request: WorkerRegistrationRequest,
    ) -> anyhow::Result<Self> {
        request.display_name = request.display_name.trim().to_owned();
        let intent = Self {
            request_id,
            server_url: canonical_origin(&server_url)?,
            team: team.into(),
            scope,
            request,
        };
        intent.validate()?;
        Ok(intent)
    }

    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            self.server_url == canonical_origin(&self.server_url)?,
            "registration intent server URL must be a canonical API origin"
        );
        validate_team(&self.team)?;
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RegistrationStatus {
    Current,
    Deleted,
    Replaced,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub request_id: Uuid,
    pub worker_id: Uuid,
    pub peer_id: Uuid,
    pub registered_at: NaiveDateTime,
    #[serde(rename = "registration_status")]
    pub status: RegistrationStatus,
}

impl Receipt {
    fn validate(&self, intent: &RegistrationIntent) -> anyhow::Result<()> {
        ensure!(
            self.request_id == intent.request_id,
            "registration receipt has a different request ID"
        );
        ensure!(
            self.peer_id == intent.scope.team_id,
            "registration receipt has a different team ID"
        );
        Ok(())
    }
}

#[derive(Clone, PartialEq, Eq, Deserialize)]
pub struct WorkerRegistrationResponse {
    pub id: Uuid,
    pub name: String,
    pub url: String,
    pub peer_id: Uuid,
    pub token: String,
    pub nixos_configuration: String,
}

impl fmt::Debug for WorkerRegistrationResponse {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("WorkerRegistrationResponse")
            .field("id", &self.id)
            .field("peer_id", &self.peer_id)
            .field("token", &"[REDACTED]")
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub enum RegistrationResult {
    Created {
        receipt: Receipt,
        registration: WorkerRegistrationResponse,
    },
    Existing {
        receipt: Receipt,
    },
}

impl RegistrationResult {
    pub(crate) fn validate(&self, intent: &RegistrationIntent) -> anyhow::Result<()> {
        match self {
            Self::Created {
                receipt,
                registration,
            } => {
                receipt.validate(intent)?;
                ensure!(
                    receipt.status == RegistrationStatus::Current,
                    "created registration receipt is not current"
                );
                ensure!(
                    receipt.worker_id == registration.id,
                    "created registration has a different worker ID"
                );
                ensure!(
                    receipt.peer_id == registration.peer_id,
                    "created registration has a different team ID"
                );
                ensure!(
                    !registration.token.trim().is_empty(),
                    "created registration has an empty token"
                );
            }
            Self::Existing { receipt } => receipt.validate(intent)?,
        }
        Ok(())
    }
}

#[derive(Deserialize)]
struct RegistrationEnvelope<T> {
    error: bool,
    message: T,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SourceErrorCode {
    BadRequest,
    JsonParsing,
    InputValidation,
    Validation,
    Unauthorized,
    InvalidCredentials,
    Forbidden,
    ForbiddenSourceIp,
    NotFound,
    Conflict,
    RateLimitExceeded,
    ServiceUnavailable,
    Internal,
}

#[derive(Default, Serialize, Deserialize)]
struct RegistrationErrorSummary {
    #[serde(skip_serializing_if = "Option::is_none")]
    code: Option<SourceErrorCode>,
}

fn sanitize_registration_error(mut error: anyhow::Error) -> anyhow::Error {
    if let Some(api_error) = error.downcast_mut::<super::ApiError>() {
        // Error bodies can contain one-time credentials; retain only known native codes.
        let summary: RegistrationErrorSummary =
            serde_json::from_str(&api_error.body).unwrap_or_default();
        api_error.body = serde_json::to_string(&summary).unwrap_or_default();
    }
    error
}

fn ensure_no_userinfo(url: &Url) -> anyhow::Result<()> {
    ensure!(
        url.username().is_empty() && url.password().is_none(),
        "registration URLs must not contain user information"
    );
    Ok(())
}

fn canonical_origin(url: &Url) -> anyhow::Result<Url> {
    ensure!(
        matches!(url.scheme(), "http" | "https") && url.has_host(),
        "registration server URL must use HTTP or HTTPS with a host"
    );
    ensure_no_userinfo(url)?;
    let mut origin = url.clone();
    origin.set_path("/");
    origin.set_query(None);
    origin.set_fragment(None);
    Ok(origin)
}

fn validate_team(team: &str) -> anyhow::Result<()> {
    ensure!(
        !team.trim().is_empty() && team != "." && team != "..",
        "registration team must be a nonempty URL path segment"
    );
    Ok(())
}

impl GradientClient {
    fn registration_request(
        &self,
        method: Method,
        team: &str,
        resource: &str,
    ) -> anyhow::Result<RequestBuilder> {
        validate_team(team)?;
        let mut url = canonical_origin(&self.base)?;
        url.path_segments_mut()
            .map_err(|()| anyhow::anyhow!("registration server URL cannot hold path segments"))?
            .clear()
            .extend([
                "api",
                "v1",
                "teams",
                team,
                "workers",
                "registrations",
                resource,
            ]);
        Ok(self
            .registration_http
            .request(method, url)
            .bearer_auth(&self.api_key)
            .header("Accept", "application/json"))
    }

    fn intent_request(
        &self,
        method: Method,
        intent: &RegistrationIntent,
    ) -> anyhow::Result<RequestBuilder> {
        self.validate_registration_intent(intent)?;
        Ok(self
            .registration_request(method, &intent.team, &intent.request_id.to_string())?
            .query(&intent.scope))
    }

    pub(crate) fn validate_registration_intent(
        &self,
        intent: &RegistrationIntent,
    ) -> anyhow::Result<()> {
        intent.validate()?;
        ensure!(
            intent.server_url == canonical_origin(&self.base)?,
            "registration intent belongs to a different server origin"
        );
        Ok(())
    }

    async fn registration_message<T: DeserializeOwned>(
        &self,
        request: RequestBuilder,
    ) -> anyhow::Result<T> {
        let response = send(&self.registration_http, request)
            .await
            .map_err(sanitize_registration_error)?;
        ensure!(
            canonical_origin(response.url())? == canonical_origin(&self.base)?,
            "registration response came from a different server origin"
        );
        let envelope: RegistrationEnvelope<T> = response
            .json()
            .await
            .map_err(|_| anyhow::anyhow!("Gradient returned an invalid registration response"))?;
        ensure!(!envelope.error, "Gradient reported a registration error");
        Ok(envelope.message)
    }

    pub async fn prepare_registration(
        &self,
        team: &str,
        request_id: Uuid,
        display_name: &str,
        capabilities: WorkerCapabilities,
    ) -> anyhow::Result<RegistrationIntent> {
        let origin = canonical_origin(&self.base)?;
        let scope = self
            .registration_message(self.registration_request(Method::GET, team, "scope")?)
            .await?;
        RegistrationIntent::new(
            request_id,
            origin,
            team,
            scope,
            WorkerRegistrationRequest::new(display_name, capabilities),
        )
    }

    pub async fn get_registration(&self, intent: &RegistrationIntent) -> anyhow::Result<Receipt> {
        let receipt: Receipt = self
            .registration_message(self.intent_request(Method::GET, intent)?)
            .await?;
        receipt.validate(intent)?;
        Ok(receipt)
    }

    pub async fn put_registration(
        &self,
        intent: &RegistrationIntent,
    ) -> anyhow::Result<RegistrationResult> {
        let result: RegistrationResult = self
            .registration_message(
                self.intent_request(Method::PUT, intent)?
                    .json(&intent.request),
            )
            .await?;
        result.validate(intent)?;
        Ok(result)
    }

    pub async fn delete_registration(
        &self,
        intent: &RegistrationIntent,
    ) -> anyhow::Result<Receipt> {
        let receipt: Receipt = self
            .registration_message(self.intent_request(Method::DELETE, intent)?)
            .await?;
        receipt.validate(intent)?;
        ensure!(
            receipt.status == RegistrationStatus::Deleted,
            "retirement did not return a deleted registration receipt"
        );
        Ok(receipt)
    }
}
