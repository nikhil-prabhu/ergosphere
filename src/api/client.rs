//! Stateful HTTP client layer managing persistent sessions with target Pi-hole nodes.

use std::marker;
use std::time::{Duration, Instant};

use bytes::Bytes;
use reqwest::{Client, StatusCode, multipart};
use tracing::{debug, trace};
use url::Url;

use crate::api::ApiError;
use crate::api::types::{
    ApiAuthPayload,
    ApiErrorPayload,
    ApiResponse,
    ApiResult,
    ApiSessionPayload,
    FtlInfoPayload,
    SessionDetails,
    TeleporterImportOptions,
};
use crate::consts::{ERGOSPHERE_GRAVITY_TIMEOUT_SECONDS, ERGOSPHERE_VERSION};

/// How often to probe a restarting replica.
const RESTART_POLL_INTERVAL: Duration = Duration::from_millis(250);
/// Timeout for a single probe of a restarting replica.
const RESTART_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

/// The primary Pi-hole node.
pub struct Primary;
/// The replica Pi-hole node.
pub struct Replica;

/// An active state client tracking a Pi-hole v6 REST API session.
pub struct ApiClient<Role> {
    base_url: Url,
    label: Option<String>,
    http_client: Client,
    session: Option<SessionDetails>,
    token_expires_at: Option<Instant>,
    _marker: marker::PhantomData<Role>,
}

impl<Role> ApiClient<Role> {
    /// Creates a new API client for a node against the Pi-hole v6 REST API endpoint
    /// with an uninitialized session.
    ///
    /// # Arguments
    ///
    /// * `raw_url` - The raw URL for the node. Eg: `"http://192.168.0.2"`.
    /// * `label` - An optional custom identifier for the node.
    /// * `timeout` - The timeout for the underlying HTTP client.
    /// * `skip_tls_verification` - Whether to disable TLS certificate verification.
    ///
    /// # Examples
    ///
    /// ## API client for a primary node
    ///
    /// ```rust
    /// use std::time::Duration;
    ///
    /// use crate::api::client::{ApiClient, Primary};
    ///
    /// let _client = ApiClient::<Primary>>::new(
    ///     "http://192.168.0.2",
    ///     Some("pihole-primary".to_string()),
    ///     Duration::from_secs(10),
    ///     false,
    /// );
    /// ```
    ///
    /// ## API client for a replica node
    ///
    /// ```rust
    /// use std::time::Duration;
    ///
    /// use crate::api::client::{ApiClient, Replica};
    ///
    /// let _client = ApiClient::<Replica>::new(
    ///     "http://192.168.0.3",
    ///     Some("pihole-replica".to_string()),
    ///     Duration::from_secs(10),
    ///     false,
    /// );
    /// ```
    pub fn new(
        raw_url: &str,
        label: Option<String>,
        timeout: Duration,
        skip_tls_verification: bool,
    ) -> Result<Self, ApiError> {
        let mut base_url = Url::parse(raw_url)?;

        if !base_url.path().ends_with('/') {
            base_url.set_path(&format!("{}/", base_url.path()));
        }
        let base_url = base_url.join("api/")?;

        let http_client = Client::builder()
            .cookie_store(true)
            .timeout(timeout)
            .tls_danger_accept_invalid_certs(skip_tls_verification)
            .user_agent(format!("ergosphere/{}", ERGOSPHERE_VERSION))
            .build()
            .unwrap_or_default();

        Ok(Self {
            base_url,
            label,
            http_client,
            session: None,
            token_expires_at: None,
            _marker: marker::PhantomData,
        })
    }

    /// Retrieves the CSRF token from the current session if authenticated.
    /// If authentication hasn't been performed yet, or if the authenticated session is missing the
    /// CSRF token, returns an error instead.
    fn get_csrf_token(&self) -> Result<String, ApiError> {
        let Some(session) = self.session.clone() else {
            return Err(ApiError::Unauthorized(
                "Client session is not authenticated. Please authenticate before making API calls."
                    .to_string(),
            ));
        };
        let Some(csrf) = session.csrf else {
            return Err(ApiError::Unauthorized(
                "Authenticated session is missing a valid CSRF token. Please re-authenticate to \
                 obtain a valid session."
                    .to_string(),
            ));
        };

        Ok(csrf)
    }

    /// Convenience function to map a deserialized error response into an `ApiError`.
    ///
    /// # Arguments
    ///
    /// * `status` - The response status code.
    /// * `resp` - The deserialized error response.
    fn map_error_response(status: StatusCode, resp: ApiResponse<ApiErrorPayload>) -> ApiError {
        match &*resp {
            ApiResult::Failure(payload) if payload.error.key == "unauthorized" => {
                ApiError::Unauthorized(payload.error.message.clone())
            }
            ApiResult::Failure(payload) => ApiError::Error(payload.error.message.clone().into()),
            _ => ApiError::UnexpectedStatusCode(status),
        }
    }

    /// Executes a session invalidation call against `/auth`.
    async fn invalidate_session_request(
        http_client: Client,
        auth_endpoint: Url,
        csrf: String,
    ) -> Result<StatusCode, reqwest::Error> {
        let response = http_client
            .delete(auth_endpoint)
            .header("X-CSRF-TOKEN", csrf)
            .send()
            .await?;

        Ok(response.status())
    }

    /// Returns the assigned label, or safely falls back to extracting the hostname/IP
    /// from the URL string for clean diagnostics.
    pub fn identifier(&self) -> String {
        if let Some(ref assigned_label) = self.label {
            return assigned_label.clone();
        }

        self.base_url
            .host_str()
            .unwrap_or_else(|| self.base_url.as_str())
            .to_string()
    }

    /// Authenticates against the Pi-hole v6 REST API endpoint and initializes a session in the API client.
    ///
    /// # Arguments
    ///
    /// * `password` - The web UI or application password in plaintext.
    pub async fn authenticate(&mut self, password: &str) -> Result<(), ApiError> {
        let auth_endpoint = self.base_url.join("auth/")?;
        let auth_payload = ApiAuthPayload {
            password: password.to_string(),
        };

        debug!(endpoint = %auth_endpoint, payload = ?auth_payload, "Authenticating against Pi-hole API");

        let response = self
            .http_client
            .post(auth_endpoint)
            .json(&auth_payload)
            .send()
            .await?;
        let status = response.status();
        let body = response.bytes().await?;

        // Error pages from proxies or a restarting FTL may not be JSON at all. Report the status code
        // instead of an opaque decode error in that case.
        let response = match serde_json::from_slice::<ApiResponse<ApiSessionPayload>>(&body) {
            Ok(response) => response,
            Err(_) if !status.is_success() => return Err(ApiError::UnexpectedStatusCode(status)),
            Err(e) => return Err(ApiError::SerdeJSONError(e)),
        };

        debug!(response = ?response, status = ?status, "Received response");

        let session = Self::session_from_auth_response(status, response)?;

        debug!(
            valid = %session.valid,
            totp = %session.totp,
            validity = %session.validity,
            "Authentication session fetched successfully",
        );

        let safety_buffer = 5; // Expire the token early, to account for network latency and processing time before the next call.
        let validity = u64::try_from(session.validity).unwrap_or(0);
        let lifetime = Duration::from_secs(validity.saturating_sub(safety_buffer));

        self.session = Some(session);
        self.token_expires_at = Some(Instant::now() + lifetime);
        Ok(())
    }

    /// Interprets a decoded `/auth` response, returning the session only if it is actually valid.
    ///
    /// Pi-hole answers a rejected login (e.g. a wrong password) with a *session* payload marked
    /// `"valid": false` rather than an error payload, so a successful decode alone does not mean
    /// that authentication succeeded.
    fn session_from_auth_response(
        status: StatusCode,
        response: ApiResponse<ApiSessionPayload>,
    ) -> Result<SessionDetails, ApiError> {
        let message = match response.payload {
            ApiResult::Success(payload) if payload.session.valid && status.is_success() => {
                return Ok(payload.session);
            }
            ApiResult::Success(payload) => payload
                .session
                .message
                .unwrap_or_else(|| "session is not valid".to_string()),
            ApiResult::Failure(payload) => payload.error.message,
        };

        Err(match status {
            StatusCode::BAD_REQUEST => ApiError::BadRequest(message),
            StatusCode::TOO_MANY_REQUESTS => ApiError::TooManyRequests(message),
            // A rejected login always means unauthorized, whatever status code it came with.
            _ => ApiError::Unauthorized(message),
        })
    }

    /// Checks if the authenticated session has expired.
    pub fn is_session_expired(&self) -> bool {
        match self.token_expires_at {
            Some(deadline) => Instant::now() >= deadline,
            None => true, // If we never authenticated, it's structurally expired
        }
    }

    /// Marks the session as expired if `err` shows the node rejected it, so that the next call
    /// re-authenticates instead of reusing a session the server no longer accepts (e.g. after an
    /// FTL restart or a password change).
    pub fn expire_session_if_rejected(&mut self, err: &ApiError) {
        if err.is_unauthorized() {
            debug!(target = %self.identifier(), "Session rejected by node. Re-authenticating on next call");
            self.token_expires_at = None;
        }
    }

    /// Invalidates the currently active Pi-hole API session, if one exists.
    pub async fn invalidate_session(&mut self) -> Result<(), ApiError> {
        if self.session.is_none() {
            return Ok(());
        }

        let auth_endpoint = self.base_url.join("auth/")?;
        let csrf_token = self.get_csrf_token()?;

        debug!(endpoint = %auth_endpoint, "Invalidating API session");

        let status =
            Self::invalidate_session_request(self.http_client.clone(), auth_endpoint, csrf_token)
                .await?;

        if status.is_success() || status == StatusCode::UNAUTHORIZED {
            self.session = None;
            self.token_expires_at = None;
            return Ok(());
        }

        Err(ApiError::UnexpectedStatusCode(status))
    }
}

impl<Role> Drop for ApiClient<Role> {
    fn drop(&mut self) {
        let Ok(auth_endpoint) = self.base_url.join("auth/") else {
            return;
        };

        let http_client = self.http_client.clone();
        let Ok(csrf_token) = self.get_csrf_token() else {
            return;
        };

        // Best-effort cleanup: we cannot await in Drop, so use runtime task or a short-lived fallback runtime.
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = ApiClient::<Role>::invalidate_session_request(
                    http_client,
                    auth_endpoint,
                    csrf_token,
                )
                .await;
            });
        } else {
            std::thread::spawn(move || {
                if let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    runtime.block_on(async move {
                        let _ = ApiClient::<Role>::invalidate_session_request(
                            http_client,
                            auth_endpoint,
                            csrf_token,
                        )
                        .await;
                    });
                }
            });
        }
    }
}

impl ApiClient<Primary> {
    /// Downloads the unified binary configuration Teleporter archive from the primary node.
    pub async fn download_teleporter_archive(&self) -> Result<Bytes, ApiError> {
        let teleporter_endpoint = self.base_url.join("teleporter/")?;
        let csrf_token = self.get_csrf_token()?;

        debug!(endpoint = %teleporter_endpoint, "Downloading teleporter archive");

        let response = self
            .http_client
            .get(teleporter_endpoint)
            .header("X-CSRF-TOKEN", csrf_token)
            .send()
            .await?;
        let status = response.status();

        debug!(status = %status, content_length = ?response.content_length(), "Received response");

        if status.is_success() {
            debug!("Successfully downloaded teleporter archive");
            let bytes = response.bytes().await?;
            return Ok(bytes);
        }

        if let Ok(resp) = response.json::<ApiResponse<ApiErrorPayload>>().await {
            return Err(Self::map_error_response(status, resp));
        }

        Err(ApiError::UnexpectedStatusCode(status))
    }
}

impl ApiClient<Replica> {
    /// Uploads and applies a raw Teleporter archive bundle directly to a replica node.
    ///
    /// # Arguments
    ///
    /// * `archive` - The Teleporter archive bytes.
    /// * `options` - Teleporter import options.
    pub async fn upload_teleporter_archive(
        &self,
        archive: Bytes,
        options: &TeleporterImportOptions,
    ) -> Result<(), ApiError> {
        let teleporter_endpoint = self.base_url.join("teleporter/")?;
        let csrf_token = self.get_csrf_token()?;
        let opts_json = serde_json::to_string(options)?;
        let form = multipart::Form::new()
            .part(
                "file",
                multipart::Part::bytes(archive.to_vec()).file_name("teleporter.zip"),
            )
            .text("import", opts_json);

        debug!(endpoint = %teleporter_endpoint, "Uploading teleporter archive");

        let response = self
            .http_client
            .post(teleporter_endpoint)
            .header("X-CSRF-TOKEN", csrf_token)
            .multipart(form)
            .send()
            .await?;
        let status = response.status();

        debug!(status = %status, content_length = ?response.content_length(), "Received response");

        if status.is_success() {
            return Ok(());
        }

        if let Ok(resp) = response.json::<ApiResponse<ApiErrorPayload>>().await {
            return Err(Self::map_error_response(status, resp));
        }

        Err(ApiError::UnexpectedStatusCode(status))
    }

    /// Waits until the replica's FTL has restarted after a Teleporter import.
    ///
    /// Pi-hole restarts FTL after every Teleporter import (even without `config`), shortly after
    /// the import request returns. The API is briefly unreachable, and a request sent in that
    /// window can fail or be cut off by the restart. FTL's uptime resets on the restart, so it has
    /// restarted once its uptime is shorter than the time since `upload_started`.
    ///
    /// Returns how long after `upload_started` FTL was back, or `None` if `timeout` passed first.
    /// While FTL is down the probes fail to connect. That is expected, so only the moment the API
    /// becomes unreachable is logged at DEBUG. The individual probes are logged at TRACE.
    ///
    /// # Arguments
    ///
    /// * `upload_started` - When the import request was sent.
    /// * `timeout` - How long after `upload_started` to keep waiting.
    pub async fn wait_for_restart(
        &self,
        upload_started: Instant,
        timeout: Duration,
    ) -> Result<Option<Duration>, ApiError> {
        let info_endpoint = self.base_url.join("info/")?.join("ftl")?;
        let deadline = upload_started + timeout;
        let mut unreachable = false;

        loop {
            match self.ftl_uptime(info_endpoint.clone()).await {
                Ok(uptime) if uptime < upload_started.elapsed() => {
                    return Ok(Some(upload_started.elapsed()));
                }
                Ok(uptime) => {
                    trace!(target = %self.identifier(), uptime = ?uptime, "FTL has not restarted yet");
                }
                Err(e) if e.is_unauthorized() => return Err(e),
                Err(e) if !unreachable => {
                    unreachable = true;
                    debug!(
                        target = %self.identifier(),
                        cause = %root_cause(&e),
                        "Replica API unreachable while FTL restarts",
                    );
                }
                Err(e) => {
                    trace!(target = %self.identifier(), error = %e, "Replica API still unreachable")
                }
            }

            if Instant::now() >= deadline {
                return Ok(None);
            }
            tokio::time::sleep(RESTART_POLL_INTERVAL).await;
        }
    }

    /// Fetches how long FTL has been running.
    async fn ftl_uptime(&self, info_endpoint: Url) -> Result<Duration, ApiError> {
        let csrf_token = self.get_csrf_token()?;
        let response = self
            .http_client
            .get(info_endpoint)
            .header("X-CSRF-TOKEN", csrf_token)
            .timeout(RESTART_PROBE_TIMEOUT)
            .send()
            .await?;
        let status = response.status();

        if !status.is_success() {
            if let Ok(resp) = response.json::<ApiResponse<ApiErrorPayload>>().await {
                return Err(Self::map_error_response(status, resp));
            }
            return Err(ApiError::UnexpectedStatusCode(status));
        }

        let response = response.json::<ApiResponse<FtlInfoPayload>>().await?;
        match &*response {
            ApiResult::Success(payload)
                if payload.ftl.uptime.is_finite() && payload.ftl.uptime >= 0.0 =>
            {
                Ok(Duration::from_secs_f64(payload.ftl.uptime / 1000.0))
            }
            ApiResult::Success(payload) => Err(ApiError::Error(
                format!("Invalid FTL uptime: {}", payload.ftl.uptime).into(),
            )),
            ApiResult::Failure(payload) if payload.error.key == "unauthorized" => {
                Err(ApiError::Unauthorized(payload.error.message.clone()))
            }
            ApiResult::Failure(payload) => {
                Err(ApiError::Error(payload.error.message.clone().into()))
            }
        }
    }

    /// Runs gravity on the replica, rebuilding its gravity database from the synchronized
    /// adlists, and waits for it to finish.
    ///
    /// Pi-hole streams the gravity output and answers HTTP 200 even when lists fail to download,
    /// so the output is the only report. The run counts as complete once gravity prints its final
    /// `Done.` line. Returns the lines reporting failures (e.g. unreachable lists), which do not
    /// stop gravity from completing.
    pub async fn run_gravity(&self) -> Result<Vec<String>, ApiError> {
        let gravity_endpoint = self.base_url.join("action/")?.join("gravity/")?;
        let csrf_token = self.get_csrf_token()?;

        debug!(endpoint = %gravity_endpoint, "Running gravity action");

        let mut response = self
            .http_client
            .post(gravity_endpoint)
            .query(&[("color", "false")])
            // Pi-hole writes a stray JSON status line after the end of the chunked gravity response
            // and keeps the connection open, which makes hyper drop the pooled connection with
            // `UnexpectedMessage`. Don't reuse this connection.
            .header(reqwest::header::CONNECTION, "close")
            .header("X-CSRF-TOKEN", &csrf_token)
            .timeout(Duration::from_secs(ERGOSPHERE_GRAVITY_TIMEOUT_SECONDS))
            .send()
            .await?;

        let status = response.status();
        if !status.is_success() {
            if let Ok(resp) = response.json::<ApiResponse<ApiErrorPayload>>().await {
                return Err(Self::map_error_response(status, resp));
            }
            return Err(ApiError::UnexpectedStatusCode(status));
        }

        // Log each line as it arrives, so long runs show their progress live. Chunks don't align
        // with lines, so only complete lines are processed until the stream ends.
        let identifier = self.identifier();
        let mut output = GravityOutput::default();
        let mut pending = Vec::new();
        let mut log_line = |raw: &[u8]| {
            if let Some(line) = output.push_line(&String::from_utf8_lossy(raw)) {
                debug!(target: GRAVITY_LOG_TARGET, target = %identifier, "{line}");
            }
        };

        while let Some(chunk) = response.chunk().await? {
            pending.extend_from_slice(&chunk);
            while let Some(newline) = pending.iter().position(|&byte| byte == b'\n') {
                let line: Vec<u8> = pending.drain(..=newline).collect();
                log_line(&line);
            }
        }
        log_line(&pending);

        output.finish()
    }
}

/// The innermost cause of an error, e.g. "Connection refused (os error 111)" rather than
/// reqwest's generic "error sending request for url (…)".
fn root_cause(err: &(dyn std::error::Error + 'static)) -> String {
    std::iter::successors(Some(err), |err| err.source())
        .last()
        .map_or_else(|| err.to_string(), ToString::to_string)
}

/// Log target for live gravity output, so it can be enabled on its own, e.g.
/// `RUST_LOG=info,ergosphere::gravity=debug`.
const GRAVITY_LOG_TARGET: &str = "ergosphere::gravity";

/// Accumulates the output of a gravity run, line by line.
#[derive(Debug, Default)]
struct GravityOutput {
    completed: bool,
    failures: Vec<String>,
    last_line: Option<String>,
}

impl GravityOutput {
    /// Records one raw line of output. Returns its cleaned text, or `None` for a blank line.
    fn push_line(&mut self, raw: &str) -> Option<&str> {
        let line = clean_gravity_line(raw);
        if line.is_empty() {
            return None;
        }

        if line.ends_with("Done.") {
            self.completed = true;
        }
        if line.starts_with("[✗]") {
            self.failures.push(line.to_string());
        }
        self.last_line = Some(line.to_string());
        self.last_line.as_deref()
    }

    /// Ends the run: an error unless gravity reported completion, otherwise the lines reporting
    /// failures.
    fn finish(self) -> Result<Vec<String>, ApiError> {
        if !self.completed {
            let last = self.last_line.as_deref().unwrap_or("<no output>");
            return Err(ApiError::Error(
                format!("Gravity did not report completion. Last output: {last}").into(),
            ));
        }

        Ok(self.failures)
    }
}

/// Reduces a line of gravity output to its final message. Gravity overwrites a progress message
/// with its result on the same line, separated by the "erase line" escape sequence `ESC [K`,
/// even without colours.
fn clean_gravity_line(line: &str) -> &str {
    line.rsplit("\u{1b}[K").next().unwrap_or(line).trim()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode(body: &str) -> ApiResponse<ApiSessionPayload> {
        serde_json::from_str(body).expect("auth response should decode")
    }

    /// Feeds a complete gravity output through `GravityOutput`, one line at a time.
    fn parse_gravity_output(output: &str) -> Result<Vec<String>, ApiError> {
        let mut parsed = GravityOutput::default();
        for line in output.lines() {
            parsed.push_line(line);
        }
        parsed.finish()
    }

    #[test]
    fn gravity_output_with_done_is_complete_and_reports_failures() {
        // Abridged real output (color=false) from Pi-hole v6.6.2 with one unreachable list.
        let output = "  [i] Neutrino emissions detected...\u{1b}[K  [✓] Pulling blocklist source list into range\n\
            \n\
            \x20 [i] Target: http://10.255.255.1/slow.txt\n\
            \x20 [i] Status: Pending...\u{1b}[K  [✗] Status: Retrieval failed (exit_code=28 Msg: Connection timed out after 10005 milliseconds)\n\
            \x20 [✗] List download failed: no cached list available\n\
            \x20 [i] Swapping databases...\u{1b}[K  [✓] Swapping databases\n\
            \n\
            \x20 [✓] Done.\n";

        let failures = parse_gravity_output(output).unwrap();
        assert_eq!(
            failures,
            [
                "[✗] Status: Retrieval failed (exit_code=28 Msg: Connection timed out after 10005 \
                 milliseconds)",
                "[✗] List download failed: no cached list available",
            ]
        );
    }

    #[test]
    fn gravity_output_without_done_is_an_error() {
        let output = "  [i] Optimizing database...\u{1b}[K  [✓] Optimizing database\n";
        let err = parse_gravity_output(output).unwrap_err();
        assert!(err.to_string().contains("Optimizing database"), "got {err}");

        assert!(parse_gravity_output("").is_err());
    }

    #[test]
    fn root_cause_reports_the_innermost_error() {
        let io = std::io::Error::new(std::io::ErrorKind::ConnectionRefused, "Connection refused");
        let wrapped = ApiError::Error(Box::new(io));
        // `ApiError::Error` displays as "Unknown error: …" and has the io error as its source.
        assert_eq!(root_cause(&wrapped), "Connection refused");

        let plain = ApiError::BadRequest("no source".to_string());
        assert_eq!(root_cause(&plain), plain.to_string());
    }

    #[test]
    fn wrong_password_is_unauthorized() {
        // Verbatim Pi-hole v6 response to a wrong password.
        let body = r#"{"session":{"valid":false,"totp":false,"sid":null,"validity":-1,"message":"password incorrect"},"took":0.035}"#;
        let err = ApiClient::<Primary>::session_from_auth_response(
            StatusCode::UNAUTHORIZED,
            decode(body),
        )
        .unwrap_err();

        assert!(
            matches!(&err, ApiError::Unauthorized(msg) if msg == "password incorrect"),
            "got {err:?}"
        );
    }

    #[test]
    fn correct_password_returns_session() {
        let body = r#"{"session":{"valid":true,"totp":false,"sid":"sid","csrf":"csrf","validity":1800,"message":"password correct"},"took":0.036}"#;
        let session =
            ApiClient::<Primary>::session_from_auth_response(StatusCode::OK, decode(body)).unwrap();

        assert!(session.valid);
        assert_eq!(session.validity, 1800);
        assert_eq!(session.csrf.as_deref(), Some("csrf"));
    }

    #[test]
    fn invalid_session_without_message_is_unauthorized() {
        let body = r#"{"session":{"valid":false,"totp":true,"sid":null,"validity":-1,"message":null},"took":0.01}"#;
        let err = ApiClient::<Primary>::session_from_auth_response(
            StatusCode::UNAUTHORIZED,
            decode(body),
        )
        .unwrap_err();

        assert!(matches!(err, ApiError::Unauthorized(_)), "got {err:?}");
    }

    #[test]
    fn error_payload_maps_by_status() {
        let body = r#"{"error":{"key":"bad_request","message":"No valid JSON payload found","hint":null},"took":0.003}"#;
        let err =
            ApiClient::<Primary>::session_from_auth_response(StatusCode::BAD_REQUEST, decode(body))
                .unwrap_err();
        assert!(
            matches!(&err, ApiError::BadRequest(msg) if msg == "No valid JSON payload found"),
            "got {err:?}"
        );

        let body = r#"{"error":{"key":"api_seats_exceeded","message":"API seats exceeded","hint":null},"took":0.003}"#;
        let err = ApiClient::<Primary>::session_from_auth_response(
            StatusCode::TOO_MANY_REQUESTS,
            decode(body),
        )
        .unwrap_err();
        assert!(matches!(err, ApiError::TooManyRequests(_)), "got {err:?}");
    }
}
