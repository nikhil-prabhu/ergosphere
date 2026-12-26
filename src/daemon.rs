//! Core orchestration engine managing event processing, debouncing, and API synchronization.

use std::fmt::Display;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::{Context, bail};
use bytes::Bytes;
use tokio::sync::mpsc;
use tokio::time::Instant;
use tracing::{debug, error, info, warn};

use crate::api::client::{ApiClient, Primary, Replica};
use crate::api::types::TeleporterImportOptions;
use crate::config::AppConfig;
use crate::consts::{
    ERGOSPHERE_DAEMON_RETRY_INITIAL_SECONDS,
    ERGOSPHERE_DAEMON_RETRY_MAX_SECONDS,
    ERGOSPHERE_REPLICA_RESTART_TIMEOUT_SECONDS,
    PIHOLE_CONFIG_FILE,
    PIHOLE_GRAVITY_DB,
};
use crate::watcher::WatcherEvent;

/// Orchestrates the event consumer runtime, linking filesystem triggers to network executions.
pub struct Daemon {
    config: AppConfig,
    event_receiver: mpsc::Receiver<WatcherEvent>,
    primary_client: ApiClient<Primary>,
    replicas: Vec<ReplicaNode>,
}

/// The primary's state files (`pihole.toml`, `gravity.db`) exist but can't be read.
#[derive(Debug, thiserror::Error)]
#[error("Cannot read {path}: {source}{hint}", path = .path.display(), hint = self.hint())]
pub struct StateFileError {
    path: PathBuf,
    #[source]
    source: std::io::Error,
}

impl StateFileError {
    fn hint(&self) -> &'static str {
        if self.source.kind() == std::io::ErrorKind::PermissionDenied {
            ". ergosphere needs read access to Pi-hole's gravity.db and pihole.toml, which belong \
             to the pihole user and group with mode 0640. Give ergosphere the Pi-hole group as a \
             supplementary group: `group_add` with the files' group ID in Docker Compose (1000 in \
             the official Pi-hole image), `SupplementaryGroups=pihole` in systemd"
        } else {
            ""
        }
    }
}

/// A replica node and what the daemon knows about it.
struct ReplicaNode {
    client: ApiClient<Replica>,
    /// The replica's password from the ergosphere config.
    password: String,
    /// The state hash this replica was last successfully synced to. `None` means its state is
    /// unknown, so it must be synced.
    synced_hash: Option<String>,
    /// Whether the replica last accepted the primary's password instead of its own. See
    /// [`ReplicaNode::authenticate`].
    uses_primary_password: bool,
}

impl ReplicaNode {
    /// Authenticates the replica.
    ///
    /// `primary_password` is given only when config sync is enabled. A Teleporter import with
    /// `config` enabled replaces the replica's `pihole.toml` with the primary's, including its
    /// password hashes, so after the first sync the replica expects the primary's password (unless
    /// the replica pins its own, e.g. via `FTLCONF_webserver_api_password`). A rejected login is
    /// therefore retried with the primary's password, and whichever password worked is tried first
    /// next time.
    async fn authenticate(&mut self, primary_password: Option<&str>) -> anyhow::Result<()> {
        let candidates =
            password_candidates(&self.password, primary_password, self.uses_primary_password);
        let mut rejection = None;

        for (password, is_primary) in candidates {
            debug!(
                target = %self.client.identifier(),
                primary_password = is_primary,
                "Authenticating replica node client"
            );
            match self.client.authenticate(password).await {
                Ok(()) => {
                    if is_primary && !self.uses_primary_password {
                        warn!(
                            target = %self.client.identifier(),
                            "Replica rejected its configured password but accepted the primary's. \
                             Syncing config (sync.config) copies the primary's password to the \
                             replica. Set this replica's password to the primary's in the \
                             ergosphere config to skip the failed login attempt",
                        );
                    } else if !is_primary && self.uses_primary_password {
                        info!(
                            target = %self.client.identifier(),
                            "Replica accepted its configured password again"
                        );
                    }
                    self.uses_primary_password = is_primary;
                    return Ok(());
                }
                Err(e) if e.is_unauthorized() => rejection = Some(e),
                Err(e) => {
                    return Err(
                        anyhow::Error::new(e).context("Failed to authenticate replica node client")
                    );
                }
            }
        }

        let context = if primary_password.is_some_and(|primary| primary != self.password) {
            "Replica rejected both its configured password and the primary's password"
        } else {
            "Failed to authenticate replica node client"
        };
        let rejection = rejection.expect("there is always at least one password candidate");
        Err(anyhow::Error::new(rejection).context(context))
    }
}

/// The primary's password, offered to replicas as a login fallback only when config sync is
/// enabled (see [`ReplicaNode::authenticate`]). Without config sync the replica never received
/// the primary's password hash, so sending it the primary's password would only leak it.
fn replica_password_fallback(config: &AppConfig) -> Option<&str> {
    config
        .sync
        .config
        .then_some(config.primary.password.as_str())
}

/// The passwords to try when logging in to a replica, in order, each flagged with whether it is
/// the primary's password. The primary's password is a candidate only when given and different
/// from the replica's own, and comes first when `prefer_primary` is set.
fn password_candidates<'a>(
    own: &'a str,
    primary: Option<&'a str>,
    prefer_primary: bool,
) -> Vec<(&'a str, bool)> {
    let mut candidates = vec![(own, false)];

    if let Some(primary) = primary.filter(|primary| *primary != own) {
        if prefer_primary {
            candidates.insert(0, (primary, true));
        } else {
            candidates.push((primary, true));
        }
    }

    candidates
}

/// Backoff state for re-running sync cycles that left replicas out of date.
#[derive(Debug, Default)]
struct RetryState {
    /// Consecutive failed cycles. 0 means no retry is pending.
    attempt: u32,
    next_at: Option<Instant>,
}

impl RetryState {
    /// Updates the backoff from the outcome of a sync cycle.
    fn record(&mut self, result: anyhow::Result<()>) {
        match result {
            Ok(()) => {
                if self.attempt > 0 {
                    info!(
                        attempts = self.attempt,
                        "Retry succeeded. All replicas are synchronized"
                    );
                }
                *self = Self::default();
            }
            Err(e) => {
                self.attempt = self.attempt.saturating_add(1);
                let delay = retry_delay(self.attempt);
                self.next_at = Some(Instant::now() + delay);
                error!(
                    error = %format!("{e:#}"),
                    attempt = self.attempt,
                    retry_in_seconds = delay.as_secs(),
                    "Sync incomplete. Scheduling retry",
                );
            }
        }
    }
}

/// The delay before the `attempt`-th consecutive retry (1-based). It doubles from
/// `ERGOSPHERE_DAEMON_RETRY_INITIAL_SECONDS`, up to `ERGOSPHERE_DAEMON_RETRY_MAX_SECONDS`.
fn retry_delay(attempt: u32) -> Duration {
    let factor = 2u64.saturating_pow(attempt.saturating_sub(1));
    let seconds = ERGOSPHERE_DAEMON_RETRY_INITIAL_SECONDS
        .saturating_mul(factor)
        .min(ERGOSPHERE_DAEMON_RETRY_MAX_SECONDS);
    Duration::from_secs(seconds)
}

#[derive(Debug)]
enum SyncMode {
    Full,
    Selective,
}

impl Display for SyncMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SyncMode::Full => write!(f, "full"),
            SyncMode::Selective => write!(f, "selective"),
        }
    }
}

impl Daemon {
    /// Instantiates a unified daemon execution frame with persistent type-safe clients.
    pub fn new(
        config: AppConfig,
        event_receiver: mpsc::Receiver<WatcherEvent>,
    ) -> anyhow::Result<Self> {
        let client_timeout = Duration::from_secs(config.daemon.client_timeout_seconds);
        let primary_client = ApiClient::<Primary>::new(
            &config.primary.url,
            config.primary.label.clone(),
            client_timeout,
            config.daemon.client_skip_tls_verification,
        )
        .with_context(|| {
            format!(
                "Failed to initialize primary node client using URL: '{}'",
                config.primary.url
            )
        })?;

        let mut replicas = Vec::new();
        for replica_conf in &config.replicas {
            let replica_client = ApiClient::<Replica>::new(
                &replica_conf.url,
                replica_conf.label.clone(),
                client_timeout,
                config.daemon.client_skip_tls_verification,
            )
            .with_context(|| {
                format!(
                    "Failed to initialize replica node client using URL: '{}'",
                    replica_conf.url
                )
            })?;
            replicas.push(ReplicaNode {
                client: replica_client,
                password: replica_conf.password.clone(),
                synced_hash: None,
                uses_primary_password: false,
            });
        }

        Ok(Self {
            config,
            event_receiver,
            primary_client,
            replicas,
        })
    }

    /// Hashes the primary's state files (`pihole.toml` and `gravity.db`) to detect real changes.
    ///
    /// A missing file is left out of the hash. Any other read error is returned: hashing what we
    /// can't read would give the same hash forever, and every change would be skipped as
    /// "unchanged".
    async fn calculate_global_state_hash(&self) -> Result<String, StateFileError> {
        use sha2::{Digest, Sha256};

        let watch_path = PathBuf::from(&self.config.daemon.watch_directory);
        let mut hasher = Sha256::new();

        for (tag, file) in [
            (&b"config:"[..], PIHOLE_CONFIG_FILE),
            (b"gravity:", PIHOLE_GRAVITY_DB),
        ] {
            let path = watch_path.join(file);
            match tokio::fs::read(&path).await {
                Ok(bytes) => {
                    hasher.update(tag);
                    hasher.update(&bytes);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    debug!(path = %path.display(), "State file not found, leaving it out of the hash");
                }
                Err(source) => return Err(StateFileError { path, source }),
            }
        }

        let finalize_result = hasher.finalize();
        Ok(finalize_result
            .iter()
            .map(|byte| format!("{:02x}", byte))
            .collect::<String>())
    }

    /// Authenticates the primary node client, unless it already holds a live session.
    async fn ensure_primary_session(&mut self) -> anyhow::Result<()> {
        if !self.primary_client.is_session_expired() {
            return Ok(());
        }

        debug!(target = %self.primary_client.identifier(), "Authenticating primary node client");
        self.primary_client
            .authenticate(&self.config.primary.password)
            .await
            .with_context(|| {
                format!(
                    "Failed to authenticate primary node client '{}'",
                    self.primary_client.identifier()
                )
            })
    }

    /// Validates credentials at daemon startup. A primary failure is fatal. A replica failure is
    /// only logged, because that replica re-authenticates on its next sync.
    async fn authenticate_on_startup(&mut self) -> anyhow::Result<()> {
        info!("Authenticating clients...");
        self.ensure_primary_session().await?;

        let primary_password = replica_password_fallback(&self.config);
        for replica in &mut self.replicas {
            if let Err(e) = replica.authenticate(primary_password).await {
                warn!(
                    target = %replica.client.identifier(),
                    error = %format!("{e:#}"),
                    "Failed to authenticate replica node client. Retrying on its next sync",
                );
            }
        }

        info!("Authentication complete");
        Ok(())
    }

    /// Best-effort invalidation of active API sessions across all nodes.
    pub async fn shutdown(&mut self) {
        info!("Invalidating active API sessions before shutdown...");

        if let Err(e) = self.primary_client.invalidate_session().await {
            error!(
                target = %self.primary_client.identifier(),
                error = %e,
                "Failed to invalidate primary session"
            );
        }

        for replica in &mut self.replicas {
            if let Err(e) = replica.client.invalidate_session().await {
                error!(
                    target = %replica.client.identifier(),
                    error = %e,
                    "Failed to invalidate replica session",
                );
            }
        }
    }

    /// Pushes the primary's state to every replica, whatever they were last synced to.
    ///
    /// Returns an error if the primary could not be read or any replica failed.
    pub async fn run_once(&mut self) -> anyhow::Result<()> {
        for replica in &mut self.replicas {
            replica.synced_hash = None;
        }
        // Every replica gets synced anyway, so the hash only records what they were synced to. A
        // one-shot sync can run where the primary's files aren't readable (e.g. another machine).
        let current_hash = match self.calculate_global_state_hash().await {
            Ok(hash) => hash,
            Err(e) => {
                debug!(error = %e, "Can't hash the primary's state files; syncing anyway");
                String::new()
            }
        };
        self.sync_replicas_behind(current_hash).await
    }

    /// Launches the persistent async block consumer loop.
    ///
    /// Returns only when the daemon can no longer do its job: the startup authentication failed,
    /// the filesystem watcher reported an error, or its channel closed. Failed sync cycles are
    /// logged and retried with backoff. API sessions are invalidated on every exit path.
    ///
    /// # Arguments
    ///
    /// * `force_sync` - Whether to forcefully run a synchronization first before starting the consumer loop.
    pub async fn run(&mut self, force_sync: bool) -> anyhow::Result<()> {
        let result = self.run_event_loop(force_sync).await;
        self.shutdown().await;
        result
    }

    /// The body of [`Daemon::run`], without the shutdown handling.
    async fn run_event_loop(&mut self, force_sync: bool) -> anyhow::Result<()> {
        let mut retry = RetryState::default();

        // Change detection depends on reading the state files, so fail now rather than skip every
        // change as "unchanged".
        let initial_hash = self.calculate_global_state_hash().await?;

        if force_sync {
            info!(force_sync = %force_sync, "Starting core event loop");
            retry.record(self.run_once().await);
        } else {
            self.authenticate_on_startup().await?;
            // Without a forced sync, assume the replicas already match the primary's current state.
            for replica in &mut self.replicas {
                replica.synced_hash = Some(initial_hash.clone());
            }
        }

        loop {
            let retry_at = retry.next_at;
            let retry_timer = async move {
                match retry_at {
                    Some(deadline) => tokio::time::sleep_until(deadline).await,
                    None => std::future::pending().await,
                }
            };

            let result = tokio::select! {
                event = self.event_receiver.recv() => match event {
                    Some(WatcherEvent::StateChange(_events)) => {
                        info!("Debounced state change detected. Executing pipeline...");
                        self.sync_stale_replicas().await
                    }
                    Some(WatcherEvent::WatcherError(err)) => {
                        return Err(anyhow::Error::new(err)
                            .context("Filesystem watcher reported a fatal error"));
                    }
                    None => bail!("Filesystem watcher channel closed unexpectedly"),
                },
                _ = retry_timer => {
                    info!(attempt = retry.attempt, "Retrying sync for out-of-date replicas");
                    self.sync_stale_replicas().await
                }
            };

            retry.record(result);
        }
    }

    /// Pushes the primary's current state to every replica not yet synced to it.
    ///
    /// Returns an error if the primary could not be read or any replica failed. Failed replicas
    /// stay out of date, so the next cycle picks them up again.
    async fn sync_stale_replicas(&mut self) -> anyhow::Result<()> {
        let current_hash = self.calculate_global_state_hash().await?;
        self.sync_replicas_behind(current_hash).await
    }

    /// Pushes the primary's current state, identified by `current_hash`, to every replica not yet
    /// synced to it.
    async fn sync_replicas_behind(&mut self, current_hash: String) -> anyhow::Result<()> {
        let stale: Vec<usize> = self
            .replicas
            .iter()
            .enumerate()
            .filter(|(_, replica)| replica.synced_hash.as_deref() != Some(current_hash.as_str()))
            .map(|(index, _)| index)
            .collect();

        if stale.is_empty() {
            info!("State unchanged. Skipping sync");
            return Ok(());
        }

        let sync_mode = if self.config.sync.full_sync {
            SyncMode::Full
        } else {
            SyncMode::Selective
        };
        debug!(new_state_token = %current_hash, "Replicas are behind the current state");
        info!(
            mode = %sync_mode,
            stale = stale.len(),
            replicas = self.replicas.len(),
            "Initializing sync",
        );

        self.ensure_primary_session().await?;

        info!(
            target = %self.primary_client.identifier(),
            "Downloading teleporter archive bundle"
        );
        let archive = match self.primary_client.download_teleporter_archive().await {
            Ok(archive) => archive,
            Err(e) => {
                self.primary_client.expire_session_if_rejected(&e);
                return Err(anyhow::Error::new(e).context(format!(
                    "Failed to download teleporter bundle from primary node '{}'",
                    self.primary_client.identifier()
                )));
            }
        };
        info!(
            target = %self.primary_client.identifier(),
            bytes = %archive.len(),
            "Teleporter archive downloaded successfully",
        );

        let sync_opts = self.config.get_teleporter_import_options();
        let run_gravity = self.config.sync.run_gravity;
        let primary_password = replica_password_fallback(&self.config);
        let mut failed = 0;

        for &index in &stale {
            let replica = &mut self.replicas[index];

            match Self::sync_replica(
                replica,
                primary_password,
                archive.clone(),
                &sync_opts,
                run_gravity,
            )
            .await
            {
                Ok(()) => replica.synced_hash = Some(current_hash.clone()),
                Err(e) => {
                    error!(
                        target = %replica.client.identifier(),
                        error = %format!("{e:#}"),
                        "Replica sync failed",
                    );
                    failed += 1;
                }
            }
        }

        if failed > 0 {
            bail!(
                "{failed} of {} replica(s) failed to synchronize",
                stale.len()
            );
        }

        Ok(())
    }

    /// Brings one replica up to date: authenticates if needed, uploads the teleporter archive and
    /// optionally runs gravity. Any failed step fails the whole replica, so it is retried.
    async fn sync_replica(
        node: &mut ReplicaNode,
        primary_password: Option<&str>,
        archive: Bytes,
        sync_opts: &TeleporterImportOptions,
        run_gravity: bool,
    ) -> anyhow::Result<()> {
        if node.client.is_session_expired() {
            node.authenticate(primary_password).await?;
        }
        let replica = &mut node.client;

        info!(target = %replica.identifier(), "Uploading teleporter archive bundle");
        let upload_started = std::time::Instant::now();
        if let Err(e) = replica.upload_teleporter_archive(archive, sync_opts).await {
            replica.expire_session_if_rejected(&e);
            return Err(anyhow::Error::new(e).context("Failed to upload teleporter archive bundle"));
        }

        // Pi-hole restarts FTL after every import. Don't report the replica as synced, or send it
        // anything else, until it is back.
        debug!(target = %replica.identifier(), "Waiting for FTL to restart after the import");
        let restart_timeout = Duration::from_secs(ERGOSPHERE_REPLICA_RESTART_TIMEOUT_SECONDS);
        match replica
            .wait_for_restart(upload_started, restart_timeout)
            .await
        {
            Ok(Some(back_after)) => debug!(
                target = %replica.identifier(),
                back_after_ms = back_after.as_millis(),
                "FTL restarted after the import",
            ),
            Ok(None) => warn!(
                target = %replica.identifier(),
                timeout_seconds = restart_timeout.as_secs(),
                "FTL did not restart after the import within the timeout. Continuing anyway",
            ),
            Err(e) => {
                replica.expire_session_if_rejected(&e);
                return Err(anyhow::Error::new(e)
                    .context("Failed to wait for FTL to restart after the import"));
            }
        }

        if !run_gravity {
            info!(
                target = %replica.identifier(),
                run_gravity = run_gravity,
                "Skipping gravity action"
            );
            return Ok(());
        }

        info!(target = %replica.identifier(), run_gravity = run_gravity, "Running gravity action");
        match replica.run_gravity().await {
            Ok(failures) => {
                for failure in failures {
                    warn!(target = %replica.identifier(), output = %failure, "Gravity reported a failure");
                }
            }
            Err(e) => {
                replica.expire_session_if_rejected(&e);
                return Err(anyhow::Error::new(e).context("Failed to run gravity action"));
            }
        }

        info!(target = %replica.identifier(), "Replica is fully synchronized and up to date");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::NodeSettings;
    use crate::watcher::WatcherError;

    /// A daemon whose nodes point at a closed local port, so every API call fails fast.
    fn offline_daemon(event_receiver: mpsc::Receiver<WatcherEvent>) -> Daemon {
        let unreachable = NodeSettings {
            label: None,
            url: "http://127.0.0.1:9".to_string(),
            password: String::new(),
        };
        let mut config = AppConfig::default();
        config.daemon.client_timeout_seconds = 1;
        config.primary = unreachable.clone();
        config.replicas = vec![unreachable];

        Daemon::new(config, event_receiver).expect("daemon should build")
    }

    /// A fresh, empty directory for one test.
    fn scratch_dir(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("ergosphere-test-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn watching(dir: &std::path::Path) -> Daemon {
        let (_tx, rx) = mpsc::channel(1);
        let mut daemon = offline_daemon(rx);
        daemon.config.daemon.watch_directory = dir.to_path_buf();
        daemon
    }

    #[tokio::test]
    async fn state_hash_follows_file_contents() {
        let dir = scratch_dir("hash-contents");
        let empty = watching(&dir).calculate_global_state_hash().await.unwrap();

        std::fs::write(dir.join(PIHOLE_GRAVITY_DB), b"one").unwrap();
        std::fs::write(dir.join(PIHOLE_CONFIG_FILE), b"config").unwrap();
        let first = watching(&dir).calculate_global_state_hash().await.unwrap();
        std::fs::write(dir.join(PIHOLE_GRAVITY_DB), b"two").unwrap();
        let second = watching(&dir).calculate_global_state_hash().await.unwrap();

        assert_ne!(empty, first);
        assert_ne!(first, second);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn state_hash_reports_unreadable_files() {
        use std::os::unix::fs::PermissionsExt;

        let dir = scratch_dir("hash-unreadable");
        let gravity = dir.join(PIHOLE_GRAVITY_DB);
        std::fs::write(&gravity, b"gravity").unwrap();
        std::fs::set_permissions(&gravity, std::fs::Permissions::from_mode(0o000)).unwrap();

        if std::fs::read(&gravity).is_ok() {
            // Running as root: permissions aren't enforced, so there's nothing to test.
            std::fs::remove_dir_all(&dir).unwrap();
            return;
        }

        let err = watching(&dir)
            .calculate_global_state_hash()
            .await
            .unwrap_err();
        let message = err.to_string();
        assert!(
            message.contains(&*gravity.to_string_lossy()),
            "got {message}"
        );
        assert!(
            message.contains("group_add") && message.contains("SupplementaryGroups"),
            "got {message}"
        );

        // Daemon mode refuses to start instead of skipping every change as "unchanged".
        let err = watching(&dir).run(true).await.unwrap_err();
        assert!(
            err.downcast_ref::<StateFileError>().is_some(),
            "got {err:?}"
        );
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn run_fails_on_watcher_error() {
        let (tx, rx) = mpsc::channel(1);
        tx.send(WatcherEvent::WatcherError(WatcherError::ChannelSend))
            .await
            .unwrap();

        // `force_sync` makes the initial sync failure non-fatal, so the loop is reached.
        let err = offline_daemon(rx).run(true).await.unwrap_err();
        assert!(err.to_string().contains("watcher"), "got {err:?}");
    }

    #[tokio::test]
    async fn run_fails_when_watcher_channel_closes() {
        let (tx, rx) = mpsc::channel(1);
        drop(tx);

        let err = offline_daemon(rx).run(true).await.unwrap_err();
        assert!(err.to_string().contains("closed"), "got {err:?}");
    }

    #[test]
    fn password_candidates_offer_primary_password_only_as_fallback() {
        // Config sync disabled: only the replica's own password.
        assert_eq!(password_candidates("own", None, false), [("own", false)]);
        assert_eq!(password_candidates("own", None, true), [("own", false)]);

        // Same password on both nodes: no duplicate attempt.
        assert_eq!(
            password_candidates("same", Some("same"), true),
            [("same", false)]
        );

        // Own password first, unless the primary's worked last time.
        assert_eq!(
            password_candidates("own", Some("primary"), false),
            [("own", false), ("primary", true)]
        );
        assert_eq!(
            password_candidates("own", Some("primary"), true),
            [("primary", true), ("own", false)]
        );
    }

    #[test]
    fn retry_delay_doubles_up_to_the_cap() {
        let secs = |attempt| retry_delay(attempt).as_secs();
        assert_eq!(secs(1), ERGOSPHERE_DAEMON_RETRY_INITIAL_SECONDS);
        assert_eq!(secs(2), ERGOSPHERE_DAEMON_RETRY_INITIAL_SECONDS * 2);
        assert_eq!(secs(3), ERGOSPHERE_DAEMON_RETRY_INITIAL_SECONDS * 4);
        assert_eq!(secs(20), ERGOSPHERE_DAEMON_RETRY_MAX_SECONDS);
        assert_eq!(secs(u32::MAX), ERGOSPHERE_DAEMON_RETRY_MAX_SECONDS);
    }

    #[tokio::test]
    async fn retry_state_backs_off_on_failure_and_resets_on_success() {
        let mut retry = RetryState::default();
        assert!(retry.next_at.is_none());

        retry.record(Err(anyhow::anyhow!("replica down")));
        assert_eq!(retry.attempt, 1);
        assert!(retry.next_at.is_some());

        retry.record(Err(anyhow::anyhow!("replica still down")));
        assert_eq!(retry.attempt, 2);

        retry.record(Ok(()));
        assert_eq!(retry.attempt, 0);
        assert!(retry.next_at.is_none());
    }

    #[tokio::test]
    async fn run_once_fails_and_leaves_replicas_stale_when_primary_is_unreachable() {
        let (_tx, rx) = mpsc::channel(1);
        let mut daemon = offline_daemon(rx);

        assert!(daemon.run_once().await.is_err());
        assert!(
            daemon
                .replicas
                .iter()
                .all(|replica| replica.synced_hash.is_none())
        );
    }

    #[tokio::test]
    async fn run_fails_on_startup_auth_failure() {
        let (_tx, rx) = mpsc::channel(1);

        let err = offline_daemon(rx).run(false).await.unwrap_err();
        assert!(err.to_string().contains("authenticate"), "got {err:?}");
    }
}
