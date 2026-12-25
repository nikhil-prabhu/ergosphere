pub const ERGOSPHERE_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const ERGOSPHERE_CONFIG_FILE: &str = "config.toml";
pub const ERGOSPHERE_DAEMON_CLIENT_TIMEOUT_SECONDS: u64 = 20;
pub const ERGOSPHERE_DAEMON_DEBOUNCE_SECONDS: u64 = 3;
pub const ERGOSPHERE_DAEMON_RETRY_INITIAL_SECONDS: u64 = 10;
pub const ERGOSPHERE_DAEMON_RETRY_MAX_SECONDS: u64 = 300;
/// How long to wait for a replica's FTL to restart after a Teleporter import.
pub const ERGOSPHERE_REPLICA_RESTART_TIMEOUT_SECONDS: u64 = 30;
/// How long a gravity run on a replica may take, including all list downloads.
pub const ERGOSPHERE_GRAVITY_TIMEOUT_SECONDS: u64 = 900;
pub const PIHOLE_CONFIG_DIR: &str = "/etc/pihole";
pub const PIHOLE_CONFIG_FILE: &str = "pihole.toml";
pub const PIHOLE_GRAVITY_DB: &str = "gravity.db";
