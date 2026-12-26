//! Application configuration orchestration and layering system.
//!
//! # Example Configuration
//!
//! ```toml
//! [daemon]
//! client_timeout_seconds = 20
//! client_skip_tls_verification = false
//! debounce_seconds = 3
//! watch_directory = "/etc/pihole"
//! timezone = "Asia/Kolkata"
//!
//! [primary]
//! label = "pihole-primary"
//! url = "http://192.168.0.2"
//! password = "password"
//!
//! [[replicas]]
//! label = "pihole-replica1"
//! url = "http://192.168.0.3"
//! password = "password"
//!
//! [[replicas]]
//! label = "pihole-replica2"
//! url = "http://192.168.0.4"
//! password = "password"
//!
//! [sync]
//! run_gravity = true
//! full_sync = false
//! config = false
//! dhcp_leases = false
//!
//! [sync.gravity]
//! group = true
//! adlist = true
//! adlist_by_group = true
//! domainlist = true
//! domainlist_by_group = true
//! client = true
//! client_by_group = true
//! ```

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use config::{Config, ConfigError, Environment, File};
use serde::de::{DeserializeOwned, Error};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::from_str;
use smart_default::SmartDefault;
use tracing::debug;

use crate::api::types::{GravityImportOptions, TeleporterImportOptions};
use crate::consts::{
    ERGOSPHERE_CONFIG_FILE,
    ERGOSPHERE_DAEMON_CLIENT_TIMEOUT_SECONDS,
    ERGOSPHERE_DAEMON_DEBOUNCE_SECONDS,
    ERGOSPHERE_SYSTEM_CONFIG_DIR,
    PIHOLE_CONFIG_DIR,
};

/// Strongly-typed structural map of all runtime parameters of Ergosphere.
#[derive(Debug, Clone, Serialize, Deserialize, SmartDefault)]
pub struct AppConfig {
    pub daemon: DaemonSettings,
    pub primary: NodeSettings,
    #[default(_code = "vec![Default::default()]")]
    #[serde(deserialize_with = "de_replicas")]
    pub replicas: Vec<NodeSettings>,
    pub sync: SyncSettings,
}

#[derive(SmartDefault, Debug, Clone, Serialize, Deserialize)]
pub struct DaemonSettings {
    /// The timeout (in seconds) for the HTTP client.
    #[default(ERGOSPHERE_DAEMON_CLIENT_TIMEOUT_SECONDS)]
    pub client_timeout_seconds: u64,
    /// Whether the HTTP client should skip TLS verification.
    #[default = false]
    pub client_skip_tls_verification: bool,
    /// Safety sleep duration window to absorb rapid filesystem cascading writes.
    #[default(ERGOSPHERE_DAEMON_DEBOUNCE_SECONDS)]
    pub debounce_seconds: u64,
    /// Root Pi-hole config directory path holding the target `gravity.db` and `pihole.toml` files.
    #[default(_code = "PathBuf::from(PIHOLE_CONFIG_DIR)")]
    pub watch_directory: PathBuf,
    /// Explicit IANA timezone configuration override for logging (e.g., "Asia/Kolkata")
    #[default(None)]
    pub timezone: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, SmartDefault)]
pub struct NodeSettings {
    /// An optional label for the node.
    #[default(None)]
    pub label: Option<String>,
    /// URL targeting the Pi-hole v6 API engine (Eg: http://192.168.0.2:8080)
    #[default = ""]
    pub url: String,
    /// The web UI password or application password.
    #[default = ""]
    pub password: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, SmartDefault)]
pub struct SyncSettings {
    /// Whether to run the gravity update action on the replica node after synchronization.
    #[default = false]
    pub run_gravity: bool,
    /// Synchronize all gravity tables and the DHCP leases. If `true`, overrides `dhcp_leases`
    /// and every `gravity` option. Does not affect `config`.
    #[default = true]
    pub full_sync: bool,
    /// Also import the primary's `pihole.toml`, turning each replica into a clone of the primary.
    ///
    /// Pi-hole's Teleporter import replaces the replica's whole configuration: passwords,
    /// listening interface, TLS, webserver domain, DHCP settings and local DNS records. Only
    /// settings pinned with `FTLCONF_*` environment variables survive. Off by default.
    #[default = false]
    pub config: bool,
    #[default = true]
    pub dhcp_leases: bool,
    pub gravity: GravityImportOptions,
}

impl SyncSettings {
    /// When `full_sync` is set, turns on the DHCP leases and every gravity import option.
    /// `config` is left as configured: cloning the primary's `pihole.toml` is always opt-in.
    fn apply_full_sync(&mut self) {
        if self.full_sync {
            self.dhcp_leases = true;
            self.gravity = GravityImportOptions::default();
        }
    }
}

/// Configuration file locations, in order of precedence. The first one that exists is used.
///
/// 1. `$CREDENTIALS_DIRECTORY/config.toml`: systemd `LoadCredential=config.toml:<path>` hands a
///    sandboxed service a private copy of a root-only file. This is how the packaged unit reads
///    `/etc/ergosphere/config.toml`, which holds the Pi-hole passwords.
/// 2. `$CONFIGURATION_DIRECTORY/config.toml`: systemd `ConfigurationDirectory=`.
/// 3. The user's config directory, e.g. `~/.config/ergosphere/config.toml`.
/// 4. `/etc/ergosphere/config.toml`.
fn config_file_candidates() -> Vec<PathBuf> {
    let env_dirs = |name: &str| {
        std::env::var_os(name)
            .map(|dirs| std::env::split_paths(&dirs).collect::<Vec<_>>())
            .unwrap_or_default()
    };

    let mut candidates: Vec<PathBuf> = env_dirs("CREDENTIALS_DIRECTORY")
        .into_iter()
        .chain(env_dirs("CONFIGURATION_DIRECTORY"))
        .filter(|dir| !dir.as_os_str().is_empty())
        .map(|dir| dir.join(ERGOSPHERE_CONFIG_FILE))
        .collect();
    candidates.extend(user_config_file());
    candidates.push(Path::new(ERGOSPHERE_SYSTEM_CONFIG_DIR).join(ERGOSPHERE_CONFIG_FILE));

    let mut seen = std::collections::HashSet::new();
    candidates.retain(|path| seen.insert(path.clone()));
    candidates
}

/// Whether `path` is a systemd credential, i.e. a private copy of the real configuration file.
fn is_systemd_credential(path: &Path) -> bool {
    std::env::var_os("CREDENTIALS_DIRECTORY")
        .is_some_and(|dir| !dir.is_empty() && path.starts_with(dir))
}

/// The per-user configuration file, e.g. `~/.config/ergosphere/config.toml`.
fn user_config_file() -> Option<PathBuf> {
    dirs::config_dir().map(|dir| dir.join("ergosphere").join(ERGOSPHERE_CONFIG_FILE))
}

/// Writes a configuration blueprint with every option at its default.
fn write_blueprint(path: &Path) -> std::io::Result<()> {
    let toml_string =
        toml::to_string_pretty(&AppConfig::default()).map_err(std::io::Error::other)?;
    let header_comments = "# Ergosphere Configuration Profile\n# Customize settings below to \
                           connect your primary and replica nodes.\n\n";

    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(path, format!("{header_comments}{toml_string}"))
}

/// The error for when no configuration file exists and the environment alone is not enough.
fn no_config_file_message(candidates: &[PathBuf], error: &ConfigError) -> String {
    let searched = candidates
        .iter()
        .map(|path| format!("  - {}", path.display()))
        .collect::<Vec<_>>()
        .join("\n");

    let env_configured =
        std::env::vars_os().any(|(key, _)| key.to_string_lossy().starts_with("ERGOSPHERE_"));

    if env_configured {
        // The variables are the configuration here, so their error is the one to fix.
        format!(
            "{error}\n(No configuration file found, so only ERGOSPHERE_* environment variables \
             were used. Looked for:\n{searched})"
        )
    } else {
        format!(
            "No configuration file found. Looked for:\n{searched}\nCreate one of these files, or \
             configure ergosphere entirely through ERGOSPHERE_* environment variables. ({error})"
        )
    }
}

/// Custom deserializer for the `[[replicas]]` section of our config.
///
/// This is required as a manual workaround because the `config` crate parses environment variable
/// array index overrides (e.g., `REPLICAS__0__URL`) as discrete string-keyed maps rather than
/// sequential vectors, causing a type mismatch error during standard deserialization.
///
/// Credit for this workaround: [config-rs/issues/658#issuecomment-3807400516](https://github.com/rust-cli/config-rs/issues/658#issuecomment-3807400516)
fn de_replicas<'de, T, D>(deserializer: D) -> Result<Vec<T>, D::Error>
where
    T: DeserializeOwned,
    D: Deserializer<'de>,
{
    /// Represents the possible config or environment variable value styles for the replicas config.
    ///
    /// # Normal config file (Eg: TOML)
    ///
    /// ```toml
    /// [[replicas]]
    /// label = "label"
    /// url = "url"
    /// password = "password"
    /// ```
    ///
    /// # Index style
    ///
    /// ```bash
    /// ERGOSPHERE_REPLICAS__0__LABEL=label
    /// ERGOSPHERE_REPLICAS__0__URL=url
    /// ERGOSPHERE_REPLICAS__0__PASSWORD=password
    /// ```
    ///
    /// # JSON string
    ///
    /// ```bash
    /// ERGOSPHERE_REPLICAS='[{"label": "label", "url": "url", "password": "password"}]'
    /// ```
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum DeReplicas<T> {
        Map(BTreeMap<String, T>),
        Vec(Vec<T>),
        Json(String),
    }

    match DeReplicas::<T>::deserialize(deserializer)? {
        DeReplicas::Map(m) => {
            // Keys are the indexes as strings, so sort them as numbers: "10" comes after "2".
            let mut indexed = m
                .into_iter()
                .map(|(key, replica)| {
                    key.parse::<usize>()
                        .map(|index| (index, replica))
                        .map_err(|_| {
                            Error::custom(format!(
                                "replica index `{key}` is not a number (expected e.g. \
                                 ERGOSPHERE_REPLICAS__0__URL)"
                            ))
                        })
                })
                .collect::<Result<Vec<_>, _>>()?;
            indexed.sort_by_key(|(index, _)| *index);
            Ok(indexed.into_iter().map(|(_, replica)| replica).collect())
        }
        DeReplicas::Vec(v) => Ok(v),
        DeReplicas::Json(s) => from_str(&s).map_err(Error::custom),
    }
}

impl AppConfig {
    /// Layer and load configuration from disk files and environment overrides.
    /// If no configuration layout exists anywhere, drops a fresh blueprint file
    /// on disk and exits safely to prevent accidental unconfigured pipeline runs.
    pub fn load() -> Result<Self, ConfigError> {
        #[allow(unused_mut)]
        let mut local_dev_config: Option<PathBuf> = None;
        #[cfg(debug_assertions)]
        {
            if Path::new(ERGOSPHERE_CONFIG_FILE).exists() {
                local_dev_config = Some(PathBuf::from(ERGOSPHERE_CONFIG_FILE));
            }
        }

        let candidates = config_file_candidates();
        let config_file = candidates.iter().find(|path| path.is_file()).cloned();

        // First run without any configuration: write a blueprint for the user to fill in, and exit.
        // This fails where the user's config directory isn't writable (e.g. a sandboxed systemd
        // service); loading then reports which files it looked for.
        if config_file.is_none()
            && local_dev_config.is_none()
            && let Some(blueprint) = user_config_file()
            && write_blueprint(&blueprint).is_ok()
        {
            println!(
                "Welcome to ergosphere!\n\n[+] Initialized new configuration blueprint at: \
                 {}\n\nPlease modify this file with your actual primary/replica Pi-hole \
                 parameters, \npasswords, and sync constraints before restarting the daemon.\n",
                blueprint.display()
            );
            std::process::exit(0);
        }

        let mut builder = Config::builder()
            .set_default(
                "daemon.client_timeout_seconds",
                ERGOSPHERE_DAEMON_CLIENT_TIMEOUT_SECONDS,
            )?
            .set_default("daemon.client_skip_tls_verification", false)?
            .set_default(
                "daemon.debounce_seconds",
                ERGOSPHERE_DAEMON_DEBOUNCE_SECONDS,
            )?
            .set_default("daemon.watch_directory", String::from(PIHOLE_CONFIG_DIR))?
            .set_default("sync.run_gravity", false)?
            .set_default("sync.full_sync", true)?
            .set_default("sync.config", false)?
            .set_default("sync.dhcp_leases", true)?
            .set_default("sync.gravity.group", true)?
            .set_default("sync.gravity.adlist", true)?
            .set_default("sync.gravity.adlist_by_group", true)?
            .set_default("sync.gravity.domainlist", true)?
            .set_default("sync.gravity.domainlist_by_group", true)?
            .set_default("sync.gravity.client", true)?
            .set_default("sync.gravity.client_by_group", true)?;

        for path in config_file.iter().chain(&local_dev_config) {
            // The `config` crate's read error doesn't say which file it was.
            if let Err(e) = std::fs::File::open(path) {
                return Err(ConfigError::Message(format!(
                    "Cannot read {}: {e}",
                    path.display()
                )));
            }
            builder = builder.add_source(File::from(path.clone()));
        }

        builder = builder.add_source(
            Environment::with_prefix("ERGOSPHERE")
                .prefix_separator("_")
                .separator("__"),
        );

        let source = local_dev_config.as_deref().or(config_file.as_deref());
        let mut loaded_conf: Self = match builder.build().and_then(Config::try_deserialize) {
            Ok(loaded) => loaded,
            // Without a file, the environment alone didn't provide a configuration. Say where we
            // looked rather than only reporting the first missing field.
            Err(e) if source.is_none() => {
                return Err(ConfigError::Message(no_config_file_message(
                    &candidates,
                    &e,
                )));
            }
            Err(e) => return Err(e),
        };
        loaded_conf.validate(source)?;
        loaded_conf.sync.apply_full_sync();

        debug!(config = ?loaded_conf, "Loaded configuration");
        Ok(loaded_conf)
    }

    /// Checks that the fields without usable defaults are filled in, e.g. in a freshly written
    /// blueprint or a packaged template.
    fn validate(&self, source: Option<&Path>) -> Result<(), ConfigError> {
        let mut missing = Vec::new();

        if self.primary.url.trim().is_empty() {
            missing.push("primary.url".to_string());
        }
        if self.replicas.is_empty() {
            missing.push("at least one [[replicas]] entry".to_string());
        }
        for (index, replica) in self.replicas.iter().enumerate() {
            if replica.url.trim().is_empty() {
                missing.push(format!("replicas[{index}].url"));
            }
        }

        if missing.is_empty() {
            return Ok(());
        }

        let location = match source {
            Some(path) if is_systemd_credential(path) => format!(
                " in {} (a systemd credential: edit the file the unit's LoadCredential= points \
                 at, by default {}/{})",
                path.display(),
                ERGOSPHERE_SYSTEM_CONFIG_DIR,
                ERGOSPHERE_CONFIG_FILE,
            ),
            Some(path) => format!(" in {}", path.display()),
            None => " (no configuration file found)".to_string(),
        };
        Err(ConfigError::Message(format!(
            "Configuration is incomplete: {} not set{location}",
            missing.join(", ")
        )))
    }

    /// Helper utility to retrieve the Teleporter import options from the config file.
    pub fn get_teleporter_import_options(&self) -> TeleporterImportOptions {
        TeleporterImportOptions {
            config: self.sync.config,
            dhcp_leases: self.sync.dhcp_leases,
            gravity: self.sync.gravity.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn selective(config: bool) -> SyncSettings {
        SyncSettings {
            run_gravity: false,
            full_sync: false,
            config,
            dhcp_leases: false,
            gravity: GravityImportOptions {
                group: false,
                adlist: true,
                adlist_by_group: false,
                domainlist: false,
                domainlist_by_group: false,
                client: false,
                client_by_group: false,
            },
        }
    }

    fn node(url: &str) -> NodeSettings {
        NodeSettings {
            label: None,
            url: url.to_string(),
            password: String::new(),
        }
    }

    #[test]
    fn packaged_template_parses_and_is_reported_as_incomplete() {
        let template: AppConfig = toml::from_str(include_str!("../dist/config.toml"))
            .expect("dist/config.toml should match AppConfig");
        assert!(!template.sync.config);
        assert!(template.sync.full_sync);

        let err = template
            .validate(Some(Path::new("/etc/ergosphere/config.toml")))
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("primary.url") && err.contains("replicas[0].url"),
            "got {err}"
        );
        assert!(err.contains("/etc/ergosphere/config.toml"), "got {err}");
    }

    #[test]
    fn validate_accepts_a_complete_config() {
        let config = AppConfig {
            primary: node("http://192.168.0.2"),
            replicas: vec![node("http://192.168.0.3"), node("http://192.168.0.4")],
            ..AppConfig::default()
        };
        assert!(config.validate(None).is_ok());
    }

    #[test]
    fn validate_names_each_missing_field() {
        let config = AppConfig {
            primary: node("http://192.168.0.2"),
            replicas: vec![node("http://192.168.0.3"), node("  ")],
            ..AppConfig::default()
        };
        let err = config.validate(None).unwrap_err().to_string();
        assert!(err.contains("replicas[1].url"), "got {err}");
        assert!(!err.contains("primary.url"), "got {err}");

        let no_replicas = AppConfig {
            primary: node("http://192.168.0.2"),
            replicas: vec![],
            ..AppConfig::default()
        };
        let err = no_replicas.validate(None).unwrap_err().to_string();
        assert!(err.contains("at least one [[replicas]] entry"), "got {err}");
    }

    #[derive(Debug, Deserialize)]
    struct ReplicasOnly {
        #[serde(deserialize_with = "de_replicas")]
        replicas: Vec<NodeSettings>,
    }

    fn replica_urls(json: &str) -> Result<Vec<String>, serde_json::Error> {
        let parsed: ReplicasOnly = serde_json::from_str(json)?;
        Ok(parsed.replicas.into_iter().map(|r| r.url).collect())
    }

    #[test]
    fn index_style_replicas_keep_numeric_order() {
        // What the `config` crate builds from ERGOSPHERE_REPLICAS__<N>__URL variables.
        let entries: Vec<String> = [10, 2, 0, 1, 11]
            .iter()
            .map(|i| format!(r#""{i}": {{"url": "r{i}", "password": ""}}"#))
            .collect();
        let json = format!(r#"{{"replicas": {{{}}}}}"#, entries.join(","));

        assert_eq!(
            replica_urls(&json).unwrap(),
            ["r0", "r1", "r2", "r10", "r11"]
        );
    }

    #[test]
    fn index_style_replicas_reject_non_numeric_keys() {
        let err = replica_urls(r#"{"replicas": {"first": {"url": "r", "password": ""}}}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("first"), "got {err}");
    }

    #[test]
    fn array_and_json_string_replicas_keep_their_order() {
        let array = r#"{"replicas": [{"url": "a", "password": ""}, {"url": "b", "password": ""}]}"#;
        assert_eq!(replica_urls(array).unwrap(), ["a", "b"]);

        let json_string = r#"{"replicas": "[{\"url\": \"a\", \"password\": \"\"}, {\"url\": \"b\", \"password\": \"\"}]"}"#;
        assert_eq!(replica_urls(json_string).unwrap(), ["a", "b"]);
    }

    #[test]
    fn config_import_is_off_by_default() {
        let sync = SyncSettings::default();
        assert!(sync.full_sync);
        assert!(!sync.config);
        assert!(!AppConfig::default().get_teleporter_import_options().config);
    }

    #[test]
    fn full_sync_enables_gravity_and_leases_but_not_config() {
        let mut sync = SyncSettings {
            full_sync: true,
            ..selective(false)
        };
        sync.apply_full_sync();

        assert!(sync.dhcp_leases);
        assert!(sync.gravity.group && sync.gravity.domainlist && sync.gravity.client_by_group);
        assert!(!sync.config);
    }

    #[test]
    fn full_sync_keeps_an_explicit_config_opt_in() {
        let mut sync = SyncSettings {
            full_sync: true,
            ..selective(true)
        };
        sync.apply_full_sync();

        assert!(sync.config);
    }

    #[test]
    fn selective_sync_is_left_untouched() {
        let mut sync = selective(false);
        sync.apply_full_sync();

        assert!(!sync.dhcp_leases);
        assert!(sync.gravity.adlist);
        assert!(!sync.gravity.group);
    }
}
