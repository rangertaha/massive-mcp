//! Layered configuration. Later layers override only the keys they set:
//!
//! 1. built-in defaults
//! 2. user config (created on first run): Linux `~/.config/massive/config.toml`,
//!    macOS `~/Library/Application Support/massive/config.toml`,
//!    Windows `%APPDATA%\massive\config.toml`
//! 3. local config: `./massive.toml` in the current directory (if present)
//! 4. env vars: `MASSIVE_API_KEY`, `MASSIVE_S3_ACCESS_KEY`,
//!    `MASSIVE_S3_SECRET_KEY`, `MASSIVE_DATA_DIR`, `MASSIVE_STORAGE_URL`
//!
//! `MASSIVE_CONFIG=<file>` replaces layers 2 and 3 with that single file.
//! A relative `data_dir` is resolved against the directory of the file that sets it.
//! Default data dir: `~/.local/share/massive` (Linux),
//! `~/Library/Application Support/massive` (macOS), `%LOCALAPPDATA%\massive` (Windows).

use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};

pub const ENV_API_KEY: &str = "MASSIVE_API_KEY";
pub const ENV_S3_ACCESS_KEY: &str = "MASSIVE_S3_ACCESS_KEY";
pub const ENV_S3_SECRET_KEY: &str = "MASSIVE_S3_SECRET_KEY";
pub const ENV_DATA_DIR: &str = "MASSIVE_DATA_DIR";
pub const ENV_STORAGE_URL: &str = "MASSIVE_STORAGE_URL";
pub const ENV_CONFIG: &str = "MASSIVE_CONFIG";
pub const LOCAL_FILE: &str = "massive.toml";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    /// REST API key.
    pub api_key: Option<String>,
    pub s3_access_key: Option<String>,
    pub s3_secret_key: Option<String>,
    /// `https://...` (S3-compatible) or `file:///dir` (a local mirror of the bucket).
    pub s3_endpoint: String,
    pub s3_bucket: String,
    pub rest_base_url: String,
    /// Root of the Parquet lake. Defaults to the platform data dir.
    pub data_dir: Option<PathBuf>,
    /// Keep the lake in cloud object storage instead of `data_dir`.
    pub storage: StorageConfig,
    pub download: DownloadConfig,
    /// Live WebSocket ingestion (`massive live`).
    pub live: LiveConfig,
    pub query: QueryConfig,
    pub mcp: McpConfig,
}

/// `[storage]`: where the lake lives when it is not on a local disk.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct StorageConfig {
    /// `s3://bucket/prefix`, `gs://bucket/prefix` or `az://container/prefix`.
    /// Empty = the lake is under `data_dir`. With a URL, `data_dir` only
    /// holds staging, exports and caches.
    pub url: String,
    /// object_store options, e.g. `aws_region`, `aws_endpoint` (S3-compatible
    /// services), `aws_access_key_id`, `google_service_account`,
    /// `azure_storage_account_name`. Credentials are also read from the
    /// standard `AWS_*` / `GOOGLE_*` / `AZURE_*` environment variables.
    pub options: std::collections::BTreeMap<String, String>,
    /// Disk space for cached cloud files (small files and footers), under
    /// `data_dir`, in MiB. 0 = no cache.
    pub cache_mb: u64,
}

impl Default for StorageConfig {
    fn default() -> Self {
        Self { url: String::new(), options: Default::default(), cache_mb: 4096 }
    }
}

/// `[live]`: WebSocket feeds ingested into the lake by `massive live`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct LiveConfig {
    /// Feeds to ingest: `stocks_minute`, `crypto_minute`, `forex_minute`,
    /// `indices_values` (see `massive live run --help`).
    pub feeds: Vec<String>,
    /// Write buffered rows to the lake this often (seconds).
    pub flush_secs: u64,
    /// ... or as soon as this many rows are buffered.
    pub max_buffer_rows: usize,
    /// Real-time cluster.
    pub realtime_url: String,
    /// 15-minute delayed cluster.
    pub delayed_url: String,
    /// Markets read from the delayed cluster (the plan has no real-time
    /// access to them): `stocks`, `indices`, `crypto`, `forex`, `options`.
    pub delayed: Vec<String>,
}

impl Default for LiveConfig {
    fn default() -> Self {
        Self {
            feeds: vec![
                "stocks_minute".into(),
                "crypto_minute".into(),
                "forex_minute".into(),
                "indices_values".into(),
            ],
            flush_secs: 900,
            max_buffer_rows: 2_000_000,
            realtime_url: "wss://socket.massive.com".into(),
            delayed_url: "wss://delayed.massive.com".into(),
            delayed: vec!["stocks".into(), "indices".into()],
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct DownloadConfig {
    /// Concurrent S3 object downloads.
    pub s3_jobs: usize,
    /// Concurrent CSV -> Parquet conversions (CPU bound). 0 = number of CPUs.
    pub convert_jobs: usize,
    /// REST requests per second (token bucket).
    pub rest_rps: f64,
    pub retries: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct QueryConfig {
    /// DataFusion memory pool limit in MiB (0 = unbounded).
    pub memory_limit_mb: usize,
    pub timeout_secs: u64,
    /// Default number of rows returned by the MCP `query` tool.
    pub max_rows: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct McpConfig {
    /// Allow the MCP agent to start downloads.
    pub allow_sync: bool,
    /// Refuse a sync whose estimated compressed download exceeds this many GiB.
    pub max_sync_gb: f64,
    /// Datasets the agent may sync (empty = all).
    pub sync_allowlist: Vec<String>,
    /// Allow the agent to download tick data (trades / quotes: GBs per day).
    pub allow_tick_data: bool,
    /// Allow the agent to export tables into folders (e.g. external drives).
    pub allow_export: bool,
    /// Allow the agent to start live WebSocket feeds.
    pub allow_live: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            api_key: None,
            s3_access_key: None,
            s3_secret_key: None,
            s3_endpoint: "https://files.massive.com".into(),
            s3_bucket: "flatfiles".into(),
            rest_base_url: "https://api.massive.com".into(),
            data_dir: None,
            storage: StorageConfig::default(),
            download: DownloadConfig::default(),
            live: LiveConfig::default(),
            query: QueryConfig::default(),
            mcp: McpConfig::default(),
        }
    }
}

impl Default for DownloadConfig {
    fn default() -> Self {
        Self { s3_jobs: 8, convert_jobs: 0, rest_rps: 5.0, retries: 5 }
    }
}

impl Default for QueryConfig {
    fn default() -> Self {
        Self { memory_limit_mb: 4096, timeout_secs: 60, max_rows: 200 }
    }
}

impl Default for McpConfig {
    fn default() -> Self {
        Self {
            allow_sync: true,
            max_sync_gb: 50.0,
            sync_allowlist: vec![],
            allow_tick_data: false,
            allow_export: true,
            allow_live: true,
        }
    }
}

/// Where a config layer came from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Scope {
    /// `MASSIVE_CONFIG`
    Explicit,
    User,
    Local,
}

#[derive(Debug, Clone)]
pub struct Layer {
    pub scope: Scope,
    pub path: PathBuf,
    pub exists: bool,
}

impl Config {
    pub fn user_path() -> PathBuf {
        dirs::config_dir().unwrap_or_else(|| PathBuf::from(".")).join("massive").join("config.toml")
    }

    pub fn local_path() -> PathBuf {
        std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")).join(LOCAL_FILE)
    }

    /// Config layers in precedence order (lowest first).
    pub fn layers() -> Vec<Layer> {
        let layer = |scope, path: PathBuf| Layer { scope, exists: path.exists(), path };
        if let Some(p) = std::env::var_os(ENV_CONFIG).filter(|v| !v.is_empty()) {
            return vec![layer(Scope::Explicit, PathBuf::from(p))];
        }
        vec![layer(Scope::User, Self::user_path()), layer(Scope::Local, Self::local_path())]
    }

    /// File that `config set` writes to by default: local if present, else user/explicit.
    pub fn default_write_target() -> PathBuf {
        let layers = Self::layers();
        layers
            .iter()
            .rev()
            .find(|l| l.exists)
            .or_else(|| layers.first())
            .map(|l| l.path.clone())
            .unwrap_or_else(Self::user_path)
    }

    /// Load all layers (creating the user/explicit config on first run) plus env overrides.
    pub fn load() -> Result<Self> {
        let layers = Self::layers();
        if let Some(first) = layers.first() {
            Self::ensure_file(&first.path)?;
        }
        let paths: Vec<PathBuf> = layers.iter().map(|l| l.path.clone()).collect();
        let mut cfg = Self::load_layers(&paths)?;
        cfg.apply_env();
        Ok(cfg)
    }

    /// Merge the given files (missing ones are skipped) over the defaults. No env.
    pub fn load_layers(paths: &[PathBuf]) -> Result<Self> {
        let mut merged = toml::Table::try_from(Config::default())?;
        for path in paths.iter().filter(|p| p.exists()) {
            let text = std::fs::read_to_string(path)
                .with_context(|| format!("reading {}", path.display()))?;
            let mut table: toml::Table =
                text.parse().with_context(|| format!("parsing {}", path.display()))?;
            absolutize_data_dir(&mut table, path);
            deep_merge(&mut merged, table);
        }
        let cfg: Config = toml::Value::Table(merged).try_into().context("invalid configuration")?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Create `path` with a commented template if it does not exist. Returns true if created.
    pub fn ensure_file(path: &Path) -> Result<bool> {
        if path.exists() {
            return Ok(false);
        }
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating {}", parent.display()))?;
        }
        // Defaults are written commented out, so they document the options
        // without freezing them: improved defaults in later versions still apply.
        let body: String = toml::to_string_pretty(&Config::default())?
            .lines()
            .map(|l| {
                if l.is_empty() || l.starts_with('[') {
                    format!("{l}\n")
                } else {
                    format!("# {l}\n")
                }
            })
            .collect();
        let template = format!(
            "# massive user configuration (created automatically).\n\
             # A ./massive.toml in the working directory overrides keys set here.\n\
             # Env vars override both: {ENV_API_KEY}, {ENV_S3_ACCESS_KEY},\n\
             # {ENV_S3_SECRET_KEY}, {ENV_DATA_DIR}, {ENV_STORAGE_URL}.\n\
             # Keys: https://massive.com/dashboard/keys\n\
             #\n\
             # api_key = \"...\"         # REST API key\n\
             # s3_access_key = \"...\"   # Flat Files S3 access key\n\
             # s3_secret_key = \"...\"   # Flat Files S3 secret key\n\
             # data_dir = \"/mnt/external/massive\"   # must exist (mkdir) - never auto-created\n\n{body}"
        );
        std::fs::write(path, template).with_context(|| format!("writing {}", path.display()))?;
        restrict_permissions(path);
        Ok(true)
    }

    /// Create `./massive.toml` with only comments (it inherits everything else).
    pub fn init_local(path: &Path) -> Result<bool> {
        if path.exists() {
            return Ok(false);
        }
        std::fs::write(
            path,
            "# Project-local massive config. Overrides the user config key by key.\n\
             # Relative paths are relative to this file.\n\
             #\n\
             # data_dir = \"./data\"\n\
             #\n\
             # [download]\n\
             # s3_jobs = 16\n",
        )?;
        restrict_permissions(path);
        Ok(true)
    }

    /// Set a dotted key (e.g. `download.s3_jobs`) in one file, preserving comments
    /// and leaving all other keys untouched. Validates key and value type.
    pub fn set_in_file(path: &Path, key: &str, value: &str) -> Result<()> {
        let defaults = toml::Value::try_from(Config::default())?;
        let parts: Vec<&str> = key.split('.').collect();
        if value.trim().is_empty() {
            return Self::unset_in_file(path, key);
        }
        // Determine the expected type from the defaults (Option fields are strings).
        let mut cur = Some(&defaults);
        for p in &parts {
            cur = cur.and_then(|v| v.get(*p));
        }
        let new_value: toml_edit::Value = match cur {
            Some(toml::Value::Integer(_)) => value
                .parse::<i64>()
                .ok()
                .with_context(|| format!("`{key}` must be a whole number, not `{value}`"))?
                .into(),
            Some(toml::Value::Float(_)) => value
                .parse::<f64>()
                .ok()
                .with_context(|| format!("`{key}` must be a number, not `{value}`"))?
                .into(),
            Some(toml::Value::Boolean(_)) => value
                .parse::<bool>()
                .ok()
                .with_context(|| format!("`{key}` must be true or false, not `{value}`"))?
                .into(),
            Some(toml::Value::Array(_)) => {
                let mut a = toml_edit::Array::new();
                for s in value.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                    a.push(s);
                }
                a.into()
            }
            Some(toml::Value::String(_)) => value.into(),
            Some(_) => anyhow::bail!("`{key}` is a section, not a value"),
            None if parts.len() == 3 && parts[..2] == ["storage", "options"] => value.into(),
            None if parts.len() == 1 && OPTIONAL_KEYS.contains(&key) => value.into(),
            None => {
                let mut keys: Vec<String> = OPTIONAL_KEYS.iter().map(|k| k.to_string()).collect();
                for (k, v) in defaults.as_table().into_iter().flatten() {
                    match v.as_table() {
                        Some(t) => keys.extend(t.keys().map(|x| format!("{k}.{x}"))),
                        None => keys.push(k.clone()),
                    }
                }
                keys.sort();
                keys.dedup();
                anyhow::bail!("unknown setting `{key}`; settings: {}", keys.join(", "))
            }
        };

        let text = if path.exists() { std::fs::read_to_string(path)? } else { String::new() };
        let mut doc: toml_edit::DocumentMut =
            text.parse().with_context(|| format!("parsing {}", path.display()))?;
        // Works with `[section]` tables and inline `section = { ... }` tables.
        let mut table: &mut dyn toml_edit::TableLike = doc.as_table_mut();
        for p in &parts[..parts.len() - 1] {
            if table.get(p).is_none() {
                table.insert(p, toml_edit::table());
            }
            table = table
                .get_mut(p)
                .and_then(|i| i.as_table_like_mut())
                .with_context(|| format!("`{p}` is not a table in {}", path.display()))?;
        }
        table.insert(parts[parts.len() - 1], toml_edit::value(new_value));
        Self::write_validated(path, &doc.to_string())
            .with_context(|| format!("invalid value for `{key}`"))
    }

    /// Remove a key from one file (it then falls back to lower layers / defaults).
    pub fn unset_in_file(path: &Path, key: &str) -> Result<()> {
        if !path.exists() {
            return Ok(());
        }
        let mut doc: toml_edit::DocumentMut = std::fs::read_to_string(path)?
            .parse()
            .with_context(|| format!("parsing {}", path.display()))?;
        let parts: Vec<&str> = key.split('.').collect();
        let mut table: &mut dyn toml_edit::TableLike = doc.as_table_mut();
        for p in &parts[..parts.len() - 1] {
            match table.get_mut(p).and_then(|t| t.as_table_like_mut()) {
                Some(t) => table = t,
                None => return Ok(()),
            }
        }
        table.remove(parts[parts.len() - 1]);
        Self::write_validated(path, &doc.to_string())
    }

    /// Write `text` to `path` only if it still produces a valid configuration
    /// (e.g. rejects values that overflow u32/usize), so `config set` can
    /// never leave a config that makes every command fail.
    fn write_validated(path: &Path, text: &str) -> Result<()> {
        let mut merged = toml::Table::try_from(Config::default())?;
        let table: toml::Table = text.parse()?;
        deep_merge(&mut merged, table);
        let cfg: Config = toml::Value::Table(merged).try_into()?;
        cfg.validate()?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        write_private(path, text)
    }

    fn apply_env(&mut self) {
        let env = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        if let Some(v) = env(ENV_API_KEY) {
            self.api_key = Some(v);
        }
        if let Some(v) = env(ENV_S3_ACCESS_KEY) {
            self.s3_access_key = Some(v);
        }
        if let Some(v) = env(ENV_S3_SECRET_KEY) {
            self.s3_secret_key = Some(v);
        }
        if let Some(v) = env(ENV_DATA_DIR) {
            self.use_data_dir(PathBuf::from(v));
        }
        if let Some(v) = env(ENV_STORAGE_URL) {
            self.storage.url = v;
        }
    }

    /// Use the lake in `dir`, whatever the config files say: also turns off a
    /// `storage.url` from them, or the request would quietly be ignored.
    /// (`MASSIVE_STORAGE_URL` can still select a cloud lake with `dir` as its
    /// work dir.)
    pub fn use_data_dir(&mut self, dir: PathBuf) {
        self.data_dir = Some(dir);
        self.storage.url.clear();
    }

    /// The remote lake, if `storage.url` is set.
    pub fn storage_spec(&self) -> Option<crate::remote::StorageSpec> {
        let url = self.storage.url.trim();
        (!url.is_empty()).then(|| crate::remote::StorageSpec {
            url: url.to_string(),
            options: self.storage.options.clone(),
        })
    }

    /// Semantic checks beyond what the types enforce. Run on every load and
    /// before `config set` writes, so no value can break later commands.
    pub fn validate(&self) -> Result<()> {
        let m = &self.mcp;
        anyhow::ensure!(
            m.max_sync_gb.is_finite() && m.max_sync_gb >= 0.0,
            "mcp.max_sync_gb must be a number >= 0 (got {})",
            m.max_sync_gb
        );
        anyhow::ensure!(
            self.download.rest_rps.is_finite() && self.download.rest_rps > 0.0,
            "download.rest_rps must be a number > 0 (got {})",
            self.download.rest_rps
        );
        anyhow::ensure!(
            self.query.memory_limit_mb <= 16 * 1024 * 1024,
            "query.memory_limit_mb must be at most 16777216 (16 TiB); use 0 for unlimited"
        );
        anyhow::ensure!(
            self.query.timeout_secs <= 7 * 24 * 3600,
            "query.timeout_secs must be at most 604800 (a week)"
        );
        anyhow::ensure!(
            (1..=1024).contains(&self.download.s3_jobs),
            "download.s3_jobs must be between 1 and 1024 (got {})",
            self.download.s3_jobs
        );
        anyhow::ensure!(
            self.live.flush_secs >= 10,
            "live.flush_secs must be at least 10 (got {})",
            self.live.flush_secs
        );
        anyhow::ensure!(
            self.download.convert_jobs <= 4096,
            "download.convert_jobs must be at most 4096; use 0 for one per CPU"
        );
        Ok(())
    }

    pub fn data_dir(&self) -> PathBuf {
        self.data_dir.clone().unwrap_or_else(|| {
            dirs::data_local_dir().unwrap_or_else(|| PathBuf::from(".")).join("massive")
        })
    }

    /// Ensure the data dir is usable for writing. Refuses to create it when its
    /// parent is missing — typically an unmounted external drive — so data is
    /// never silently written to the wrong disk.
    ///
    /// The default (platform) data dir is created on demand. An explicitly
    /// configured one (config / `MASSIVE_DATA_DIR` / `--data-dir`) is never
    /// created implicitly: on an unmounted drive the mount point usually still
    /// exists as an empty directory, so creating it would silently put the lake
    /// on the wrong disk.
    pub fn ensure_data_dir(&self) -> Result<PathBuf> {
        let dir = self.data_dir();
        if dir.is_dir() {
            return Ok(dir);
        }
        anyhow::ensure!(
            self.data_dir.is_none(),
            "data dir {d} does not exist. If it is on an external drive, is the drive mounted? \
             To start a new lake there: `mkdir -p {d}`; to move existing data: \
             `massive storage move {d}`",
            d = dir.display()
        );
        std::fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;
        Ok(dir)
    }

    pub fn convert_jobs(&self) -> usize {
        if self.download.convert_jobs == 0 {
            std::thread::available_parallelism().map(|n| n.get()).unwrap_or(4)
        } else {
            self.download.convert_jobs
        }
    }

    /// Config with secrets masked.
    pub fn redacted(&self) -> Self {
        let mask = |s: &Option<String>| {
            s.as_ref().map(|v| {
                let chars: Vec<char> = v.chars().collect();
                if chars.len() > 4 {
                    format!("****{}", chars[chars.len() - 4..].iter().collect::<String>())
                } else {
                    "****".into()
                }
            })
        };
        let mut c = self.clone();
        c.api_key = mask(&self.api_key);
        c.s3_access_key = mask(&self.s3_access_key);
        c.s3_secret_key = mask(&self.s3_secret_key);
        for (k, v) in c.storage.options.iter_mut() {
            if crate::remote::is_secret_option(k) {
                *v = mask(&Some(v.clone())).unwrap_or_default();
            }
        }
        c
    }
}

/// Top-level `Option` keys (absent from serialized defaults).
const OPTIONAL_KEYS: &[&str] = &["api_key", "s3_access_key", "s3_secret_key", "data_dir"];

fn deep_merge(base: &mut toml::Table, over: toml::Table) {
    for (k, v) in over {
        match (base.get_mut(&k), v) {
            (Some(toml::Value::Table(b)), toml::Value::Table(o)) => deep_merge(b, o),
            (_, v) => {
                base.insert(k, v);
            }
        }
    }
}

fn absolutize_data_dir(table: &mut toml::Table, file: &Path) {
    if let Some(toml::Value::String(s)) = table.get("data_dir") {
        let p = PathBuf::from(s);
        if p.is_relative() {
            let base = file.parent().map(Path::to_path_buf).unwrap_or_default();
            let abs = std::path::absolute(base.join(p)).unwrap_or_else(|_| PathBuf::from(s));
            table.insert("data_dir".into(), toml::Value::String(abs.to_string_lossy().into()));
        }
    }
}

/// Write a (possibly secret-bearing) config file atomically. On Unix the temp
/// file is created owner-only, so secrets are never briefly world-readable.
fn write_private(path: &Path, text: &str) -> Result<()> {
    use std::io::Write;
    let tmp = crate::lake::unique_tmp(path);
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let write = (|| -> Result<()> {
        let mut f = opts.open(&tmp).with_context(|| format!("creating {}", tmp.display()))?;
        f.write_all(text.as_bytes())?;
        f.sync_all()?;
        Ok(())
    })();
    if let Err(e) = write {
        let _ = std::fs::remove_file(&tmp);
        return Err(e);
    }
    crate::lake::replace_file(&tmp, path)?;
    restrict_permissions(path);
    Ok(())
}

#[cfg(unix)]
fn restrict_permissions(path: &Path) {
    use std::os::unix::fs::PermissionsExt;
    let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
}

#[cfg(not(unix))]
fn restrict_permissions(_path: &Path) {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_overrides_user_key_by_key() {
        let dir = tempfile::tempdir().unwrap();
        let user = dir.path().join("user.toml");
        let proj = dir.path().join("proj");
        std::fs::create_dir_all(&proj).unwrap();
        let local = proj.join(LOCAL_FILE);
        Config::ensure_file(&user).unwrap();
        Config::set_in_file(&user, "s3_access_key", "AKUSER").unwrap();
        Config::set_in_file(&user, "download.s3_jobs", "12").unwrap();
        Config::init_local(&local).unwrap();
        Config::set_in_file(&local, "download.s3_jobs", "3").unwrap();
        Config::set_in_file(&local, "data_dir", "./data").unwrap();

        let c = Config::load_layers(&[user.clone(), local.clone()]).unwrap();
        assert_eq!(c.s3_access_key.as_deref(), Some("AKUSER")); // inherited
        assert_eq!(c.download.s3_jobs, 3); // overridden
        assert_eq!(c.download.retries, 5); // default
        assert_eq!(c.data_dir.unwrap(), std::path::absolute(proj.join("./data")).unwrap());

        // comments survive edits
        assert!(std::fs::read_to_string(&local).unwrap().contains("# Project-local"));
    }

    #[test]
    fn set_validates_keys_and_types() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("c.toml");
        assert!(Config::set_in_file(&p, "download.s3_jobs", "many").is_err());
        assert!(Config::set_in_file(&p, "download.nope", "1").is_err());
        assert!(Config::set_in_file(&p, "download", "1").is_err());
        Config::set_in_file(&p, "mcp.allow_sync", "false").unwrap();
        Config::set_in_file(&p, "mcp.sync_allowlist", "stocks_day, stocks_minute").unwrap();
        let c = Config::load_layers(&[p]).unwrap();
        assert!(!c.mcp.allow_sync);
        assert_eq!(c.mcp.sync_allowlist, ["stocks_day", "stocks_minute"]);
    }

    #[test]
    fn ensure_file_creates_parseable_template() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("sub").join("config.toml");
        assert!(Config::ensure_file(&p).unwrap());
        assert!(!Config::ensure_file(&p).unwrap());
        assert_eq!(Config::load_layers(&[p]).unwrap().s3_bucket, "flatfiles");
    }

    #[test]
    fn never_creates_explicit_data_dir() {
        let dir = tempfile::tempdir().unwrap();
        // unmounted drive: the mount point exists (empty), the lake dir does not
        let mount = dir.path().join("mnt_external");
        std::fs::create_dir_all(&mount).unwrap();
        let c = Config { data_dir: Some(mount.join("massive")), ..Default::default() };
        let err = c.ensure_data_dir().unwrap_err().to_string();
        assert!(err.contains("mounted"), "{err}");
        assert!(!mount.join("massive").exists());
        std::fs::create_dir_all(mount.join("massive")).unwrap();
        assert!(c.ensure_data_dir().is_ok());
    }

    #[test]
    fn set_rejects_values_that_would_break_loading() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("c.toml");
        Config::ensure_file(&p).unwrap();
        assert!(Config::set_in_file(&p, "download.retries", "5000000000").is_err());
        assert!(Config::set_in_file(&p, "download.s3_jobs", "-1").is_err());
        Config::load_layers(std::slice::from_ref(&p)).unwrap();
        // empty value unsets
        Config::set_in_file(&p, "data_dir", "/x").unwrap();
        Config::set_in_file(&p, "data_dir", "").unwrap();
        assert_eq!(Config::load_layers(&[p]).unwrap().data_dir, None);
    }

    #[test]
    fn redaction_handles_non_ascii() {
        let c = Config { api_key: Some("aaé123x".into()), ..Default::default() };
        assert_eq!(c.redacted().api_key.as_deref(), Some("****123x"));
        let c = Config { api_key: Some("é".into()), ..Default::default() };
        assert_eq!(c.redacted().api_key.as_deref(), Some("****"));
    }

    #[test]
    fn rejects_values_that_would_break_later_commands() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("c.toml");
        for (k, v) in [
            ("mcp.max_sync_gb", "nan"),
            ("mcp.max_sync_gb", "inf"),
            ("mcp.max_sync_gb", "-1"),
            ("download.rest_rps", "0"),
            ("query.memory_limit_mb", "17592186044416"),
        ] {
            assert!(Config::set_in_file(&p, k, v).is_err(), "{k}={v} accepted");
        }
        assert!(Config::load_layers(std::slice::from_ref(&p)).is_ok());
    }

    #[test]
    fn set_works_with_inline_tables() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("c.toml");
        std::fs::write(&p, "mcp = { allow_sync = false }\n").unwrap();
        Config::set_in_file(&p, "mcp.max_sync_gb", "3").unwrap();
        let c = Config::load_layers(std::slice::from_ref(&p)).unwrap();
        assert!(!c.mcp.allow_sync);
        assert_eq!(c.mcp.max_sync_gb, 3.0);
        Config::unset_in_file(&p, "mcp.max_sync_gb").unwrap();
        assert_eq!(Config::load_layers(&[p]).unwrap().mcp.max_sync_gb, 50.0);
    }
}
