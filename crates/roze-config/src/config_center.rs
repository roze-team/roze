use std::{
    collections::BTreeMap,
    future::Future,
    hash::{Hash, Hasher},
    path::{Path, PathBuf},
    pin::Pin,
    str::FromStr,
    string::ToString,
    sync::Arc as StdArc,
    sync::{
        atomic::{AtomicI64, AtomicU64, Ordering},
        Arc,
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use anyhow::{anyhow, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use futures_util::StreamExt;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::panic::{catch_unwind, AssertUnwindSafe};
use tokio::{
    sync::{mpsc, RwLock},
    time,
};
use tracing::warn;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigFormat {
    Json,
    Yaml,
    Toml,
}

impl ConfigFormat {
    fn as_file_format(self) -> config::FileFormat {
        match self {
            Self::Json => config::FileFormat::Json,
            Self::Yaml => config::FileFormat::Yaml,
            Self::Toml => config::FileFormat::Toml,
        }
    }
}

impl FromStr for ConfigFormat {
    type Err = anyhow::Error;

    fn from_str(value: &str) -> std::result::Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "json" => Ok(Self::Json),
            "yaml" => Ok(Self::Yaml),
            "yml" => Ok(Self::Yaml),
            "toml" => Ok(Self::Toml),
            _ => Err(anyhow!("unsupported config format: {value}")),
        }
    }
}

#[derive(Debug, Clone)]
pub struct ReloadResult<T>
where
    T: Clone,
{
    pub version: u64,
    pub old_version: u64,
    pub hash: String,
    pub old_hash: String,
    pub ts_millis: u64,
    pub source: String,
    pub namespace: Option<String>,
    pub app: Option<String>,
    pub key: Option<String>,
    pub changed: bool,
    pub diff: Vec<ConfigDiffEntry>,
    pub section_signatures: Vec<ConfigSectionSignature>,
    pub success: bool,
    pub error: Option<String>,
    pub config: Option<T>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigDiffEntry {
    pub path: String,
    pub kind: ConfigDiffKind,
    pub old: Option<String>,
    pub new: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigDiffKind {
    Added,
    Removed,
    Changed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigSectionSignature {
    pub section: String,
    pub hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigCenterChangeEvent {
    pub version: u64,
    pub old_version: u64,
    pub hash: String,
    pub old_hash: String,
    pub ts_millis: u64,
    pub source: String,
    pub namespace: Option<String>,
    pub app: Option<String>,
    pub key: Option<String>,
    pub section: String,
    pub changed: bool,
    pub success: bool,
    pub error: Option<String>,
    pub paths: Vec<String>,
    pub diff: Vec<ConfigDiffEntry>,
    pub section_hash: Option<String>,
}

#[derive(Debug, Clone)]
struct ReloadMetadata {
    version: u64,
    old_version: u64,
    hash: String,
    old_hash: String,
    namespace: Option<String>,
    app: Option<String>,
    key: Option<String>,
    source: String,
}

impl<T> ReloadResult<T>
where
    T: Clone,
{
    pub fn change_events(&self) -> Vec<ConfigCenterChangeEvent> {
        if !self.success {
            return vec![self.change_event("*", Vec::new())];
        }

        let mut sections = BTreeMap::<String, Vec<ConfigDiffEntry>>::new();
        for entry in &self.diff {
            sections
                .entry(config_section(&entry.path).to_string())
                .or_default()
                .push(entry.clone());
        }

        if sections.is_empty() {
            return vec![self.change_event("root", Vec::new())];
        }

        sections
            .into_iter()
            .map(|(section, diff)| self.change_event(&section, diff))
            .collect()
    }

    fn change_event(&self, section: &str, diff: Vec<ConfigDiffEntry>) -> ConfigCenterChangeEvent {
        ConfigCenterChangeEvent {
            version: self.version,
            old_version: self.old_version,
            hash: self.hash.clone(),
            old_hash: self.old_hash.clone(),
            ts_millis: self.ts_millis,
            source: self.source.clone(),
            namespace: self.namespace.clone(),
            app: self.app.clone(),
            key: self.key.clone(),
            section: section.to_string(),
            changed: self.changed,
            success: self.success,
            error: self.error.clone(),
            paths: diff.iter().map(|entry| entry.path.clone()).collect(),
            diff,
            section_hash: self
                .section_signatures
                .iter()
                .find(|signature| signature.section == section)
                .map(|signature| signature.hash.clone()),
        }
    }

    fn success(
        meta: ReloadMetadata,
        config: T,
        diff: Vec<ConfigDiffEntry>,
        section_signatures: Vec<ConfigSectionSignature>,
    ) -> Self {
        let changed = meta.old_hash != meta.hash;
        Self {
            version: meta.version,
            old_version: meta.old_version,
            hash: meta.hash,
            old_hash: meta.old_hash,
            ts_millis: current_millis(),
            source: meta.source,
            namespace: meta.namespace,
            app: meta.app,
            key: meta.key,
            changed,
            diff,
            section_signatures,
            success: true,
            error: None,
            config: Some(config),
        }
    }

    fn failed(meta: ReloadMetadata, error: impl Into<String>) -> Self {
        Self {
            version: meta.version,
            old_version: meta.old_version,
            hash: meta.hash,
            old_hash: meta.old_hash,
            ts_millis: current_millis(),
            source: meta.source,
            namespace: meta.namespace,
            app: meta.app,
            key: meta.key,
            changed: false,
            diff: Vec::new(),
            section_signatures: Vec::new(),
            success: false,
            error: Some(error.into()),
            config: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ConfigCenterConfig {
    pub format: ConfigFormat,
    pub poll_interval: Duration,
    pub debounce: Duration,
    pub listener_timeout: Duration,
    pub source: Option<String>,
    pub namespace: Option<String>,
    pub app: Option<String>,
    pub key: Option<String>,
}

impl Default for ConfigCenterConfig {
    fn default() -> Self {
        Self {
            format: ConfigFormat::Json,
            poll_interval: Duration::from_secs(5),
            debounce: Duration::from_millis(400),
            listener_timeout: Duration::from_millis(500),
            source: None,
            namespace: None,
            app: None,
            key: None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigPermission {
    Read,
    Write,
    Rollback,
    Audit,
    WatchStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigPrincipal {
    pub id: String,
    #[serde(default)]
    pub permissions: Vec<ConfigPermission>,
}

impl ConfigPrincipal {
    pub fn new(
        id: impl Into<String>,
        permissions: impl IntoIterator<Item = ConfigPermission>,
    ) -> Self {
        Self {
            id: id.into(),
            permissions: permissions.into_iter().collect(),
        }
    }

    fn can(&self, permission: ConfigPermission) -> bool {
        self.permissions.contains(&permission)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigChangeRequest {
    pub actor: ConfigPrincipal,
    #[serde(default)]
    pub reason: Option<String>,
    pub signature: ConfigSignature,
    pub rollout_percent: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigSignature {
    pub key_id: String,
    pub value: String,
}

#[derive(Debug, Clone, Default)]
pub struct ConfigSigningPolicy {
    pub trusted_keys: BTreeMap<String, String>,
}

impl ConfigSigningPolicy {
    pub fn sign(&self, key_id: &str, raw: &str) -> Result<ConfigSignature> {
        let secret = self
            .trusted_keys
            .get(key_id)
            .ok_or_else(|| anyhow!("config signing key '{key_id}' is not trusted"))?;
        Ok(ConfigSignature {
            key_id: key_id.to_string(),
            value: hmac_sha256(secret.as_bytes(), raw.as_bytes()),
        })
    }

    fn verify(&self, signature: &ConfigSignature, raw: &str) -> Result<()> {
        let expected = self.sign(&signature.key_id, raw)?;
        anyhow::ensure!(
            constant_time_eq(expected.value.as_bytes(), signature.value.as_bytes()),
            "config signature verification failed"
        );
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigVersionRecord {
    pub version: u64,
    pub hash: String,
    pub raw: String,
    pub source: String,
    pub namespace: Option<String>,
    pub app: Option<String>,
    pub key: Option<String>,
    pub author: String,
    pub reason: Option<String>,
    pub created_at_millis: u64,
    pub active: bool,
    pub rollout_percent: u8,
    pub rollout_state: ConfigRolloutState,
    pub signature: ConfigSignature,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigRolloutState {
    Active,
    Staged,
    Retired,
    RolledBack,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigAuditAction {
    Read,
    Publish,
    Rollback,
    Audit,
    WatchStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigAuditResult {
    Allowed,
    Denied,
    Rejected,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigAuditRecord {
    pub id: u64,
    pub ts_millis: u64,
    pub actor: String,
    pub action: ConfigAuditAction,
    pub result: ConfigAuditResult,
    pub version: Option<u64>,
    pub target_version: Option<u64>,
    pub hash: Option<String>,
    pub reason: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ConfigWatchMode {
    NativeWatch,
    Polling,
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigWatchStatus {
    pub mode: ConfigWatchMode,
    pub source: String,
    pub last_revision: Option<i64>,
    pub last_error: Option<String>,
    pub updated_at_millis: u64,
}

#[derive(Debug, Clone)]
pub struct ConfigAdminMetadata {
    pub source: String,
    pub namespace: Option<String>,
    pub app: Option<String>,
    pub key: Option<String>,
}

impl Default for ConfigAdminMetadata {
    fn default() -> Self {
        Self {
            source: "admin".to_string(),
            namespace: None,
            app: None,
            key: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ConfigCenterAdminStore {
    format: ConfigFormat,
    versions: Vec<ConfigVersionRecord>,
    audit: Vec<ConfigAuditRecord>,
    watch_status: ConfigWatchStatus,
    next_audit_id: u64,
    #[serde(skip)]
    signing: ConfigSigningPolicy,
}

impl ConfigCenterAdminStore {
    pub fn new(
        format: ConfigFormat,
        initial_raw: impl Into<String>,
        metadata: ConfigAdminMetadata,
        actor: impl Into<String>,
        signing: ConfigSigningPolicy,
        initial_signature: ConfigSignature,
    ) -> Result<Self> {
        let initial_raw = initial_raw.into();
        signing.verify(&initial_signature, &initial_raw)?;
        parse_config_value(&initial_raw, format)?;
        let now = current_millis();
        let version = ConfigVersionRecord {
            version: 1,
            hash: snapshot_hash(&initial_raw),
            raw: initial_raw,
            source: metadata.source.clone(),
            namespace: metadata.namespace,
            app: metadata.app,
            key: metadata.key,
            author: actor.into(),
            reason: Some("initial import".to_string()),
            created_at_millis: now,
            active: true,
            rollout_percent: 100,
            rollout_state: ConfigRolloutState::Active,
            signature: initial_signature,
        };
        Ok(Self {
            format,
            versions: vec![version],
            audit: Vec::new(),
            watch_status: ConfigWatchStatus {
                mode: ConfigWatchMode::Unavailable,
                source: metadata.source,
                last_revision: None,
                last_error: None,
                updated_at_millis: now,
            },
            next_audit_id: 1,
            signing,
        })
    }

    pub fn load_from_path(path: impl AsRef<Path>, signing: ConfigSigningPolicy) -> Result<Self> {
        let path = path.as_ref();
        let raw = std::fs::read_to_string(path).map_err(|err| {
            anyhow!(
                "read config admin snapshot {} failed: {err}",
                path.display()
            )
        })?;
        let mut store: Self = serde_json::from_str(&raw).map_err(|err| {
            anyhow!(
                "parse config admin snapshot {} failed: {err}",
                path.display()
            )
        })?;
        store.signing = signing;
        store.validate_snapshot()?;
        store.next_audit_id = store.next_audit_id.max(
            store
                .audit
                .iter()
                .map(|record| record.id)
                .max()
                .unwrap_or(0)
                + 1,
        );
        Ok(store)
    }

    pub fn save_to_path(&self, path: impl AsRef<Path>) -> Result<()> {
        let path = path.as_ref();
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            std::fs::create_dir_all(parent).map_err(|err| {
                anyhow!(
                    "create config admin snapshot directory {} failed: {err}",
                    parent.display()
                )
            })?;
        }
        let raw = serde_json::to_string_pretty(self)?;
        std::fs::write(path, raw).map_err(|err| {
            anyhow!(
                "write config admin snapshot {} failed: {err}",
                path.display()
            )
        })
    }

    pub fn current(&mut self, actor: &ConfigPrincipal) -> Result<ConfigVersionRecord> {
        self.require(actor, ConfigPermission::Read, ConfigAuditAction::Read)?;
        let record = self
            .active_version()
            .ok_or_else(|| anyhow!("config admin store has no active version"))?
            .clone();
        self.push_audit(ConfigAuditRecordInput {
            actor,
            action: ConfigAuditAction::Read,
            result: ConfigAuditResult::Allowed,
            version: Some(record.version),
            target_version: None,
            hash: Some(record.hash.clone()),
            reason: None,
            error: None,
        });
        Ok(record)
    }

    pub fn publish(
        &mut self,
        request: ConfigChangeRequest,
        raw: impl Into<String>,
        metadata: ConfigAdminMetadata,
    ) -> Result<ConfigVersionRecord> {
        self.require(
            &request.actor,
            ConfigPermission::Write,
            ConfigAuditAction::Publish,
        )?;

        let raw = raw.into();
        if request.rollout_percent == 0 || request.rollout_percent > 100 {
            return Err(anyhow!("config rollout_percent must be in 1..=100"));
        }
        self.signing.verify(&request.signature, &raw)?;
        if let Err(err) = parse_config_value(&raw, self.format) {
            let error = format!("config validation failed: {err}");
            self.push_audit(ConfigAuditRecordInput {
                actor: &request.actor,
                action: ConfigAuditAction::Publish,
                result: ConfigAuditResult::Rejected,
                version: None,
                target_version: None,
                hash: Some(snapshot_hash(&raw)),
                reason: request.reason.clone(),
                error: Some(error.clone()),
            });
            return Err(anyhow!(error));
        }

        let version = self.next_version();
        let activate = request.rollout_percent == 100;
        if activate {
            for record in &mut self.versions {
                record.active = false;
                if record.rollout_state == ConfigRolloutState::Active {
                    record.rollout_state = ConfigRolloutState::Retired;
                }
            }
        }
        let record = ConfigVersionRecord {
            version,
            hash: snapshot_hash(&raw),
            raw,
            source: metadata.source,
            namespace: metadata.namespace,
            app: metadata.app,
            key: metadata.key,
            author: request.actor.id.clone(),
            reason: request.reason.clone(),
            created_at_millis: current_millis(),
            active: activate,
            rollout_percent: request.rollout_percent,
            rollout_state: if activate {
                ConfigRolloutState::Active
            } else {
                ConfigRolloutState::Staged
            },
            signature: request.signature.clone(),
        };
        self.versions.push(record.clone());
        self.push_audit(ConfigAuditRecordInput {
            actor: &request.actor,
            action: ConfigAuditAction::Publish,
            result: ConfigAuditResult::Allowed,
            version: Some(record.version),
            target_version: None,
            hash: Some(record.hash.clone()),
            reason: request.reason,
            error: None,
        });
        Ok(record)
    }

    pub fn promote(
        &mut self,
        request: ConfigChangeRequest,
        version: u64,
    ) -> Result<ConfigVersionRecord> {
        self.require(
            &request.actor,
            ConfigPermission::Write,
            ConfigAuditAction::Publish,
        )?;
        let staged = self
            .versions
            .iter()
            .find(|record| {
                record.version == version && record.rollout_state == ConfigRolloutState::Staged
            })
            .cloned()
            .ok_or_else(|| anyhow!("staged config version {version} not found"))?;
        self.signing.verify(&request.signature, &staged.raw)?;
        for record in &mut self.versions {
            record.active = record.version == version;
            record.rollout_state = if record.version == version {
                ConfigRolloutState::Active
            } else if record.rollout_state == ConfigRolloutState::Active {
                ConfigRolloutState::Retired
            } else {
                record.rollout_state
            };
        }
        Ok(self
            .versions
            .iter()
            .find(|record| record.version == version)
            .expect("promoted version")
            .clone())
    }

    pub fn reject_staged(&mut self, version: u64, error: impl Into<String>) -> Result<()> {
        let record = self
            .versions
            .iter_mut()
            .find(|record| {
                record.version == version && record.rollout_state == ConfigRolloutState::Staged
            })
            .ok_or_else(|| anyhow!("staged config version {version} not found"))?;
        record.rollout_state = ConfigRolloutState::RolledBack;
        record.active = false;
        warn!(version, error = %error.into(), "staged config rejected and rolled back");
        Ok(())
    }

    pub fn rollback(
        &mut self,
        request: ConfigChangeRequest,
        target_version: u64,
    ) -> Result<ConfigVersionRecord> {
        self.require(
            &request.actor,
            ConfigPermission::Rollback,
            ConfigAuditAction::Rollback,
        )?;

        let target = match self
            .versions
            .iter()
            .find(|record| record.version == target_version)
            .cloned()
        {
            Some(target) => target,
            None => {
                let error = format!("config version {target_version} not found");
                self.push_audit(ConfigAuditRecordInput {
                    actor: &request.actor,
                    action: ConfigAuditAction::Rollback,
                    result: ConfigAuditResult::Rejected,
                    version: self.active_version().map(|record| record.version),
                    target_version: Some(target_version),
                    hash: None,
                    reason: request.reason.clone(),
                    error: Some(error.clone()),
                });
                return Err(anyhow!(error));
            }
        };

        for record in &mut self.versions {
            let was_active = record.active;
            record.active = record.version == target_version;
            record.rollout_state = if record.version == target_version {
                ConfigRolloutState::Active
            } else if was_active {
                ConfigRolloutState::Retired
            } else {
                record.rollout_state
            };
        }
        self.push_audit(ConfigAuditRecordInput {
            actor: &request.actor,
            action: ConfigAuditAction::Rollback,
            result: ConfigAuditResult::Allowed,
            version: Some(target.version),
            target_version: Some(target.version),
            hash: Some(target.hash.clone()),
            reason: request.reason,
            error: None,
        });
        Ok(self
            .active_version()
            .expect("rollback just marked an active version")
            .clone())
    }

    pub fn audit_log(&mut self, actor: &ConfigPrincipal) -> Result<Vec<ConfigAuditRecord>> {
        self.require(actor, ConfigPermission::Audit, ConfigAuditAction::Audit)?;
        self.push_audit(ConfigAuditRecordInput {
            actor,
            action: ConfigAuditAction::Audit,
            result: ConfigAuditResult::Allowed,
            version: self.active_version().map(|record| record.version),
            target_version: None,
            hash: None,
            reason: None,
            error: None,
        });
        Ok(self.audit.clone())
    }

    pub fn watch_status(&mut self, actor: &ConfigPrincipal) -> Result<ConfigWatchStatus> {
        self.require(
            actor,
            ConfigPermission::WatchStatus,
            ConfigAuditAction::WatchStatus,
        )?;
        let status = self.watch_status.clone();
        self.push_audit(ConfigAuditRecordInput {
            actor,
            action: ConfigAuditAction::WatchStatus,
            result: ConfigAuditResult::Allowed,
            version: self.active_version().map(|record| record.version),
            target_version: None,
            hash: None,
            reason: None,
            error: None,
        });
        Ok(status)
    }

    pub fn set_watch_status(&mut self, status: ConfigWatchStatus) {
        self.watch_status = status;
    }

    pub fn versions(&self) -> &[ConfigVersionRecord] {
        &self.versions
    }

    fn active_version(&self) -> Option<&ConfigVersionRecord> {
        self.versions.iter().find(|record| record.active)
    }

    fn validate_snapshot(&self) -> Result<()> {
        let active_count = self.versions.iter().filter(|record| record.active).count();
        if active_count != 1 {
            return Err(anyhow!(
                "config admin snapshot must contain exactly one active version, found {active_count}"
            ));
        }
        for record in &self.versions {
            parse_config_value(&record.raw, self.format).map_err(|err| {
                anyhow!(
                    "config admin snapshot version {} is invalid: {err}",
                    record.version
                )
            })?;
            if snapshot_hash(&record.raw) != record.hash {
                return Err(anyhow!(
                    "config admin snapshot version {} hash mismatch",
                    record.version
                ));
            }
            self.signing.verify(&record.signature, &record.raw)?;
        }
        Ok(())
    }

    fn next_version(&self) -> u64 {
        self.versions
            .iter()
            .map(|record| record.version)
            .max()
            .unwrap_or(0)
            + 1
    }

    fn require(
        &mut self,
        actor: &ConfigPrincipal,
        permission: ConfigPermission,
        action: ConfigAuditAction,
    ) -> Result<()> {
        if actor.can(permission) {
            return Ok(());
        }
        let error = format!("actor `{}` lacks {:?} permission", actor.id, permission);
        self.push_audit(ConfigAuditRecordInput {
            actor,
            action,
            result: ConfigAuditResult::Denied,
            version: self.active_version().map(|record| record.version),
            target_version: None,
            hash: None,
            reason: None,
            error: Some(error.clone()),
        });
        Err(anyhow!(error))
    }

    fn push_audit(&mut self, input: ConfigAuditRecordInput<'_>) {
        let record = ConfigAuditRecord {
            id: self.next_audit_id,
            ts_millis: current_millis(),
            actor: input.actor.id.clone(),
            action: input.action,
            result: input.result,
            version: input.version,
            target_version: input.target_version,
            hash: input.hash,
            reason: input.reason,
            error: input.error,
        };
        self.next_audit_id += 1;
        self.audit.push(record);
    }
}

fn hmac_sha256(secret: &[u8], message: &[u8]) -> String {
    const BLOCK: usize = 64;
    let mut key = [0u8; BLOCK];
    if secret.len() > BLOCK {
        key[..32].copy_from_slice(&Sha256::digest(secret));
    } else {
        key[..secret.len()].copy_from_slice(secret);
    }
    let mut inner_pad = [0x36u8; BLOCK];
    let mut outer_pad = [0x5cu8; BLOCK];
    for index in 0..BLOCK {
        inner_pad[index] ^= key[index];
        outer_pad[index] ^= key[index];
    }
    let inner = Sha256::new()
        .chain_update(inner_pad)
        .chain_update(message)
        .finalize();
    let digest = Sha256::new()
        .chain_update(outer_pad)
        .chain_update(inner)
        .finalize();
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn constant_time_eq(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    left.iter()
        .zip(right)
        .fold(0u8, |diff, (a, b)| diff | (a ^ b))
        == 0
}

struct ConfigAuditRecordInput<'a> {
    actor: &'a ConfigPrincipal,
    action: ConfigAuditAction,
    result: ConfigAuditResult,
    version: Option<u64>,
    target_version: Option<u64>,
    hash: Option<String>,
    reason: Option<String>,
    error: Option<String>,
}

pub trait Subscriber: Send + Sync {
    fn value(&self) -> Pin<Box<dyn Future<Output = Result<String>> + Send + '_>>;

    fn supports_watch(&self) -> bool {
        false
    }

    fn watch(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<mpsc::UnboundedReceiver<String>>> + Send + '_>> {
        Box::pin(async { Err(anyhow!("subscriber does not support watch")) })
    }

    /// Watches configuration changes and, when supported, reconciles a snapshot
    /// taken at the revision from which the subscription starts.
    fn watch_snapshots(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<mpsc::UnboundedReceiver<String>>> + Send + '_>> {
        self.watch()
    }
}

#[derive(Debug, Clone)]
pub struct EnvVarSubscriber {
    key: String,
}

impl EnvVarSubscriber {
    pub fn new(key: impl Into<String>) -> Self {
        Self { key: key.into() }
    }
}

impl Subscriber for EnvVarSubscriber {
    fn value(&self) -> Pin<Box<dyn Future<Output = Result<String>> + Send + '_>> {
        let key = self.key.clone();
        Box::pin(async move {
            std::env::var(&key).map_err(|_| anyhow!("environment config key not found: {key}"))
        })
    }
}

#[derive(Debug, Clone)]
pub struct FileConfigSubscriber {
    path: PathBuf,
}

impl FileConfigSubscriber {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self { path: path.into() }
    }
}

impl Subscriber for FileConfigSubscriber {
    fn value(&self) -> Pin<Box<dyn Future<Output = Result<String>> + Send + '_>> {
        let path = self.path.clone();
        Box::pin(async move {
            std::fs::read_to_string(&path)
                .map_err(|err| anyhow!("read config from file {} failed: {err}", path.display()))
        })
    }
}

#[derive(Debug, Clone)]
pub struct EtcdSubscriber {
    endpoints: Vec<String>,
    key: String,
}

impl EtcdSubscriber {
    pub fn new(endpoints: Vec<String>, key: impl Into<String>) -> Self {
        Self {
            endpoints,
            key: key.into(),
        }
    }
}

impl Subscriber for EtcdSubscriber {
    fn value(&self) -> Pin<Box<dyn Future<Output = Result<String>> + Send + '_>> {
        let endpoints = self.endpoints.clone();
        let key = self.key.clone();
        Box::pin(async move {
            let client = reqwest::Client::new();
            let mut last_error = None;

            for endpoint in &endpoints {
                match fetch_etcd_key(&client, endpoint, &key).await {
                    Ok(snapshot) => match snapshot.value {
                        Some(value) => return Ok(value),
                        None => last_error = Some(anyhow!("etcd key {key} not found")),
                    },
                    Err(err) => {
                        let err = with_proxy_diagnostic(err, endpoint);
                        warn!(%err, endpoint, key = %key, "fetching config from etcd failed");
                        last_error = Some(err);
                    }
                }
            }

            Err(last_error
                .unwrap_or_else(|| anyhow!("no configured etcd endpoint could return config")))
        })
    }

    fn supports_watch(&self) -> bool {
        true
    }

    fn watch(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<mpsc::UnboundedReceiver<String>>> + Send + '_>> {
        self.start_watch(false)
    }

    fn watch_snapshots(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<mpsc::UnboundedReceiver<String>>> + Send + '_>> {
        self.start_watch(true)
    }
}

impl EtcdSubscriber {
    fn start_watch(
        &self,
        include_initial: bool,
    ) -> Pin<Box<dyn Future<Output = Result<mpsc::UnboundedReceiver<String>>> + Send + '_>> {
        let endpoints = self.endpoints.clone();
        let key = self.key.clone();
        Box::pin(async move {
            let (tx, rx) = mpsc::unbounded_channel();
            tokio::spawn(async move {
                let watch = async {
                    let client = reqwest::Client::new();
                    let last_revision = AtomicI64::new(0);
                    let mut send_snapshot = include_initial;
                    loop {
                        for endpoint in config_center_endpoints(&endpoints, "http://127.0.0.1:2379")
                        {
                            if last_revision.load(Ordering::SeqCst) == 0 {
                                match fetch_etcd_key(&client, &endpoint, &key).await {
                                    Ok(snapshot) => {
                                        last_revision.store(snapshot.revision, Ordering::SeqCst);
                                        if let (true, Some(value)) = (send_snapshot, snapshot.value)
                                        {
                                            if tx.send(value).is_err() {
                                                return;
                                            }
                                        }
                                        send_snapshot = true;
                                    }
                                    Err(err) => {
                                        warn!(%err, %endpoint, "etcd watch snapshot unavailable");
                                        continue;
                                    }
                                }
                            }
                            match stream_etcd_watch(&client, &endpoint, &key, &tx, &last_revision)
                                .await
                            {
                                Ok(()) => return,
                                Err(err) => {
                                    if err.is::<EtcdWatchCompacted>() {
                                        last_revision.store(0, Ordering::SeqCst);
                                    }
                                    warn!(
                                        %err,
                                        endpoint = %endpoint,
                                        key = %key,
                                        "etcd native watch stream failed"
                                    );
                                }
                            }
                        }
                        time::sleep(Duration::from_secs(1)).await;
                    }
                };
                tokio::select! {
                    biased;
                    _ = tx.closed() => {}
                    _ = watch => {}
                }
            });
            Ok(rx)
        })
    }
}

#[derive(Default)]
pub struct CascadingSubscriber {
    sources: Vec<StdArc<dyn Subscriber>>,
}

impl CascadingSubscriber {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn push<S>(&mut self, source: S)
    where
        S: Subscriber + 'static,
    {
        self.sources.push(StdArc::new(source));
    }
}

impl Subscriber for CascadingSubscriber {
    fn value(&self) -> Pin<Box<dyn Future<Output = Result<String>> + Send + '_>> {
        let sources = self.sources.clone();
        Box::pin(async move {
            let mut last_error: Option<anyhow::Error> = None;
            for source in sources {
                match source.value().await {
                    Ok(raw) => return Ok(raw),
                    Err(err) => {
                        last_error = Some(anyhow!("{err}"));
                    }
                }
            }

            Err(last_error.unwrap_or_else(|| anyhow!("no config source available")))
        })
    }

    fn supports_watch(&self) -> bool {
        self.sources.iter().any(|source| source.supports_watch())
    }

    fn watch(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<mpsc::UnboundedReceiver<String>>> + Send + '_>> {
        let sources = self.sources.clone();
        Box::pin(async move {
            for source in sources {
                if source.supports_watch() {
                    return source.watch().await;
                }
            }
            Err(anyhow!("no config source supports watch"))
        })
    }

    fn watch_snapshots(
        &self,
    ) -> Pin<Box<dyn Future<Output = Result<mpsc::UnboundedReceiver<String>>> + Send + '_>> {
        Box::pin(async {
            for source in &self.sources {
                if source.supports_watch() {
                    return source.watch_snapshots().await;
                }
            }
            Err(anyhow!("no config source supports watch"))
        })
    }
}

type Listener<T> = Arc<dyn Fn(&T) + Send + Sync + 'static>;
type ReloadListener<T> = Arc<dyn Fn(&ReloadResult<T>) + Send + Sync + 'static>;
type ConfigValidator<T> = Arc<dyn Fn(&T) -> Result<()> + Send + Sync + 'static>;

struct ConfigCenterInner<T: Clone> {
    value: RwLock<T>,
    observation: RwLock<ConfigWatchStatus>,
    listeners: RwLock<Vec<Listener<T>>>,
    reload_listeners: RwLock<Vec<ReloadListener<T>>>,
    version: AtomicU64,
}

#[derive(Clone)]
pub struct ConfigCenter<T: Clone> {
    handle: Arc<ConfigCenterHandle<T>>,
}

struct ConfigCenterHandle<T: Clone> {
    inner: Arc<ConfigCenterInner<T>>,
    watch: tokio::task::JoinHandle<()>,
}

impl<T: Clone> Drop for ConfigCenterHandle<T> {
    fn drop(&mut self) {
        self.watch.abort();
    }
}

impl<T> ConfigCenter<T>
where
    T: DeserializeOwned + Clone + Send + Sync + 'static,
{
    pub async fn new<S>(subscriber: S, options: ConfigCenterConfig) -> Result<Self>
    where
        S: Subscriber + 'static,
    {
        Self::new_with_validator(subscriber, options, |_| Ok(())).await
    }

    pub async fn new_with_validator<S, F>(
        subscriber: S,
        options: ConfigCenterConfig,
        validator: F,
    ) -> Result<Self>
    where
        S: Subscriber + 'static,
        F: Fn(&T) -> Result<()> + Send + Sync + 'static,
    {
        let validator: ConfigValidator<T> = Arc::new(validator);
        let (initial, initial_snapshot) = load_once(&subscriber, options.format).await?;
        validator(&initial)?;
        let inner = Arc::new(ConfigCenterInner {
            value: RwLock::new(initial),
            observation: RwLock::new(ConfigWatchStatus {
                mode: ConfigWatchMode::Unavailable,
                source: "config-center".into(),
                last_revision: Some(0),
                last_error: None,
                updated_at_millis: current_millis(),
            }),
            listeners: RwLock::new(Vec::new()),
            reload_listeners: RwLock::new(Vec::new()),
            version: AtomicU64::new(0),
        });
        let watch = tokio::spawn(watch_loop(
            Arc::new(subscriber),
            options,
            initial_snapshot,
            Arc::clone(&inner),
            validator,
        ));

        Ok(Self {
            handle: Arc::new(ConfigCenterHandle { inner, watch }),
        })
    }

    pub async fn get_config(&self) -> T {
        self.handle.inner.value.read().await.clone()
    }

    /// Local applied revision and last watcher observation, without raw config,
    /// backend addresses or error messages. Native watches can be idle indefinitely.
    pub async fn watch_status(&self) -> ConfigWatchStatus {
        let mut status = self.handle.inner.observation.read().await.clone();
        if self.handle.watch.is_finished() {
            status.mode = ConfigWatchMode::Unavailable;
            status.last_error = Some("watch_stopped".into());
        }
        status
    }

    /// Read the revision and its validated value under the same lock.
    pub async fn versioned_config(&self) -> (u64, T) {
        let inner = &self.handle.inner;
        let value = inner.value.read().await;
        (inner.version.load(Ordering::SeqCst), value.clone())
    }

    pub async fn add_listener<F>(&self, listener: F)
    where
        F: Fn(&T) + Send + Sync + 'static,
    {
        self.handle
            .inner
            .listeners
            .write()
            .await
            .push(Arc::new(listener));
    }

    pub async fn add_reload_listener<F>(&self, listener: F)
    where
        F: Fn(&ReloadResult<T>) + Send + Sync + 'static,
    {
        self.handle
            .inner
            .reload_listeners
            .write()
            .await
            .push(Arc::new(listener));
    }
}

async fn watch_loop<T>(
    subscriber: Arc<dyn Subscriber>,
    options: ConfigCenterConfig,
    mut last_snapshot: String,
    inner: Arc<ConfigCenterInner<T>>,
    validator: ConfigValidator<T>,
) where
    T: DeserializeOwned + Clone + Send + Sync + 'static,
{
    let source = options
        .source
        .clone()
        .unwrap_or_else(|| "config-center".to_string());
    let mut last_hash = snapshot_hash(&last_snapshot);
    let mut last_failed_hash: Option<String> = None;
    let mut pending: Option<(String, time::Instant)> = None;
    let mut watch_rx = if subscriber.supports_watch() {
        match subscriber.watch_snapshots().await {
            Ok(rx) => {
                tracing::info!(source = %source, "config center using native watch");
                Some(rx)
            }
            Err(err) => {
                warn!(%err, source = %source, "config center native watch unavailable, fallback to polling");
                None
            }
        }
    } else {
        None
    };

    inner.observation.write().await.mode = if watch_rx.is_some() {
        ConfigWatchMode::NativeWatch
    } else {
        ConfigWatchMode::Polling
    };
    loop {
        tokio::select! {
            received = async {
                if let Some(rx) = &mut watch_rx {
                    rx.recv().await.map(Ok)
                } else {
                    time::sleep(options.poll_interval).await;
                    Some(subscriber.value().await)
                }
            } => {
                let mut observation = inner.observation.write().await;
                observation.updated_at_millis = current_millis();
                let snapshot = match received {
                    Some(Ok(raw)) => raw,
                    Some(Err(err)) => {
                        observation.last_error = Some("read_failed".into());
                        warn!(%err, source = %source, "read config center value failed");
                        continue;
                    }
                    None => {
                        observation.mode = ConfigWatchMode::Polling;
                        observation.last_error = Some("watch_closed".into());
                        warn!(source = %source, "config center native watch channel closed, fallback to polling");
                        watch_rx = None;
                        continue;
                    }
                };

                let hash = snapshot_hash(&snapshot);
                if hash == last_hash {
                    observation.last_error = None;
                } else if last_failed_hash.as_ref() == Some(&hash) {
                    observation.last_error = Some("reload_rejected".into());
                }
                drop(observation);
                if last_failed_hash.as_ref().is_some_and(|failed| failed != &hash) {
                    last_failed_hash = None;
                }
                if hash == last_hash || last_failed_hash.as_ref() == Some(&hash) {
                    pending = None;
                } else if pending.as_ref().is_none_or(|(cached, _)| cached != &snapshot) {
                    pending = Some((snapshot, time::Instant::now() + options.debounce));
                }
                continue;
            }
            _ = async {
                if let Some((_, deadline)) = &pending {
                    time::sleep_until(*deadline).await;
                }
            }, if pending.is_some() => {}
        }
        let Some((snapshot, _)) = pending.take() else {
            continue;
        };
        let snapshot_hash = snapshot_hash(&snapshot);

        let parsed = match parse_config::<T>(&snapshot, options.format)
            .and_then(|parsed| validator(&parsed).map(|()| parsed))
        {
            Ok(parsed) => parsed,
            Err(err) => {
                let old_version = inner.version.load(Ordering::SeqCst);
                let result = ReloadResult::failed(
                    ReloadMetadata {
                        version: old_version + 1,
                        old_version,
                        hash: snapshot_hash.clone(),
                        old_hash: last_hash.clone(),
                        namespace: options.namespace.clone(),
                        app: options.app.clone(),
                        key: options.key.clone(),
                        source: source.clone(),
                    },
                    err.to_string(),
                );

                {
                    let mut status = inner.observation.write().await;
                    status.last_error = Some("reload_rejected".into());
                    status.updated_at_millis = current_millis();
                }
                notify_reload_listeners(
                    inner.reload_listeners.read().await.clone(),
                    result.clone(),
                    options.listener_timeout,
                    &source,
                )
                .await;
                warn!(
                    source = %source,
                    hash = %result.hash,
                    error = %result.error.clone().unwrap_or_default(),
                    "parse config center value failed, keep old config"
                );

                last_failed_hash = Some(snapshot_hash);
                continue;
            }
        };
        last_failed_hash = None;

        let old_version = inner.version.load(Ordering::SeqCst);
        let next_version = old_version + 1;
        let old_hash = last_hash.clone();
        let diff = config_diff(&last_snapshot, &snapshot, options.format);
        let section_signatures = config_section_signatures(&snapshot, options.format);

        {
            let mut current = inner.value.write().await;
            let mut status = inner.observation.write().await;
            *current = parsed.clone();
            inner.version.store(next_version, Ordering::SeqCst);
            status.last_revision = i64::try_from(next_version).ok();
            status.last_error = None;
            status.updated_at_millis = current_millis();
            last_hash = snapshot_hash.clone();
            last_snapshot = snapshot.clone();
        }

        let result = ReloadResult::success(
            ReloadMetadata {
                version: next_version,
                old_version,
                hash: last_hash.clone(),
                old_hash,
                namespace: options.namespace.clone(),
                app: options.app.clone(),
                key: options.key.clone(),
                source: source.clone(),
            },
            parsed.clone(),
            diff,
            section_signatures,
        );

        if result.changed {
            notify_config_listeners(
                inner.listeners.read().await.clone(),
                parsed.clone(),
                options.listener_timeout,
                &source,
            )
            .await;
        }

        notify_reload_listeners(
            inner.reload_listeners.read().await.clone(),
            result.clone(),
            options.listener_timeout,
            &source,
        )
        .await;

        let changed_paths = result
            .diff
            .iter()
            .map(|entry| entry.path.as_str())
            .collect::<Vec<_>>()
            .join(",");
        tracing::info!(
            source = %source,
            version = result.version,
            old_version = result.old_version,
            hash = %result.hash,
            changed = result.changed,
            changed_paths = %changed_paths,
            success = result.success,
            "config center reload applied"
        );
    }
}

async fn notify_config_listeners<T>(
    listeners: Vec<Listener<T>>,
    config: T,
    timeout: Duration,
    source: &str,
) where
    T: Clone + Send + 'static,
{
    let mut tasks = listeners
        .into_iter()
        .enumerate()
        .map(|(index, listener)| {
            let config = config.clone();
            let (sender, receiver) = tokio::sync::oneshot::channel();
            std::thread::spawn(move || {
                let result = catch_unwind(AssertUnwindSafe(|| listener(&config)))
                    .map(|_| index)
                    .map_err(|_| ());
                let _ = sender.send(result);
            });
            tokio::spawn(async move {
                (
                    index,
                    time::timeout(timeout.max(Duration::from_millis(1)), receiver).await,
                )
            })
        })
        .collect::<Vec<_>>();

    for task in tasks.drain(..) {
        match task.await {
            Ok((_, Ok(Ok(_)))) => {}
            Ok((_, Ok(Err(_)))) => {
                warn!(source, "config center config listener panicked");
            }
            Ok((_, Err(_))) => {
                warn!(source, "config center config listener channel closed");
            }
            Err(_) => {
                warn!(
                    source,
                    timeout_ms = timeout.as_millis(),
                    "config center config listener timed out"
                );
            }
        }
    }
}

async fn notify_reload_listeners<T>(
    listeners: Vec<ReloadListener<T>>,
    result: ReloadResult<T>,
    timeout: Duration,
    source: &str,
) where
    T: Clone + Send + 'static,
{
    let mut tasks = listeners
        .into_iter()
        .enumerate()
        .map(|(index, listener)| {
            let result = result.clone();
            let (sender, receiver) = tokio::sync::oneshot::channel();
            std::thread::spawn(move || {
                let outcome = catch_unwind(AssertUnwindSafe(|| listener(&result)))
                    .map(|_| index)
                    .map_err(|_| ());
                let _ = sender.send(outcome);
            });
            tokio::spawn(async move {
                (
                    index,
                    time::timeout(timeout.max(Duration::from_millis(1)), receiver).await,
                )
            })
        })
        .collect::<Vec<_>>();

    for task in tasks.drain(..) {
        match task.await {
            Ok((_, Ok(Ok(_)))) => {}
            Ok((_, Ok(Err(_)))) => {
                warn!(source, "config center reload listener panicked");
            }
            Ok((_, Err(_))) => {
                warn!(source, "config center reload listener channel closed");
            }
            Err(_) => {
                warn!(
                    source,
                    timeout_ms = timeout.as_millis(),
                    "config center reload listener timed out"
                );
            }
        }
    }
}

async fn load_once<T, S>(subscriber: &S, format: ConfigFormat) -> Result<(T, String)>
where
    T: DeserializeOwned + Send + 'static,
    S: Subscriber + ?Sized,
{
    let raw = subscriber.value().await?;
    let value = parse_config(&raw, format)?;
    Ok((value, raw))
}

fn parse_config<T>(raw: &str, format: ConfigFormat) -> Result<T>
where
    T: DeserializeOwned + 'static,
{
    let value = parse_config_value(raw, format)?;
    crate::deserialize_config_value(value).map_err(Into::into)
}

fn snapshot_hash(raw: &str) -> String {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    raw.hash(&mut hasher);
    hasher.finish().to_string()
}

pub fn config_diff(old_raw: &str, new_raw: &str, format: ConfigFormat) -> Vec<ConfigDiffEntry> {
    let Ok(old_value) = parse_config_value(old_raw, format) else {
        return Vec::new();
    };
    let Ok(new_value) = parse_config_value(new_raw, format) else {
        return Vec::new();
    };
    let mut diff = Vec::new();
    collect_config_diff("", &old_value, &new_value, &mut diff);
    diff
}

pub fn config_section_signatures(raw: &str, format: ConfigFormat) -> Vec<ConfigSectionSignature> {
    let Ok(value) = parse_config_value(raw, format) else {
        return Vec::new();
    };
    match value {
        Value::Object(map) => {
            let mut sections = map
                .into_iter()
                .map(|(section, value)| ConfigSectionSignature {
                    section,
                    hash: stable_config_hash(&value),
                })
                .collect::<Vec<_>>();
            sections.sort_by(|left, right| left.section.cmp(&right.section));
            sections
        }
        other => vec![ConfigSectionSignature {
            section: "root".to_string(),
            hash: stable_config_hash(&other),
        }],
    }
}

fn parse_config_value(raw: &str, format: ConfigFormat) -> Result<Value> {
    config::Config::builder()
        .add_source(config::File::from_str(raw, format.as_file_format()))
        .build()?
        .try_deserialize::<Value>()
        .map_err(Into::into)
}

fn collect_config_diff(
    path: &str,
    old_value: &Value,
    new_value: &Value,
    diff: &mut Vec<ConfigDiffEntry>,
) {
    match (old_value, new_value) {
        (Value::Object(old), Value::Object(new)) => {
            let mut keys = old.keys().chain(new.keys()).collect::<Vec<_>>();
            keys.sort();
            keys.dedup();
            for key in keys {
                let child_path = join_config_path(path, key);
                match (old.get(key), new.get(key)) {
                    (Some(old_child), Some(new_child)) => {
                        collect_config_diff(&child_path, old_child, new_child, diff);
                    }
                    (None, Some(new_child)) => diff.push(ConfigDiffEntry {
                        path: child_path,
                        kind: ConfigDiffKind::Added,
                        old: None,
                        new: Some(config_value_summary(new_child)),
                    }),
                    (Some(old_child), None) => diff.push(ConfigDiffEntry {
                        path: child_path,
                        kind: ConfigDiffKind::Removed,
                        old: Some(config_value_summary(old_child)),
                        new: None,
                    }),
                    (None, None) => {}
                }
            }
        }
        _ if old_value != new_value => diff.push(ConfigDiffEntry {
            path: if path.is_empty() {
                "$".to_string()
            } else {
                path.to_string()
            },
            kind: ConfigDiffKind::Changed,
            old: Some(config_value_summary(old_value)),
            new: Some(config_value_summary(new_value)),
        }),
        _ => {}
    }
}

fn join_config_path(parent: &str, key: &str) -> String {
    if parent.is_empty() {
        key.to_string()
    } else {
        format!("{parent}.{key}")
    }
}

fn config_section(path: &str) -> &str {
    if path.is_empty() || path == "$" {
        return "root";
    }
    path.split('.').next().unwrap_or("root")
}

fn stable_config_hash(value: &Value) -> String {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    stable_config_value(value).hash(&mut hasher);
    hasher.finish().to_string()
}

fn stable_config_value(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(value) => format!("bool:{value}"),
        Value::Number(value) => format!("number:{value}"),
        Value::String(value) => format!("string:{value}"),
        Value::Array(items) => {
            let inner = items
                .iter()
                .map(stable_config_value)
                .collect::<Vec<_>>()
                .join(",");
            format!("array:[{inner}]")
        }
        Value::Object(map) => {
            let mut entries = map
                .iter()
                .map(|(key, value)| format!("{key}:{}", stable_config_value(value)))
                .collect::<Vec<_>>();
            entries.sort();
            format!("object:{{{}}}", entries.join(","))
        }
    }
}

fn config_value_summary(value: &Value) -> String {
    match value {
        Value::Null => "null".to_string(),
        Value::Bool(value) => value.to_string(),
        Value::Number(value) => value.to_string(),
        Value::String(value) => value.clone(),
        Value::Array(value) => format!("[{} items]", value.len()),
        Value::Object(value) => format!("{{{} keys}}", value.len()),
    }
}

fn current_millis() -> u64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(elapsed) => elapsed.as_millis() as u64,
        Err(_) => 0,
    }
}

struct EtcdSnapshot {
    value: Option<String>,
    revision: i64,
}

async fn fetch_etcd_key(
    client: &reqwest::Client,
    endpoint: &str,
    key: &str,
) -> Result<EtcdSnapshot> {
    let body = json!({
        "key": STANDARD.encode(key),
    });
    let endpoint = normalize_endpoint(endpoint);
    let response: EtcdRangeResponse = client
        .post(format!("{}/v3/kv/range", endpoint))
        .json(&body)
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    let first = response.kvs.into_iter().next();
    let revision = response
        .header
        .and_then(|header| header.revision)
        .or_else(|| first.as_ref().and_then(|row| row.mod_revision.clone()))
        .and_then(|revision| revision.parse().ok())
        .filter(|revision| *revision > 0)
        .ok_or_else(|| anyhow!("Etcd range response has no valid revision"))?;
    let value = first
        .map(|row| -> Result<String> {
            let decoded = STANDARD.decode(row.value)?;
            Ok(String::from_utf8(decoded)?)
        })
        .transpose()?;
    Ok(EtcdSnapshot { value, revision })
}

fn with_proxy_diagnostic(err: anyhow::Error, endpoint: &str) -> anyhow::Error {
    if let Some(hint) = crate::http_proxy_environment_diagnostic(endpoint) {
        anyhow!("{err}; {hint}")
    } else {
        err
    }
}

async fn stream_etcd_watch(
    client: &reqwest::Client,
    endpoint: &str,
    key: &str,
    tx: &mpsc::UnboundedSender<String>,
    last_revision: &AtomicI64,
) -> Result<()> {
    let mut create_request = serde_json::Map::new();
    create_request.insert("key".to_string(), json!(STANDARD.encode(key)));
    let revision = last_revision.load(Ordering::SeqCst);
    if revision > 0 {
        create_request.insert("start_revision".to_string(), json!(revision + 1));
    }
    let body = json!({
        "create_request": create_request,
    });
    let response = client
        .post(format!("{}/v3/watch", normalize_endpoint(endpoint)))
        .json(&body)
        .send()
        .await
        .map_err(|err| with_proxy_diagnostic(err.into(), endpoint))?
        .error_for_status()?;
    let mut stream = response.bytes_stream();
    let mut buffer = Vec::new();

    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        buffer.extend_from_slice(&chunk);
        let mut frames =
            serde_json::Deserializer::from_slice(&buffer).into_iter::<EtcdWatchResponse>();
        for frame in frames.by_ref() {
            let frame = match frame {
                Ok(frame) => frame,
                Err(error) if error.is_eof() => break,
                Err(error) => return Err(error.into()),
            };
            for update in decode_etcd_watch(frame)? {
                if let Some(value) = update.value {
                    if tx.send(value).is_err() {
                        return Ok(());
                    }
                }
                if let Some(revision) = update.revision {
                    last_revision.fetch_max(revision, Ordering::SeqCst);
                }
            }
        }
        let consumed = frames.byte_offset();
        buffer.drain(..consumed);
    }

    Err(anyhow!("etcd watch stream ended"))
}

#[cfg(test)]
fn etcd_watch_values(raw: &str) -> Result<Vec<String>> {
    Ok(decode_etcd_watch(serde_json::from_str(raw)?)?
        .into_iter()
        .filter_map(|update| update.value)
        .collect())
}

#[derive(Debug)]
struct EtcdWatchCompacted;

impl std::fmt::Display for EtcdWatchCompacted {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("Etcd watch history was compacted")
    }
}

impl std::error::Error for EtcdWatchCompacted {}

fn decode_etcd_watch(response: EtcdWatchResponse) -> Result<Vec<EtcdWatchUpdate>> {
    let mut updates = Vec::new();
    let Some(result) = response.result else {
        return Ok(updates);
    };
    if result
        .compact_revision
        .as_deref()
        .and_then(|revision| revision.parse::<i64>().ok())
        .is_some_and(|revision| revision > 0)
    {
        return Err(EtcdWatchCompacted.into());
    }
    if result.canceled {
        return Err(anyhow!("Etcd watch canceled"));
    }
    let header_revision = result
        .header
        .as_ref()
        .and_then(|header| header.revision.as_deref())
        .and_then(|revision| revision.parse::<i64>().ok());
    for event in result.events {
        if let Some(kv) = event.kv {
            let revision = kv
                .mod_revision
                .as_deref()
                .and_then(|revision| revision.parse::<i64>().ok())
                .or(header_revision);
            let value = if kv.value.is_empty() {
                None
            } else {
                let decoded = STANDARD
                    .decode(kv.value)
                    .map_err(|err| anyhow!("decode etcd watch value failed: {err}"))?;
                Some(
                    String::from_utf8(decoded)
                        .map_err(|err| anyhow!("config watch value is not utf-8: {err}"))?,
                )
            };
            updates.push(EtcdWatchUpdate { value, revision });
        } else if let Some(revision) = header_revision {
            updates.push(EtcdWatchUpdate {
                value: None,
                revision: Some(revision),
            });
        }
    }
    Ok(updates)
}

fn normalize_endpoint(endpoint: &str) -> String {
    let endpoint = endpoint.trim().trim_end_matches('/');
    if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        endpoint.to_string()
    } else {
        format!("http://{endpoint}")
    }
}

fn config_center_endpoints(configured: &[String], default: &str) -> Vec<String> {
    if configured.is_empty() {
        vec![default.to_string()]
    } else {
        configured
            .iter()
            .map(|endpoint| normalize_endpoint(endpoint))
            .collect()
    }
}

#[derive(Debug, Deserialize)]
struct EtcdRangeResponse {
    header: Option<EtcdWatchHeader>,
    #[serde(default)]
    kvs: Vec<EtcdKv>,
}

#[derive(Debug, Deserialize)]
struct EtcdKv {
    #[serde(default)]
    value: String,
    #[serde(default)]
    mod_revision: Option<String>,
}

#[derive(Debug, Deserialize)]
struct EtcdWatchResponse {
    #[serde(default)]
    result: Option<EtcdWatchResult>,
}

#[derive(Debug, Deserialize)]
struct EtcdWatchResult {
    #[serde(default)]
    header: Option<EtcdWatchHeader>,
    #[serde(default)]
    events: Vec<EtcdWatchEvent>,
    #[serde(default)]
    canceled: bool,
    compact_revision: Option<String>,
}

#[derive(Debug, Deserialize)]
struct EtcdWatchHeader {
    #[serde(default)]
    revision: Option<String>,
}

#[derive(Debug, Deserialize)]
struct EtcdWatchEvent {
    #[serde(default)]
    kv: Option<EtcdKv>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct EtcdWatchUpdate {
    value: Option<String>,
    revision: Option<i64>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc as StdArc,
    };

    #[test]
    fn parses_config_format_names() {
        assert!(matches!(
            " json ".parse::<ConfigFormat>(),
            Ok(ConfigFormat::Json)
        ));
        assert!(matches!(
            "YML".parse::<ConfigFormat>(),
            Ok(ConfigFormat::Yaml)
        ));
        assert!(matches!(
            "toml".parse::<ConfigFormat>(),
            Ok(ConfigFormat::Toml)
        ));
        assert!("ini".parse::<ConfigFormat>().is_err());
    }

    #[test]
    fn production_config_center_snapshots_reject_unknown_service_fields() {
        let error = parse_config::<crate::ServiceConfig>(
            "name: demo\nprofile: production\ngovernance:\n  timout_ms: 100\n",
            ConfigFormat::Yaml,
        )
        .expect_err("reject unknown production config field");
        assert!(error.to_string().contains("governance.timout_ms"));
    }

    #[tokio::test]
    async fn validated_config_center_rejects_invalid_initial_service_config() {
        let path = std::env::temp_dir().join(format!(
            "roze-config-center-validation-{}.yaml",
            current_millis()
        ));
        std::fs::write(
            &path,
            "name: demo\nprofile: production\ngovernance:\n  timeout_ms: 0\n",
        )
        .expect("write config");
        let options = ConfigCenterConfig {
            format: ConfigFormat::Yaml,
            ..Default::default()
        };
        let error = ConfigCenter::<crate::ServiceConfig>::new_with_validator(
            FileConfigSubscriber::new(&path),
            options,
            crate::ServiceConfig::validate,
        )
        .await
        .err()
        .expect("reject invalid initial config");
        assert!(error
            .to_string()
            .contains("governance.timeout_ms must be positive"));
        let _ = std::fs::remove_file(path);
    }

    #[tokio::test]
    async fn dropping_last_config_center_handle_cancels_polling_and_watch() {
        #[derive(Clone, Deserialize)]
        struct TestConfig {
            value: u32,
        }

        struct TestSubscriber {
            watch: Option<std::sync::Mutex<Option<mpsc::UnboundedReceiver<String>>>>,
        }

        impl Subscriber for TestSubscriber {
            fn value(&self) -> Pin<Box<dyn Future<Output = Result<String>> + Send + '_>> {
                Box::pin(async { Ok(r#"{"value":1}"#.to_owned()) })
            }

            fn supports_watch(&self) -> bool {
                self.watch.is_some()
            }

            fn watch(
                &self,
            ) -> Pin<Box<dyn Future<Output = Result<mpsc::UnboundedReceiver<String>>> + Send + '_>>
            {
                Box::pin(async { Ok(self.watch.as_ref().unwrap().lock().unwrap().take().unwrap()) })
            }
        }

        for native_watch in [false, true] {
            let (sender, receiver) = mpsc::unbounded_channel();
            let center = ConfigCenter::<TestConfig>::new(
                TestSubscriber {
                    watch: native_watch.then(|| std::sync::Mutex::new(Some(receiver))),
                },
                ConfigCenterConfig {
                    debounce: Duration::from_millis(20),
                    poll_interval: Duration::from_millis(10),
                    ..ConfigCenterConfig::default()
                },
            )
            .await
            .unwrap();
            let worker = center.handle.watch.abort_handle();
            assert_eq!(center.versioned_config().await.0, 0);
            let clone = center.clone();
            drop(center);

            if native_watch {
                let (reloaded, mut updates) = mpsc::unbounded_channel();
                clone
                    .add_listener(move |value| {
                        let _ = reloaded.send(value.value);
                    })
                    .await;
                sender.send("invalid-private-input".into()).unwrap();
                time::timeout(Duration::from_secs(2), async {
                    while clone.watch_status().await.last_error.is_none() {
                        time::sleep(Duration::from_millis(1)).await;
                    }
                })
                .await
                .unwrap();
                let rejected = clone.watch_status().await;
                assert_eq!(rejected.last_revision, Some(0));
                assert_eq!(rejected.last_error.as_deref(), Some("reload_rejected"));
                sender.send(r#"{"value":2}"#.to_owned()).unwrap();
                assert_eq!(
                    time::timeout(Duration::from_secs(2), updates.recv())
                        .await
                        .unwrap(),
                    Some(2)
                );
                let (version, value) = clone.versioned_config().await;
                assert_eq!((version, value.value), (1, 2));
                let status = clone.watch_status().await;
                assert_eq!(status.mode, ConfigWatchMode::NativeWatch);
                assert_eq!(status.last_revision, Some(1));
                assert_eq!(status.last_error, None);
            }
            assert!(!worker.is_finished());

            drop(clone);
            time::timeout(Duration::from_secs(2), async {
                if native_watch {
                    sender.closed().await;
                }
                while !worker.is_finished() {
                    time::sleep(Duration::from_millis(1)).await;
                }
            })
            .await
            .expect("watch worker must stop after the last handle is dropped");
        }
    }

    #[test]
    fn decodes_etcd_watch_values() {
        let value = STANDARD.encode("name: demo\n");
        let raw = serde_json::json!({
            "result": {
                "events": [
                    {
                        "type": "PUT",
                        "kv": {
                            "key": STANDARD.encode("roze/demo/config"),
                            "value": value,
                        }
                    }
                ]
            }
        });

        let values = etcd_watch_values(&raw.to_string()).expect("watch values");

        assert_eq!(values, vec!["name: demo\n"]);
    }

    #[test]
    fn etcd_compaction_requires_resynchronization() {
        let response =
            serde_json::from_str(r#"{"result":{"canceled":true,"compact_revision":"12"}}"#)
                .unwrap();
        assert!(decode_etcd_watch(response)
            .unwrap_err()
            .is::<EtcdWatchCompacted>());
    }

    async fn try_etcd_write(endpoint: &str, key: &str, value: &str) -> Result<()> {
        reqwest::Client::new()
            .post(format!("{}/v3/kv/put", endpoint.trim_end_matches('/')))
            .json(&serde_json::json!({
                "key": STANDARD.encode(key),
                "value": STANDARD.encode(value),
            }))
            .send()
            .await?
            .error_for_status()
            .map(|_| ())
            .map_err(Into::into)
    }

    async fn try_etcd_delete(endpoint: &str, key: &str) -> Result<()> {
        reqwest::Client::new()
            .post(format!(
                "{}/v3/kv/deleterange",
                endpoint.trim_end_matches('/')
            ))
            .json(&serde_json::json!({ "key": STANDARD.encode(key) }))
            .send()
            .await?
            .error_for_status()
            .map(|_| ())
            .map_err(Into::into)
    }

    #[tokio::test]
    #[ignore = "requires ROZE_TEST_ETCD_ENDPOINT, for example http://127.0.0.1:2379"]
    async fn etcd_subscriber_reads_and_watches_real_service() {
        let endpoint =
            std::env::var("ROZE_TEST_ETCD_ENDPOINT").expect("ROZE_TEST_ETCD_ENDPOINT is required");
        let key = format!(
            "/roze/reference/config-{}-{}",
            std::process::id(),
            current_millis()
        );
        try_etcd_write(&endpoint, &key, "name: v1\n")
            .await
            .expect("write initial Etcd config");

        let subscriber = EtcdSubscriber::new(vec![endpoint.clone()], key.clone());
        assert_eq!(
            subscriber.value().await.expect("read Etcd config"),
            "name: v1\n"
        );

        let mut updates = subscriber.watch().await.expect("watch Etcd config");
        tokio::time::sleep(Duration::from_millis(100)).await;
        try_etcd_write(&endpoint, &key, "name: v2\n")
            .await
            .expect("write updated Etcd config");
        let updated = tokio::time::timeout(Duration::from_secs(5), updates.recv())
            .await
            .expect("Etcd watch timeout")
            .expect("Etcd watch update");
        assert_eq!(updated, "name: v2\n");

        try_etcd_delete(&endpoint, &key)
            .await
            .expect("delete Etcd config");
    }

    #[tokio::test]
    #[ignore = "production-soak: requires ROZE_TEST_ETCD_ENDPOINT and external disconnect injection"]
    async fn production_soak_etcd_subscriber_disconnect_recovery() {
        let endpoint =
            std::env::var("ROZE_TEST_ETCD_ENDPOINT").expect("ROZE_TEST_ETCD_ENDPOINT is required");
        let seconds = std::env::var("ROZE_CONFIG_ETCD_SOAK_SECONDS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(300);
        let require_disconnect =
            std::env::var("ROZE_CONFIG_ETCD_REQUIRE_DISCONNECT").is_ok_and(|value| value == "1");
        let key = format!(
            "/roze/soak/config-{}-{}",
            std::process::id(),
            current_millis()
        );
        try_etcd_write(&endpoint, &key, "name: initial\n")
            .await
            .expect("write initial soak config");
        let subscriber = EtcdSubscriber::new(vec![endpoint.clone()], key.clone());
        let mut updates = subscriber.watch().await.expect("watch soak config");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let started = std::time::Instant::now();
        let deadline = started + Duration::from_secs(seconds);
        let mut attempts = 0_u64;
        let mut writes = 0_u64;
        let mut reads = 0_u64;
        let mut watch_updates = 0_u64;
        let mut disconnect_observations = 0_u64;
        let mut recoveries = 0_u64;
        let mut recovery_started = None;
        let mut operation_latency = roze_metrics::LatencyHistogram::new();
        let mut recovery_latency = roze_metrics::LatencyHistogram::new();

        while std::time::Instant::now() < deadline {
            attempts += 1;
            let operation_started = std::time::Instant::now();
            let raw = format!("name: v{attempts}\n");
            let write_result = tokio::time::timeout(
                Duration::from_secs(2),
                try_etcd_write(&endpoint, &key, &raw),
            )
            .await;
            if !matches!(write_result, Ok(Ok(()))) {
                disconnect_observations += 1;
                recovery_started.get_or_insert_with(std::time::Instant::now);
                tokio::time::sleep(Duration::from_millis(100)).await;
                operation_latency.observe(operation_started.elapsed());
                continue;
            }
            writes += 1;

            let read_result =
                tokio::time::timeout(Duration::from_secs(2), subscriber.value()).await;
            if matches!(read_result, Ok(Ok(ref value)) if value == &raw) {
                reads += 1;
            }

            if let Ok(Some(value)) =
                tokio::time::timeout(Duration::from_millis(500), updates.recv()).await
            {
                if value == raw {
                    watch_updates += 1;
                }
                if let Some(recovery_started) = recovery_started.take() {
                    recoveries += 1;
                    recovery_latency.observe(recovery_started.elapsed());
                }
            }
            operation_latency.observe(operation_started.elapsed());
        }

        let _ = try_etcd_delete(&endpoint, &key).await;
        let elapsed_ms = started.elapsed().as_millis().max(1);
        let operations_per_second_milli =
            u128::from(attempts).saturating_mul(1_000_000) / elapsed_ms;
        let p99_operation_us = operation_latency
            .percentile_upper_bound_micros(99)
            .expect("Etcd operation latency");
        let p99_recovery_us = recovery_latency
            .percentile_upper_bound_micros(99)
            .unwrap_or(0);
        println!(
            "roze_config_etcd_soak etcd_elapsed_ms={elapsed_ms} etcd_attempts={attempts} etcd_writes={writes} etcd_reads={reads} etcd_watch_updates={watch_updates} etcd_disconnect_observations={disconnect_observations} etcd_recoveries={recoveries} etcd_operations_per_second_milli={operations_per_second_milli} etcd_p99_operation_us={p99_operation_us} etcd_p99_recovery_us={p99_recovery_us}"
        );

        assert!(attempts > 0);
        assert!(writes > 0);
        assert!(reads > 0);
        assert!(watch_updates > 0);
        if require_disconnect {
            assert!(disconnect_observations > 0);
            assert!(recoveries > 0);
            assert!(p99_recovery_us > 0);
            assert!(
                recovery_started.is_none(),
                "Etcd did not recover before the soak ended"
            );
        }
    }

    #[test]
    fn normalizes_config_center_endpoints() {
        assert_eq!(
            config_center_endpoints(&["127.0.0.1:2379".to_string()], "http://default"),
            vec!["http://127.0.0.1:2379"]
        );
    }

    #[test]
    fn config_diff_reports_changed_added_and_removed_paths() {
        let old = r#"
name: demo
gateway:
  timeout_ms: 1000
  services:
    - name: user
removed: true
"#;
        let new = r#"
name: demo
gateway:
  timeout_ms: 2000
  services:
    - name: user
added: yes
"#;

        let diff = config_diff(old, new, ConfigFormat::Yaml);

        assert!(diff.contains(&ConfigDiffEntry {
            path: "added".to_string(),
            kind: ConfigDiffKind::Added,
            old: None,
            new: Some("yes".to_string()),
        }));
        assert!(diff.contains(&ConfigDiffEntry {
            path: "gateway.timeout_ms".to_string(),
            kind: ConfigDiffKind::Changed,
            old: Some("1000".to_string()),
            new: Some("2000".to_string()),
        }));
        assert!(diff.contains(&ConfigDiffEntry {
            path: "removed".to_string(),
            kind: ConfigDiffKind::Removed,
            old: Some("true".to_string()),
            new: None,
        }));
    }

    #[test]
    fn reload_result_groups_change_events_by_section() {
        let result = ReloadResult::success(
            ReloadMetadata {
                version: 2,
                old_version: 1,
                hash: "new".to_string(),
                old_hash: "old".to_string(),
                namespace: Some("prod".to_string()),
                app: Some("user".to_string()),
                key: Some("roze/user/config".to_string()),
                source: "etcd".to_string(),
            },
            (),
            vec![
                ConfigDiffEntry {
                    path: "gateway.timeout_ms".to_string(),
                    kind: ConfigDiffKind::Changed,
                    old: Some("1000".to_string()),
                    new: Some("2000".to_string()),
                },
                ConfigDiffEntry {
                    path: "kafka.client_id".to_string(),
                    kind: ConfigDiffKind::Changed,
                    old: Some("old-client".to_string()),
                    new: Some("new-client".to_string()),
                },
                ConfigDiffEntry {
                    path: "kafka.group_id".to_string(),
                    kind: ConfigDiffKind::Added,
                    old: None,
                    new: Some("workers".to_string()),
                },
            ],
            vec![
                ConfigSectionSignature {
                    section: "gateway".to_string(),
                    hash: "gateway-hash".to_string(),
                },
                ConfigSectionSignature {
                    section: "kafka".to_string(),
                    hash: "kafka-hash".to_string(),
                },
            ],
        );

        let events = result.change_events();

        assert_eq!(events.len(), 2);
        assert_eq!(events[0].section, "gateway");
        assert_eq!(events[0].paths, vec!["gateway.timeout_ms"]);
        assert_eq!(events[0].section_hash.as_deref(), Some("gateway-hash"));
        assert_eq!(events[1].section, "kafka");
        assert_eq!(events[1].paths, vec!["kafka.client_id", "kafka.group_id"]);
        assert_eq!(events[1].section_hash.as_deref(), Some("kafka-hash"));
        assert!(events.iter().all(|event| event.changed && event.success));
    }

    #[test]
    fn section_signatures_are_stable_and_section_scoped() {
        let first = r#"
name: demo
kafka:
  brokers: ["127.0.0.1:9092"]
  client_id: worker
gateway:
  timeout_ms: 1000
"#;
        let reordered = r#"
gateway:
  timeout_ms: 1000
kafka:
  client_id: worker
  brokers: ["127.0.0.1:9092"]
name: demo
"#;
        let changed = r#"
name: demo
kafka:
  brokers: ["127.0.0.1:9093"]
  client_id: worker
gateway:
  timeout_ms: 1000
"#;

        let first_signatures = config_section_signatures(first, ConfigFormat::Yaml);
        let reordered_signatures = config_section_signatures(reordered, ConfigFormat::Yaml);
        let changed_signatures = config_section_signatures(changed, ConfigFormat::Yaml);

        assert_eq!(first_signatures, reordered_signatures);
        assert_ne!(
            section_hash(&first_signatures, "kafka"),
            section_hash(&changed_signatures, "kafka")
        );
        assert_eq!(
            section_hash(&first_signatures, "gateway"),
            section_hash(&changed_signatures, "gateway")
        );
    }

    #[test]
    fn failed_reload_result_emits_failure_change_event() {
        let result = ReloadResult::<()>::failed(
            ReloadMetadata {
                version: 2,
                old_version: 1,
                hash: "bad".to_string(),
                old_hash: "old".to_string(),
                namespace: None,
                app: None,
                key: None,
                source: "file".to_string(),
            },
            "parse failed",
        );

        let events = result.change_events();

        assert_eq!(events.len(), 1);
        assert_eq!(events[0].section, "*");
        assert!(!events[0].success);
        assert_eq!(events[0].error.as_deref(), Some("parse failed"));
    }

    #[tokio::test]
    async fn config_listener_timeout_does_not_block_following_listeners() {
        let hits = StdArc::new(AtomicUsize::new(0));
        let slow: Listener<()> = Arc::new(|_| {
            std::thread::sleep(Duration::from_millis(500));
        });
        let fast_hits = hits.clone();
        let fast: Listener<()> = Arc::new(move |_| {
            fast_hits.fetch_add(1, Ordering::SeqCst);
        });

        notify_config_listeners(vec![slow, fast], (), Duration::from_millis(100), "test").await;

        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn reload_listener_panic_does_not_block_following_listeners() {
        let hits = StdArc::new(AtomicUsize::new(0));
        let panicking: ReloadListener<()> = Arc::new(|_| panic!("listener panic"));
        let fast_hits = hits.clone();
        let fast: ReloadListener<()> = Arc::new(move |_| {
            fast_hits.fetch_add(1, Ordering::SeqCst);
        });
        let result = ReloadResult::success(
            ReloadMetadata {
                version: 2,
                old_version: 1,
                hash: "new".to_string(),
                old_hash: "old".to_string(),
                namespace: None,
                app: None,
                key: None,
                source: "test".to_string(),
            },
            (),
            Vec::new(),
            Vec::new(),
        );

        notify_reload_listeners(
            vec![panicking, fast],
            result,
            Duration::from_millis(100),
            "test",
        )
        .await;

        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn config_admin_publish_validates_permissions_and_payload() {
        let mut store = test_admin_store(ConfigFormat::Yaml, "name: demo\n");
        let reader = ConfigPrincipal::new("reader", [ConfigPermission::Read]);
        let writer = ConfigPrincipal::new(
            "writer",
            [
                ConfigPermission::Read,
                ConfigPermission::Write,
                ConfigPermission::Audit,
            ],
        );

        let denied = store.publish(
            signed_request(reader, "should fail", "name: denied\n"),
            "name: denied\n",
            ConfigAdminMetadata::default(),
        );
        assert!(denied
            .expect_err("reader cannot publish")
            .to_string()
            .contains("lacks Write permission"));

        let invalid = store.publish(
            signed_request(writer.clone(), "invalid yaml", "name: [broken\n"),
            "name: [broken\n",
            ConfigAdminMetadata::default(),
        );
        assert!(invalid
            .expect_err("invalid payload is rejected")
            .to_string()
            .contains("config validation failed"));
        assert_eq!(store.current(&writer).expect("current").raw, "name: demo\n");

        let published = store
            .publish(
                signed_request(writer.clone(), "roll forward", "name: next\n"),
                "name: next\n",
                ConfigAdminMetadata {
                    source: "admin".to_string(),
                    namespace: Some("prod".to_string()),
                    app: Some("user".to_string()),
                    key: Some("roze/user/config".to_string()),
                },
            )
            .expect("publish valid config");

        assert_eq!(published.version, 2);
        assert_eq!(published.namespace.as_deref(), Some("prod"));
        let audit = store.audit_log(&writer).expect("audit");
        assert!(audit
            .iter()
            .any(|record| record.action == ConfigAuditAction::Publish
                && record.result == ConfigAuditResult::Denied));
        assert!(audit
            .iter()
            .any(|record| record.action == ConfigAuditAction::Publish
                && record.result == ConfigAuditResult::Rejected));
        assert!(
            audit
                .iter()
                .any(|record| record.version == Some(2)
                    && record.result == ConfigAuditResult::Allowed)
        );
    }

    #[test]
    fn config_admin_rolls_back_and_exposes_watch_status_with_permissions() {
        let mut store = test_admin_store(ConfigFormat::Yaml, "name: v1\n");
        let operator = ConfigPrincipal::new(
            "operator",
            [
                ConfigPermission::Read,
                ConfigPermission::Write,
                ConfigPermission::Rollback,
                ConfigPermission::WatchStatus,
            ],
        );
        let reader = ConfigPrincipal::new("reader", [ConfigPermission::Read]);

        store
            .publish(
                signed_request(operator.clone(), "v2", "name: v2\n"),
                "name: v2\n",
                ConfigAdminMetadata::default(),
            )
            .expect("publish v2");
        assert_eq!(store.current(&operator).expect("current").version, 2);

        let rolled_back = store
            .rollback(
                signed_request(operator.clone(), "bad rollout", "name: v1\n"),
                1,
            )
            .expect("rollback");
        assert_eq!(rolled_back.version, 1);
        assert_eq!(rolled_back.raw, "name: v1\n");

        store.set_watch_status(ConfigWatchStatus {
            mode: ConfigWatchMode::Polling,
            source: "etcd".to_string(),
            last_revision: Some(42),
            last_error: Some("native watch unavailable".to_string()),
            updated_at_millis: 7,
        });
        assert!(store.watch_status(&reader).is_err());
        let status = store.watch_status(&operator).expect("watch status");
        assert_eq!(status.mode, ConfigWatchMode::Polling);
        assert_eq!(status.last_revision, Some(42));
    }

    #[test]
    fn config_admin_requires_signature_and_explicitly_promotes_staged_versions() {
        let mut store = test_admin_store(ConfigFormat::Yaml, "name: v1\n");
        let operator = ConfigPrincipal::new(
            "operator",
            [ConfigPermission::Read, ConfigPermission::Write],
        );
        let mut request = signed_request(operator.clone(), "canary", "name: v2\n");
        request.rollout_percent = 10;
        let staged = store
            .publish(request, "name: v2\n", ConfigAdminMetadata::default())
            .expect("stage config");
        assert_eq!(staged.rollout_state, ConfigRolloutState::Staged);
        assert_eq!(store.current(&operator).expect("current").version, 1);

        let promoted = store
            .promote(
                signed_request(operator.clone(), "promote", "name: v2\n"),
                staged.version,
            )
            .expect("promote staged config");
        assert_eq!(promoted.rollout_state, ConfigRolloutState::Active);
        assert_eq!(store.current(&operator).expect("current").version, 2);

        let mut invalid = signed_request(operator, "tampered", "name: v3\n");
        invalid.signature.value.push('0');
        assert!(store
            .publish(invalid, "name: v3\n", ConfigAdminMetadata::default())
            .expect_err("tampered signature must fail")
            .to_string()
            .contains("signature verification failed"));
    }

    #[test]
    fn config_admin_snapshot_round_trips_versions_and_audit() {
        let root = std::env::temp_dir().join(format!(
            "roze-config-admin-snapshot-{}-{}",
            std::process::id(),
            current_millis()
        ));
        let snapshot = root.join("admin.json");
        let mut store = test_admin_store(ConfigFormat::Yaml, "name: v1\n");
        let operator = ConfigPrincipal::new(
            "operator",
            [
                ConfigPermission::Read,
                ConfigPermission::Write,
                ConfigPermission::Audit,
            ],
        );
        store
            .publish(
                signed_request(operator.clone(), "v2", "name: v2\n"),
                "name: v2\n",
                ConfigAdminMetadata::default(),
            )
            .expect("publish v2");
        store.save_to_path(&snapshot).expect("save snapshot");

        let mut loaded = ConfigCenterAdminStore::load_from_path(&snapshot, test_signing_policy())
            .expect("load snapshot");
        assert_eq!(loaded.versions().len(), 2);
        assert_eq!(loaded.current(&operator).expect("current").version, 2);
        let audit = loaded.audit_log(&operator).expect("audit");
        assert!(
            audit
                .iter()
                .any(|record| record.action == ConfigAuditAction::Publish
                    && record.version == Some(2))
        );

        loaded
            .publish(
                signed_request(operator, "v3", "name: v3\n"),
                "name: v3\n",
                ConfigAdminMetadata::default(),
            )
            .expect("publish v3");
        assert!(loaded
            .audit
            .windows(2)
            .all(|window| window[0].id < window[1].id));

        std::fs::remove_dir_all(root).expect("remove temp root");
    }

    #[test]
    #[ignore = "production-soak: set ROZE_CONFIG_CENTER_SOAK_SECONDS/ROZE_CONFIG_CENTER_SOAK_UPDATES for long runs"]
    fn production_soak_admin_store_validation_rollback_and_snapshot() {
        let seconds = std::env::var("ROZE_CONFIG_CENTER_SOAK_SECONDS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(5);
        let max_updates = std::env::var("ROZE_CONFIG_CENTER_SOAK_UPDATES")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .unwrap_or(1_000);
        let root = std::env::temp_dir().join(format!(
            "roze-config-center-soak-{}-{}",
            std::process::id(),
            current_millis()
        ));
        let snapshot = root.join("admin.json");
        let operator = ConfigPrincipal::new(
            "operator",
            [
                ConfigPermission::Read,
                ConfigPermission::Write,
                ConfigPermission::Rollback,
                ConfigPermission::Audit,
                ConfigPermission::WatchStatus,
            ],
        );
        let mut store = test_admin_store(
            ConfigFormat::Yaml,
            "name: v0\ngateway:\n  timeout_ms: 1000\n",
        );
        let started = std::time::Instant::now();
        let deadline = started + std::time::Duration::from_secs(seconds);
        let mut accepted = 0u64;
        let mut rejected = 0u64;
        let mut rollbacks = 0u64;
        let mut update_latency = roze_metrics::LatencyHistogram::new();
        let mut rollback_latency = roze_metrics::LatencyHistogram::new();

        while std::time::Instant::now() < deadline && accepted < max_updates {
            let update_started = std::time::Instant::now();
            let update = accepted + 1;
            let raw = format!(
                "name: v{update}\ngateway:\n  timeout_ms: {}\n",
                1000 + update
            );
            store
                .publish(
                    signed_request(operator.clone(), format!("soak update {update}"), &raw),
                    raw,
                    ConfigAdminMetadata::default(),
                )
                .expect("publish valid config");
            accepted += 1;

            if update == 1 || update.is_multiple_of(17) {
                let invalid = store.publish(
                    signed_request(operator.clone(), "invalid payload", "name: [broken\n"),
                    "name: [broken\n",
                    ConfigAdminMetadata::default(),
                );
                assert!(invalid.is_err());
                rejected += 1;
            }

            if update == 1 || update.is_multiple_of(29) {
                let rollback_started = std::time::Instant::now();
                store
                    .rollback(
                        signed_request(
                            operator.clone(),
                            "soak rollback",
                            "name: v0\ngateway:\n  timeout_ms: 1000\n",
                        ),
                        1,
                    )
                    .expect("rollback");
                rollback_latency.observe(rollback_started.elapsed());
                rollbacks += 1;
            }

            store.set_watch_status(ConfigWatchStatus {
                mode: ConfigWatchMode::Polling,
                source: "soak".to_string(),
                last_revision: Some(update as i64),
                last_error: None,
                updated_at_millis: current_millis(),
            });
            store.save_to_path(&snapshot).expect("save snapshot");
            store = ConfigCenterAdminStore::load_from_path(&snapshot, test_signing_policy())
                .expect("load snapshot");
            let status = store.watch_status(&operator).expect("watch status");
            assert_eq!(status.last_revision, Some(update as i64));
            update_latency.observe(update_started.elapsed());
        }

        let audit = store.audit_log(&operator).expect("audit");
        let elapsed_ms = started.elapsed().as_millis().max(1);
        let updates_per_second_milli = u128::from(accepted).saturating_mul(1_000_000) / elapsed_ms;
        let p50_update_us = update_latency
            .percentile_upper_bound_micros(50)
            .expect("update latency");
        let p95_update_us = update_latency
            .percentile_upper_bound_micros(95)
            .expect("update latency");
        let p99_update_us = update_latency
            .percentile_upper_bound_micros(99)
            .expect("update latency");
        let p99_rollback_us = rollback_latency
            .percentile_upper_bound_micros(99)
            .expect("rollback latency");
        println!(
            "roze_config_center_soak elapsed_ms={elapsed_ms} accepted={accepted} rejected={rejected} rollbacks={rollbacks} updates_per_second_milli={updates_per_second_milli} p50_update_us={p50_update_us} p95_update_us={p95_update_us} p99_update_us={p99_update_us} p99_rollback_us={p99_rollback_us} versions={} audit_records={}",
            store.versions().len(),
            audit.len()
        );
        assert!(accepted > 0, "soak must publish at least one valid update");
        assert_eq!(update_latency.count(), accepted);
        assert_eq!(rollback_latency.count(), rollbacks);
        assert!(audit
            .iter()
            .any(|record| record.result == ConfigAuditResult::Allowed));
        if rejected > 0 {
            assert!(audit
                .iter()
                .any(|record| record.result == ConfigAuditResult::Rejected));
        }

        std::fs::remove_dir_all(root).expect("remove temp root");
    }

    fn section_hash(signatures: &[ConfigSectionSignature], section: &str) -> Option<String> {
        signatures
            .iter()
            .find(|signature| signature.section == section)
            .map(|signature| signature.hash.clone())
    }

    fn test_signing_policy() -> ConfigSigningPolicy {
        ConfigSigningPolicy {
            trusted_keys: BTreeMap::from([("test".to_string(), "test-secret".to_string())]),
        }
    }

    fn signed_request(
        actor: ConfigPrincipal,
        reason: impl Into<String>,
        raw: &str,
    ) -> ConfigChangeRequest {
        ConfigChangeRequest {
            actor,
            reason: Some(reason.into()),
            signature: test_signing_policy()
                .sign("test", raw)
                .expect("sign config"),
            rollout_percent: 100,
        }
    }

    fn test_admin_store(format: ConfigFormat, raw: &str) -> ConfigCenterAdminStore {
        let signing = test_signing_policy();
        let signature = signing.sign("test", raw).expect("sign initial config");
        ConfigCenterAdminStore::new(
            format,
            raw,
            ConfigAdminMetadata::default(),
            "system",
            signing,
            signature,
        )
        .expect("create store")
    }
}
