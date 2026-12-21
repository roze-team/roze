//! Optional read-only deployment checks. Reports never include probe payloads or secrets.
use super::DoctorCheck;
use serde_json::Value;
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

#[derive(clap::Args, Debug, Default)]
pub(super) struct Options {
    /// Required JSON pointers relative to application, e.g. /catalog_reads/path.
    #[arg(long, requires = "config")]
    require_application: Vec<String>,
    /// JSON export of roze_config::ConfigWatchStatus.
    #[arg(long)]
    watch_status: Option<PathBuf>,
    /// Maximum age of the watch observation in seconds.
    #[arg(long, requires = "watch_status")]
    watch_max_age: Option<u64>,
    /// Check REGISTRATION_SNAPSHOT in the current environment for this organization.
    #[arg(long)]
    registration_org: Option<u64>,
    /// Inspect registration_defaults in the staged funding catalog for this organization.
    #[arg(long, requires = "registration_org")]
    registration_catalog: Option<PathBuf>,
    /// Read-only HTTP(S) GET probe. No redirects or credentials.
    #[arg(long)]
    ready_url: Option<String>,
    /// Require a JSON pointer to equal a JSON literal, e.g. /code=0.
    #[arg(long, requires = "ready_url")]
    ready_expect: Vec<String>,
    /// Expected active manager, with both manager names supplied explicitly.
    #[arg(long, value_enum, requires_all=["unit","program"])]
    manager: Option<Manager>,
    /// System-level systemd service unit.
    #[arg(long, requires = "manager")]
    unit: Option<String>,
    /// Supervisor program name.
    #[arg(long, requires = "manager")]
    program: Option<String>,
    /// Require at least this much available Linux memory in MiB.
    #[arg(long)]
    min_memory_mib: Option<u64>,
}

#[derive(Debug, Clone, Copy, clap::ValueEnum)]
enum Manager {
    Systemd,
    Supervisor,
}

type Check = Result<String, &'static str>;

fn report(name: &str, check: Check) -> DoctorCheck {
    match check {
        Ok(detail) => DoctorCheck::ok(name, detail),
        Err(reason) => DoctorCheck::fail(name, reason),
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl Options {
    pub(super) fn checks(&self, config: Option<&Path>) -> Vec<DoctorCheck> {
        let mut rows = Vec::new();
        if let Some(path) = config.filter(|_| !self.require_application.is_empty()) {
            let loaded = roze_config::load_service_with_application::<Value>(path);
            for pointer in &self.require_application {
                let present = loaded
                    .as_ref()
                    .ok()
                    .and_then(|cfg| cfg.application.pointer(pointer))
                    .is_some_and(|value| match value {
                        Value::Null => false,
                        Value::String(s) => !s.trim().is_empty(),
                        Value::Array(a) => !a.is_empty(),
                        Value::Object(o) => !o.is_empty(),
                        _ => true,
                    });
                let check = if pointer.starts_with('/') && present {
                    Ok("configured".into())
                } else {
                    Err("missing_or_empty")
                };
                rows.push(report(&format!("application{pointer}"), check));
            }
        }
        if let Some(path) = &self.watch_status {
            rows.push(report(
                "config-watch",
                watch(path, now_ms(), self.watch_max_age),
            ));
        }
        if let Some(org) = self.registration_org {
            let path = std::env::var_os("REGISTRATION_SNAPSHOT")
                .filter(|s| !s.is_empty())
                .map(PathBuf::from);
            rows.push(report(
                "registration",
                snapshot(path.as_deref(), org, now_ms()),
            ));
            if let Some(path) = &self.registration_catalog {
                rows.push(report("catalog", catalog(path, org)));
            }
        }
        if let Some(url) = &self.ready_url {
            let check = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|_| "runtime_unavailable")
                .and_then(|rt| rt.block_on(probe(url, &self.ready_expect)));
            rows.push(report("business-ready", check));
        }
        if let (Some(manager), Some(unit), Some(program)) =
            (self.manager, &self.unit, &self.program)
        {
            rows.push(report("manager", managers(manager, unit, program)));
        }
        if let Some(min) = self.min_memory_mib {
            rows.push(report("build-memory", memory(min)));
        }
        rows
    }
}

fn watch(path: &Path, now: u64, max: Option<u64>) -> Check {
    use roze_config::{ConfigWatchMode, ConfigWatchStatus};
    let status: ConfigWatchStatus =
        serde_json::from_slice(&fs::read(path).map_err(|_| "watch_unreadable")?)
            .map_err(|_| "watch_invalid")?;
    if status.last_error.is_some() || status.mode == ConfigWatchMode::Unavailable {
        return Err("watch_unhealthy");
    }
    let age = now
        .checked_sub(status.updated_at_millis)
        .ok_or("watch_clock_skew")?;
    if max.is_some_and(|s| age > s.saturating_mul(1000)) {
        return Err("watch_stale");
    }
    Ok(format!(
        "mode={:?} revision={:?} age_ms={age}",
        status.mode, status.last_revision
    ))
}

fn catalog(path: &Path, org: u64) -> Check {
    #[derive(serde::Deserialize)]
    struct Catalog {
        org_id: u64,
        revision: u64,
        registration_defaults: Option<Defaults>,
    }
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Defaults {
        since_ms: u64,
        email_revisions: Vec<u64>,
        invite_revisions: Vec<u64>,
        #[serde(rename = "excluded")]
        _excluded: Vec<u64>,
        #[serde(default)]
        rates_only: bool,
    }
    if !path.is_file() {
        return Err("catalog_unreadable");
    }
    let file = fs::File::open(path).map_err(|_| "catalog_unreadable")?;
    let data: Catalog =
        serde_json::from_reader(std::io::BufReader::new(file)).map_err(|_| "catalog_invalid")?;
    if org == 0 || org != data.org_id {
        return Err("catalog_org_mismatch");
    }
    let defaults = data
        .registration_defaults
        .ok_or("registration_defaults_missing")?;
    if data.revision == 0
        || defaults.since_ms == 0
        || (defaults.email_revisions.is_empty() && defaults.invite_revisions.is_empty())
        || defaults.email_revisions.contains(&0)
        || defaults.invite_revisions.contains(&0)
    {
        return Err("registration_defaults_invalid");
    }
    Ok(format!(
        "revision={} rates_only={}",
        data.revision, defaults.rates_only
    ))
}

fn snapshot(path: Option<&Path>, org: u64, now: u64) -> Check {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Snapshot {
        org_id: u64,
        generated_ms: u64,
        rows: Vec<(u64, u64, u64, String)>,
    }
    let path = path.ok_or("registration_snapshot_unconfigured")?;
    if !path.is_file() {
        return Err("registration_snapshot_unreadable");
    }
    let file = fs::File::open(path).map_err(|_| "registration_snapshot_unreadable")?;
    if !file.metadata().is_ok_and(|m| m.is_file()) {
        return Err("registration_snapshot_invalid");
    }
    let data: Snapshot = serde_json::from_reader(std::io::BufReader::new(file))
        .map_err(|_| "registration_snapshot_invalid")?;
    if org == 0 || data.org_id != org {
        return Err("registration_org_mismatch");
    }
    let age = now
        .checked_sub(data.generated_ms)
        .ok_or("registration_snapshot_future")?;
    if age >= 90_000 {
        return Err("registration_snapshot_stale");
    }
    let mut last = 0;
    for (user, _, _, source) in &data.rows {
        if *user <= last || !matches!(source.as_str(), "email" | "invite") {
            return Err("registration_snapshot_invalid");
        }
        last = *user;
    }
    Ok(format!("age_ms={age} rows={}", data.rows.len()))
}

async fn probe(url: &str, expected: &[String]) -> Check {
    let url = reqwest::Url::parse(url).map_err(|_| "invalid_url")?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return Err("invalid_url");
    }
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
        .map_err(|_| "client_unavailable")?;
    let mut response = client
        .get(url)
        .send()
        .await
        .map_err(|_| "probe_unreachable")?;
    let status = response.status();
    if !status.is_success() {
        return Err(match status.as_u16() {
            503 => "http_503",
            _ => "http_not_success",
        });
    }
    if !expected.is_empty() {
        let mut bytes = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| "probe_body_error")? {
            if bytes.len() + chunk.len() > 1024 * 1024 {
                return Err("probe_body_too_large");
            }
            bytes.extend_from_slice(&chunk);
        }
        let body: Value = serde_json::from_slice(&bytes).map_err(|_| "probe_invalid_json")?;
        for condition in expected {
            let (ptr, val) = condition.split_once('=').ok_or("invalid_expectation")?;
            let want: Value = serde_json::from_str(val).map_err(|_| "invalid_expectation")?;
            if !ptr.starts_with('/') || body.pointer(ptr) != Some(&want) {
                return Err("business_not_ready");
            }
        }
    }
    Ok(format!(
        "http={} assertions={}",
        status.as_u16(),
        expected.len()
    ))
}

fn managers(manager: Manager, unit: &str, program: &str) -> Check {
    for name in [unit, program] {
        if name.is_empty()
            || name.starts_with('-')
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-.:@".contains(&b))
        {
            return Err("invalid_service_name");
        }
    }
    if !unit.ends_with(".service") {
        return Err("invalid_unit");
    }
    let system = Command::new("systemctl")
        .args(["show", "--property=ActiveState", "--value", unit])
        .output()
        .map_err(|_| "systemd_unavailable")?;
    let supervisor = Command::new("supervisorctl")
        .args(["status", program])
        .output()
        .map_err(|_| "supervisor_unavailable")?;
    if !system.status.success() || !matches!(supervisor.status.code(), Some(0 | 3)) {
        return Err("manager_query_failed");
    }
    let output = String::from_utf8_lossy(&supervisor.stdout);
    let mut parts = output.split_whitespace();
    if output.lines().count() != 1 || parts.next() != Some(program) {
        return Err("supervisor_unknown");
    }
    reconcile(
        manager,
        String::from_utf8_lossy(&system.stdout).trim(),
        parts.next().unwrap_or_default(),
    )
}

fn reconcile(manager: Manager, system: &str, supervisor: &str) -> Check {
    match (system, supervisor, manager) {
        ("active", "RUNNING", _) => Err("duplicate_instances"),
        ("active", "STOPPED" | "EXITED", Manager::Systemd) => Ok("systemd only".into()),
        ("inactive", "RUNNING", Manager::Supervisor) => Ok("supervisor only".into()),
        _ => Err("unexpected_manager_state"),
    }
}

fn memory(min: u64) -> Check {
    let info = fs::read_to_string("/proc/meminfo").map_err(|_| "memory_unknown")?;
    let mut bytes = info
        .lines()
        .find_map(|s| {
            s.strip_prefix("MemAvailable:")?
                .split_whitespace()
                .next()?
                .parse::<u64>()
                .ok()
        })
        .ok_or("memory_unknown")?
        .saturating_mul(1024);
    let root = Path::new("/sys/fs/cgroup");
    if root.join("cgroup.controllers").exists() {
        let groups = fs::read_to_string("/proc/self/cgroup").map_err(|_| "cgroup_unknown")?;
        let path = groups
            .lines()
            .find_map(|s| s.strip_prefix("0::/"))
            .ok_or("cgroup_unknown")?;
        let mut dir = root.join(path);
        while dir.starts_with(root) {
            if let Ok(limit) = fs::read_to_string(dir.join("memory.max")) {
                if limit.trim() != "max" {
                    let limit = limit.trim().parse::<u64>().map_err(|_| "cgroup_unknown")?;
                    let used = fs::read_to_string(dir.join("memory.current"))
                        .ok()
                        .and_then(|s| s.trim().parse::<u64>().ok())
                        .ok_or("cgroup_unknown")?;
                    bytes = bytes.min(limit.saturating_sub(used));
                }
            }
            dir.pop();
        }
    }
    let mib = bytes / 1048576;
    if mib < min {
        return Err("insufficient_build_memory");
    }
    Ok(format!("available_mib={mib}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{Read, Write};

    #[test]
    fn catalog_requires_rules_even_when_snapshot_exists() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut data = serde_json::json!({"org_id":3, "revision":9});
        fs::write(file.path(), data.to_string()).unwrap();
        assert_eq!(
            catalog(file.path(), 3),
            Err("registration_defaults_missing")
        );
        data["registration_defaults"] = serde_json::json!({"since_ms":1, "email_revisions":[3],
            "invite_revisions":[], "excluded":[], "rates_only":true});
        fs::write(file.path(), data.to_string()).unwrap();
        assert_eq!(
            catalog(file.path(), 3).unwrap(),
            "revision=9 rates_only=true"
        );
        assert_eq!(catalog(file.path(), 4), Err("catalog_org_mismatch"));
        data["registration_defaults"]["email_revisions"] = serde_json::json!([]);
        fs::write(file.path(), data.to_string()).unwrap();
        assert_eq!(
            catalog(file.path(), 3),
            Err("registration_defaults_invalid")
        );
    }

    #[test]
    fn registration_boundaries() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = Some(file.path());
        assert_eq!(
            snapshot(None, 3, 1),
            Err("registration_snapshot_unconfigured")
        );
        fs::write(
            file.path(),
            r#"{"org_id":3,"generated_ms":10,"rows":[[1,1,9,"email"]]}"#,
        )
        .unwrap();
        assert!(snapshot(path, 3, 90009).is_ok());
        assert_eq!(snapshot(path, 3, 90010), Err("registration_snapshot_stale"));
        assert_eq!(snapshot(path, 3, 9), Err("registration_snapshot_future"));
        assert_eq!(snapshot(path, 4, 10), Err("registration_org_mismatch"));
        fs::write(
            file.path(),
            r#"{"org_id":3,"generated_ms":10,"rows":[[1,1,9,"email"],[1,2,9,"invite"]]}"#,
        )
        .unwrap();
        assert_eq!(snapshot(path, 3, 10), Err("registration_snapshot_invalid"));
    }

    #[test]
    fn watch_age_and_errors_are_redacted() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let mut status = roze_config::ConfigWatchStatus {
            mode: roze_config::ConfigWatchMode::Polling,
            source: "private".into(),
            last_revision: Some(5),
            last_error: None,
            updated_at_millis: 1,
        };
        fs::write(file.path(), serde_json::to_vec(&status).unwrap()).unwrap();
        let info = watch(file.path(), 1001, Some(1)).unwrap();
        assert!(info.contains('5') && !info.contains("private"));
        assert_eq!(watch(file.path(), 1002, Some(1)), Err("watch_stale"));
        status.last_error = Some("secret".into());
        fs::write(file.path(), serde_json::to_vec(&status).unwrap()).unwrap();
        assert_eq!(watch(file.path(), 1, None), Err("watch_unhealthy"));
    }

    #[test]
    fn exactly_one_expected_manager() {
        assert_eq!(
            reconcile(Manager::Systemd, "active", "RUNNING"),
            Err("duplicate_instances")
        );
        assert!(reconcile(Manager::Systemd, "active", "STOPPED").is_ok());
        assert!(reconcile(Manager::Supervisor, "inactive", "RUNNING").is_ok());
        assert!(reconcile(Manager::Systemd, "inactive", "RUNNING").is_err());
        assert!(reconcile(Manager::Supervisor, "failed", "FATAL").is_err());
        assert!(managers(Manager::Supervisor, "--bad.service", "test").is_err());
    }

    #[tokio::test]
    async fn readiness_checks_business_result_and_rejects_redirects() {
        for (status, body, ok) in [
            ("200 OK", r#"{"code":0}"#, true),
            ("200 OK", r#"{"code":28008006}"#, false),
            ("503 Unavailable", r#"{"code":0}"#, false),
            ("302 Found", "", false),
            ("200 OK", "not json", false),
        ] {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let url = format!("http://{}/ready", listener.local_addr().unwrap());
            let server = std::thread::spawn(move || {
                let (mut conn, _) = listener.accept().unwrap();
                let mut request = [0; 2048];
                assert!(conn.read(&mut request).unwrap() > 0);
                write!(
                    conn,
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            });
            assert_eq!(probe(&url, &["/code=0".into()]).await.is_ok(), ok);
            server.join().unwrap();
        }
        assert_eq!(probe("http://u:p@localhost", &[]).await, Err("invalid_url"));
    }
}
