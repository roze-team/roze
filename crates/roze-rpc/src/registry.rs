use std::{
    collections::HashMap,
    fmt,
    future::Future,
    net::ToSocketAddrs,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use async_trait::async_trait;
use base64::{engine::general_purpose::STANDARD, Engine as _};
use dashmap::DashMap;
use futures_util::StreamExt;
use serde::Deserialize;
use tokio::{
    sync::{mpsc, Mutex as AsyncMutex},
    time::interval,
};

use crate::balance::{self, AttemptLease, Balancer, EwmaP2cBalancer};
use roze_config::{RegistryConfig, RegistryKind, RpcClientEtcdConfig, ServiceConfig};

mod kubernetes;
pub(crate) use kubernetes::KubernetesRegistry;

pub type RegistryWatchFuture<'a> = Pin<
    Box<
        dyn Future<Output = anyhow::Result<mpsc::UnboundedReceiver<Vec<ServiceInstance>>>>
            + Send
            + 'a,
    >,
>;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, serde::Serialize)]
pub struct ServiceInstance {
    pub name: String,
    pub addr: String,
    pub weight: u32,
    pub metadata: HashMap<String, String>,
}

impl ServiceInstance {
    pub fn new(name: impl Into<String>, addr: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            addr: addr.into(),
            weight: 1,
            metadata: HashMap::new(),
        }
    }
}

#[async_trait]
pub trait Registry: Send + Sync + 'static {
    async fn register(&self, instance: ServiceInstance) -> anyhow::Result<()>;
    async fn deregister(&self, name: &str, addr: &str) -> anyhow::Result<()>;
    async fn discover(&self, name: &str) -> anyhow::Result<Vec<ServiceInstance>>;

    fn supports_watch(&self) -> bool {
        false
    }

    fn watch(&self, _name: &str) -> RegistryWatchFuture<'_> {
        Box::pin(async { anyhow::bail!("registry does not support watch") })
    }
}

#[derive(Debug, Default, Clone)]
pub struct MemoryRegistry {
    instances: Arc<DashMap<String, Vec<ServiceInstance>>>,
}

#[async_trait]
impl Registry for MemoryRegistry {
    async fn register(&self, instance: ServiceInstance) -> anyhow::Result<()> {
        let mut entry = self.instances.entry(instance.name.clone()).or_default();
        entry.retain(|existing| existing.addr != instance.addr);
        entry.push(instance);
        Ok(())
    }

    async fn deregister(&self, name: &str, addr: &str) -> anyhow::Result<()> {
        let should_remove = if let Some(mut service_instances) = self.instances.get_mut(name) {
            service_instances.retain(|instance| instance.addr != addr);
            service_instances.is_empty()
        } else {
            false
        };
        if should_remove {
            self.instances.remove(name);
        }
        Ok(())
    }

    async fn discover(&self, name: &str) -> anyhow::Result<Vec<ServiceInstance>> {
        Ok(self
            .instances
            .get(name)
            .map(|instances| instances.clone())
            .unwrap_or_default())
    }
}

#[derive(Debug, Clone)]
pub struct DnsRegistry {
    endpoints: Vec<String>,
}

impl DnsRegistry {
    pub fn new(endpoints: Vec<String>) -> Self {
        Self { endpoints }
    }
}

#[async_trait]
impl Registry for DnsRegistry {
    async fn register(&self, _instance: ServiceInstance) -> anyhow::Result<()> {
        anyhow::bail!("dns registry does not support register");
    }

    async fn deregister(&self, _name: &str, _addr: &str) -> anyhow::Result<()> {
        anyhow::bail!("dns registry does not support deregister");
    }

    async fn discover(&self, name: &str) -> anyhow::Result<Vec<ServiceInstance>> {
        let mut instances = Vec::new();
        for endpoint in &self.endpoints {
            for addr in endpoint.to_socket_addrs()? {
                instances.push(ServiceInstance::new(name, addr.to_string()));
            }
        }
        Ok(instances)
    }
}

#[derive(Clone)]
pub struct EtcdRegistry {
    range_timeout: Duration,
    endpoints: Vec<String>,
    prefix: String,
    ttl_seconds: u64,
    renew_interval_secs: u64,
    client: reqwest::Client,
    auth: Option<Arc<EtcdAuth>>,
    auth_token: Arc<AsyncMutex<Option<String>>>,
    leases: Arc<Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>,
}

#[derive(Clone)]
struct EtcdAuth {
    user: String,
    pass: String,
}

impl fmt::Debug for EtcdRegistry {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("EtcdRegistry")
            .field("endpoints", &self.endpoints)
            .field("prefix", &self.prefix)
            .field("ttl_seconds", &self.ttl_seconds)
            .field("renew_interval_secs", &self.renew_interval_secs)
            .field("authenticated", &self.auth.is_some())
            .field("leases", &self.leases)
            .finish_non_exhaustive()
    }
}

impl EtcdRegistry {
    pub fn new(config: &RegistryConfig) -> Self {
        Self::try_new(config).expect("invalid etcd registry TLS or authentication configuration")
    }

    pub fn try_new(config: &RegistryConfig) -> anyhow::Result<Self> {
        let auth = match (&config.user, &config.pass) {
            (Some(user), Some(pass)) if !user.is_empty() => Some(Arc::new(EtcdAuth {
                user: user.clone(),
                pass: pass.clone(),
            })),
            (None, None) => None,
            _ => anyhow::bail!("etcd registry user and pass must be configured together"),
        };
        if config.cert_file.is_some() != config.cert_key_file.is_some() {
            anyhow::bail!("etcd registry cert_file and cert_key_file must be configured together");
        }

        let mut client = reqwest::Client::builder();
        if let Some(path) = &config.ca_cert_file {
            let pem = std::fs::read(path)
                .map_err(|error| anyhow::anyhow!("read etcd CA certificate {path}: {error}"))?;
            let certificates = reqwest::Certificate::from_pem_bundle(&pem)
                .map_err(|error| anyhow::anyhow!("parse etcd CA certificate {path}: {error}"))?;
            if certificates.is_empty() {
                anyhow::bail!("etcd CA certificate {path} contains no certificates");
            }
            for certificate in certificates {
                client = client.add_root_certificate(certificate);
            }
        }
        if let (Some(cert_path), Some(key_path)) = (&config.cert_file, &config.cert_key_file) {
            let mut identity_pem = std::fs::read(cert_path).map_err(|error| {
                anyhow::anyhow!("read etcd client certificate {cert_path}: {error}")
            })?;
            identity_pem.push(b'\n');
            identity_pem.extend(std::fs::read(key_path).map_err(|error| {
                anyhow::anyhow!("read etcd client private key {key_path}: {error}")
            })?);
            let identity = reqwest::Identity::from_pem(&identity_pem).map_err(|error| {
                anyhow::anyhow!("parse etcd client certificate and private key: {error}")
            })?;
            client = client.identity(identity);
        }
        if config.insecure_skip_verify {
            tracing::warn!(
                registry = "etcd",
                "etcd TLS certificate verification is disabled"
            );
            client = client.danger_accept_invalid_certs(true);
        }

        Ok(Self {
            range_timeout: Duration::from_secs(5),
            endpoints: config.endpoints.clone(),
            prefix: normalize_etcd_registry_prefix(&config.prefix),
            ttl_seconds: config.ttl_seconds.max(1),
            renew_interval_secs: config.renew_interval_secs.max(1),
            client: client.build()?,
            auth,
            auth_token: Arc::new(AsyncMutex::new(None)),
            leases: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn endpoints(&self) -> &[String] {
        if self.endpoints.is_empty() {
            &[]
        } else {
            &self.endpoints
        }
    }

    pub(crate) fn with_discovery_budget(mut self, budget: Duration) -> Self {
        // Leave room for scheduling and decoding inside the outer client timeout.
        let count = self.endpoints.len().max(1) as u32;
        self.range_timeout = budget.mul_f64(0.9) / count;
        self
    }

    async fn grant_lease(&self, endpoint: &str) -> anyhow::Result<String> {
        let body = serde_json::json!({
            "TTL": self.ttl_seconds,
        });
        let resp = self.post_json(endpoint, "/v3/lease/grant", &body).await?;
        let value: serde_json::Value = resp.json().await?;
        extract_json_field(&value, "ID")
            .ok_or_else(|| anyhow::anyhow!("missing etcd lease id in response"))
    }

    async fn put_instance(&self, key: &str, payload: &[u8]) -> anyhow::Result<(String, String)> {
        let mut last_error = None;
        for endpoint in registry_endpoints(self.endpoints(), "http://127.0.0.1:2379") {
            let result = async {
                let lease_id = self.grant_lease(&endpoint).await?;
                let body = serde_json::json!({
                    "key": STANDARD.encode(key.as_bytes()),
                    "value": STANDARD.encode(payload),
                    "lease": lease_id,
                });
                self.post_json(&endpoint, "/v3/kv/put", &body).await?;
                Ok::<_, anyhow::Error>(lease_id)
            }
            .await;
            match result {
                Ok(lease_id) => return Ok((endpoint, lease_id)),
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| anyhow::anyhow!("etcd registry endpoint list is empty")))
    }

    async fn post_json(
        &self,
        endpoint: &str,
        path: &str,
        body: &serde_json::Value,
    ) -> anyhow::Result<reqwest::Response> {
        let token = self.token(endpoint).await?;
        let response = self
            .send_json(endpoint, path, body, token.as_deref())
            .await?;
        if !matches!(
            response.status(),
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
        ) || self.auth.is_none()
        {
            return Ok(response.error_for_status()?);
        }

        let mut cached = self.auth_token.lock().await;
        if cached.as_ref() == token.as_ref() {
            *cached = None;
        }
        drop(cached);
        let refreshed = self.token(endpoint).await?;
        Ok(self
            .send_json(endpoint, path, body, refreshed.as_deref())
            .await?
            .error_for_status()?)
    }

    async fn token(&self, endpoint: &str) -> anyhow::Result<Option<String>> {
        let Some(auth) = self.auth.as_ref() else {
            return Ok(None);
        };
        let mut token = self.auth_token.lock().await;
        if token.is_none() {
            let body = serde_json::json!({
                "name": &auth.user,
                "password": &auth.pass,
            });
            let response = self
                .send_json(endpoint, "/v3/auth/authenticate", &body, None)
                .await?
                .error_for_status()?;
            let value: serde_json::Value = response.json().await?;
            *token = Some(
                extract_json_field(&value, "token")
                    .ok_or_else(|| anyhow::anyhow!("missing etcd authentication token"))?,
            );
        }
        Ok(token.clone())
    }

    async fn send_json(
        &self,
        endpoint: &str,
        path: &str,
        body: &serde_json::Value,
        token: Option<&str>,
    ) -> anyhow::Result<reqwest::Response> {
        let mut request = self.client.post(format!("{endpoint}{path}")).json(body);
        if let Some(token) = token {
            request = request.header(reqwest::header::AUTHORIZATION, token);
        }
        request
            .send()
            .await
            .map_err(|error| with_proxy_diagnostic(error.into(), endpoint))
    }
}

#[derive(Debug, Clone)]
pub struct ConsulRegistry {
    endpoints: Vec<String>,
    ttl_seconds: u64,
    renew_interval_secs: u64,
    client: reqwest::Client,
    leases: Arc<Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>,
}

impl ConsulRegistry {
    pub fn new(config: &RegistryConfig) -> Self {
        Self {
            endpoints: config.endpoints.clone(),
            ttl_seconds: config.ttl_seconds.max(1),
            renew_interval_secs: config.renew_interval_secs.max(1),
            client: reqwest::Client::new(),
            leases: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    fn endpoints(&self) -> &[String] {
        if self.endpoints.is_empty() {
            &[]
        } else {
            &self.endpoints
        }
    }

    fn check_id(&self, service_id: &str) -> String {
        consul_check_id(service_id)
    }

    async fn register_instance_once(
        &self,
        instance: &ServiceInstance,
    ) -> anyhow::Result<(String, String, String)> {
        let (address, port) = split_addr(&instance.addr)?;
        let service_id = consul_instance_id(&instance.name, &instance.addr);
        let endpoint = first_registry_endpoint(self.endpoints(), "http://127.0.0.1:8500");
        let weight = instance.weight.max(1);
        let mut metadata = instance.metadata.clone();
        metadata.insert("weight".to_string(), weight.to_string());
        let body = serde_json::json!({
            "ID": service_id,
            "Name": instance.name,
            "Address": address,
            "Port": port,
            "Meta": metadata,
            "Tags": [format!("weight={weight}")],
            "Check": {
                "TTL": format!("{}s", self.ttl_seconds),
                "DeregisterCriticalServiceAfter": format!("{}s", self.ttl_seconds.saturating_mul(3)),
            },
        });
        self.client
            .put(format!("{}/v1/agent/service/register", endpoint))
            .json(&body)
            .send()
            .await
            .map_err(|err| with_proxy_diagnostic(err.into(), &endpoint))?
            .error_for_status()?;
        let check_id = self.check_id(&service_id);
        Ok((endpoint, service_id, check_id))
    }

    async fn pass_check(&self, endpoint: &str, check_id: &str) -> anyhow::Result<()> {
        self.client
            .put(format!("{endpoint}/v1/agent/check/pass/{check_id}"))
            .query(&[("note", format!("ttl={}s", self.ttl_seconds))])
            .send()
            .await
            .map_err(|err| with_proxy_diagnostic(err.into(), endpoint))?
            .error_for_status()?;
        Ok(())
    }
}

#[async_trait]
impl Registry for EtcdRegistry {
    async fn register(&self, instance: ServiceInstance) -> anyhow::Result<()> {
        let payload = serde_json::to_vec(&instance)?;
        let key = etcd_instance_key(&self.prefix, &instance.name, &instance.addr);
        let (mut endpoint, mut lease) = self.put_instance(&key, &payload).await?;
        let registry = self.clone();
        let recovery_key = key.clone();
        let renew_interval = self.renew_interval_secs;
        let renew_handle = tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(renew_interval));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let body = serde_json::json!({ "ID": lease });
                let result = registry
                    .post_json(&endpoint, "/v3/lease/keepalive", &body)
                    .await;
                let keepalive_ok = result.is_ok();
                if keepalive_ok {
                    continue;
                }
                tracing::warn!(
                    registry = "etcd",
                    instance_key = %recovery_key,
                    "registry keepalive failed; waiting to recreate registration"
                );
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    match registry.put_instance(&recovery_key, &payload).await {
                        Ok((recovered_endpoint, recovered_lease)) => {
                            endpoint = recovered_endpoint;
                            lease = recovered_lease;
                            tracing::info!(
                                registry = "etcd",
                                instance_key = %recovery_key,
                                "registry registration recovered"
                            );
                            break;
                        }
                        Err(error) => tracing::warn!(
                            registry = "etcd",
                            instance_key = %recovery_key,
                            error = %error,
                            "registry registration recovery attempt failed"
                        ),
                    }
                }
            }
        });

        let mut leases = self.leases.lock().expect("lease lock poisoned");
        if let Some(previous) = leases.insert(key, renew_handle) {
            previous.abort();
        }

        Ok(())
    }

    async fn deregister(&self, name: &str, addr: &str) -> anyhow::Result<()> {
        let key = etcd_instance_key(&self.prefix, name, addr);
        if let Some(handle) = self
            .leases
            .lock()
            .expect("lease lock poisoned")
            .remove(&key)
        {
            handle.abort();
        }
        let body = serde_json::json!({
            "key": STANDARD.encode(key.as_bytes()),
        });

        let mut last_error = None;
        for endpoint in registry_endpoints(self.endpoints(), "http://127.0.0.1:2379") {
            match self.post_json(&endpoint, "/v3/kv/deleterange", &body).await {
                Ok(_) => return Ok(()),
                Err(error) => last_error = Some(error),
            }
        }
        Err(last_error.unwrap_or_else(|| anyhow::anyhow!("etcd registry endpoint list is empty")))
    }

    async fn discover(&self, name: &str) -> anyhow::Result<Vec<ServiceInstance>> {
        let key_prefix = etcd_service_prefix(&self.prefix, name);
        let range_end = etcd_prefix_end(key_prefix.as_bytes());
        let body = serde_json::json!({
            "key": STANDARD.encode(key_prefix.as_bytes()),
            "range_end": STANDARD.encode(range_end),
        });

        for endpoint in registry_endpoints(self.endpoints(), "http://127.0.0.1:2379") {
            let range = async {
                let response = self.post_json(&endpoint, "/v3/kv/range", &body).await?;
                Ok::<_, anyhow::Error>(response.json::<EtcdRangeResponse>().await?)
            };
            let payload = match tokio::time::timeout(self.range_timeout, range).await {
                Ok(Ok(payload)) => payload,
                Err(_) => {
                    tracing::warn!(service = %name, "etcd range timeout; trying next endpoint");
                    continue;
                }
                Ok(Err(err)) => {
                    tracing::warn!(
                        service = %name,
                        endpoint = %endpoint,
                        error = %with_proxy_diagnostic(err, &endpoint),
                        "etcd registry discover request failed"
                    );
                    continue;
                }
            };

            let mut instances = Vec::new();
            if let Some(kvs) = payload.kvs {
                for kv in kvs {
                    if let Some(value) = kv.value {
                        let decoded = STANDARD.decode(value)?;
                        let mut instance: ServiceInstance = serde_json::from_slice(&decoded)?;
                        instance.name = name.to_string();
                        instances.push(instance);
                    }
                }
            }
            return Ok(instances);
        }

        anyhow::bail!("all etcd endpoints failed during discovery for {name}")
    }

    fn supports_watch(&self) -> bool {
        true
    }

    fn watch(&self, name: &str) -> RegistryWatchFuture<'_> {
        let registry = self.clone();
        let name = name.to_string();
        Box::pin(async move {
            let (tx, rx) = mpsc::unbounded_channel();
            tokio::spawn(async move {
                let watch_loop = async {
                    if let Ok(instances) = registry.discover(&name).await {
                        let _ = tx.send(instances);
                    }
                    loop {
                        let mut connected = false;
                        for endpoint in
                            registry_endpoints(registry.endpoints(), "http://127.0.0.1:2379")
                        {
                            match stream_etcd_registry_watch(
                                &registry,
                                &endpoint,
                                &name,
                                tx.clone(),
                            )
                            .await
                            {
                                Ok(()) => {
                                    connected = true;
                                    break;
                                }
                                Err(err) => {
                                    tracing::warn!(
                                        service = %name,
                                        endpoint = %endpoint,
                                        error = %err,
                                        "etcd registry watch failed"
                                    );
                                }
                            }
                        }
                        if !connected {
                            tokio::time::sleep(Duration::from_secs(1)).await;
                        }
                    }
                };
                tokio::select! { _=tx.closed()=>{}, _=watch_loop=>{} }
            });
            Ok(rx)
        })
    }
}

#[async_trait]
impl Registry for ConsulRegistry {
    async fn register(&self, instance: ServiceInstance) -> anyhow::Result<()> {
        let (mut endpoint, service_id, mut check_id) =
            self.register_instance_once(&instance).await?;
        self.pass_check(&endpoint, &check_id).await?;
        let registry = self.clone();
        let recovery_instance = instance.clone();
        let renew_interval = self.renew_interval_secs;
        let renew_handle = tokio::spawn(async move {
            let mut ticker = interval(Duration::from_secs(renew_interval));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                if registry.pass_check(&endpoint, &check_id).await.is_ok() {
                    continue;
                }
                tracing::warn!(
                    registry = "consul",
                    service = %recovery_instance.name,
                    addr = %recovery_instance.addr,
                    "registry keepalive failed; waiting to recreate registration"
                );
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    match registry.register_instance_once(&recovery_instance).await {
                        Ok((recovered_endpoint, _, recovered_check_id)) => {
                            endpoint = recovered_endpoint;
                            check_id = recovered_check_id;
                            if registry.pass_check(&endpoint, &check_id).await.is_ok() {
                                tracing::info!(
                                    registry = "consul",
                                    service = %recovery_instance.name,
                                    addr = %recovery_instance.addr,
                                    "registry registration recovered"
                                );
                                break;
                            }
                        }
                        Err(error) => tracing::warn!(
                            registry = "consul",
                            service = %recovery_instance.name,
                            addr = %recovery_instance.addr,
                            error = %error,
                            "registry registration recovery attempt failed"
                        ),
                    }
                }
            }
        });

        let mut leases = self.leases.lock().expect("lease lock poisoned");
        if let Some(previous) = leases.insert(service_id, renew_handle) {
            previous.abort();
        }

        Ok(())
    }

    async fn deregister(&self, name: &str, addr: &str) -> anyhow::Result<()> {
        let id = consul_instance_id(name, addr);
        if let Some(handle) = self.leases.lock().expect("lease lock poisoned").remove(&id) {
            handle.abort();
        }
        let endpoint = first_registry_endpoint(self.endpoints(), "http://127.0.0.1:8500");
        self.client
            .put(format!("{}/v1/agent/service/deregister/{}", endpoint, id))
            .send()
            .await
            .map_err(|err| with_proxy_diagnostic(err.into(), &endpoint))?
            .error_for_status()?;

        Ok(())
    }

    async fn discover(&self, name: &str) -> anyhow::Result<Vec<ServiceInstance>> {
        for endpoint in registry_endpoints(self.endpoints(), "http://127.0.0.1:8500") {
            let resp = self
                .client
                .get(format!(
                    "{}/v1/health/service/{}?passing=true",
                    endpoint, name
                ))
                .send()
                .await;

            let resp = match resp {
                Ok(resp) => resp.error_for_status()?,
                Err(err) => {
                    tracing::warn!(
                        service = %name,
                        endpoint = %endpoint,
                        error = %with_proxy_diagnostic(err.into(), &endpoint),
                        "consul registry discover request failed"
                    );
                    continue;
                }
            };

            let services: Vec<ConsulHealthService> = resp.json().await?;
            let mut instances = Vec::new();
            for service in services {
                if let Some(instance) = consul_to_instance(name, service) {
                    instances.push(instance);
                }
            }
            return Ok(instances);
        }

        anyhow::bail!("all consul endpoints failed during discovery for {name}")
    }
}

#[derive(Debug, Deserialize)]
struct EtcdRangeResponse {
    #[serde(default)]
    kvs: Option<Vec<EtcdKv>>,
}

#[derive(Debug, Deserialize)]
struct EtcdKv {
    #[serde(default)]
    value: Option<String>,
}

#[derive(Debug, Deserialize)]
struct ConsulHealthService {
    #[serde(rename = "Service")]
    service: ConsulServiceRecord,
}

#[derive(Debug, Deserialize)]
struct ConsulServiceRecord {
    #[serde(rename = "Address")]
    address: String,
    #[serde(rename = "Port")]
    port: u16,
    #[serde(rename = "Meta")]
    meta: Option<HashMap<String, String>>,
}

fn registry_endpoints(configured: &[String], default: &str) -> Vec<String> {
    if configured.is_empty() {
        vec![default.to_string()]
    } else {
        configured
            .iter()
            .map(|endpoint| normalize_registry_endpoint(endpoint))
            .collect()
    }
}

fn first_registry_endpoint(configured: &[String], default: &str) -> String {
    configured
        .first()
        .map(|endpoint| normalize_registry_endpoint(endpoint))
        .unwrap_or_else(|| default.to_string())
}

fn normalize_registry_endpoint(endpoint: &str) -> String {
    let endpoint = endpoint.trim().trim_end_matches('/');
    if endpoint.starts_with("http://") || endpoint.starts_with("https://") {
        endpoint.to_string()
    } else {
        format!("http://{endpoint}")
    }
}

fn normalize_etcd_registry_prefix(prefix: &str) -> String {
    let prefix = prefix.trim().trim_matches('/');
    if prefix.is_empty() {
        "/roze/services".to_string()
    } else {
        format!("/{prefix}")
    }
}

fn etcd_service_prefix(prefix: &str, name: &str) -> String {
    format!("{}/{name}/", normalize_etcd_registry_prefix(prefix))
}

fn etcd_instance_key(prefix: &str, name: &str, addr: &str) -> String {
    format!("{}{}", etcd_service_prefix(prefix, name), addr)
}

fn etcd_prefix_end(prefix: &[u8]) -> Vec<u8> {
    let mut end = prefix.to_vec();
    for idx in (0..end.len()).rev() {
        if end[idx] != 0xff {
            end[idx] += 1;
            end.truncate(idx + 1);
            return end;
        }
    }
    Vec::new()
}

async fn stream_etcd_registry_watch(
    registry: &EtcdRegistry,
    endpoint: &str,
    name: &str,
    tx: mpsc::UnboundedSender<Vec<ServiceInstance>>,
) -> anyhow::Result<()> {
    let key_prefix = etcd_service_prefix(&registry.prefix, name);
    let range_end = etcd_prefix_end(key_prefix.as_bytes());
    let body = serde_json::json!({
        "create_request": {
            "key": STANDARD.encode(key_prefix.as_bytes()),
            "range_end": STANDARD.encode(range_end),
        }
    });
    let response = registry.post_json(endpoint, "/v3/watch", &body).await?;
    let mut stream = response.bytes_stream();
    let mut buffer = String::new();

    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        buffer.push_str(std::str::from_utf8(&chunk)?);
        if !etcd_registry_watch_has_event(&buffer) {
            continue;
        }

        let instances = registry.discover(name).await?;
        let _ = tx.send(instances);
        buffer.clear();
    }

    anyhow::bail!("etcd registry watch stream ended")
}

fn etcd_registry_watch_has_event(raw: &str) -> bool {
    serde_json::from_str::<serde_json::Value>(raw)
        .ok()
        .and_then(|value| value.get("result").cloned())
        .and_then(|result| result.get("events").cloned())
        .and_then(|events| events.as_array().cloned())
        .is_some_and(|events| !events.is_empty())
}

fn consul_instance_id(name: &str, addr: &str) -> String {
    format!("{}-{}", name, addr.replace(':', "-"))
}

fn consul_check_id(service_id: &str) -> String {
    format!("service:{service_id}")
}

fn split_addr(addr: &str) -> anyhow::Result<(String, u16)> {
    let socket: std::net::SocketAddr = addr.parse()?;
    Ok((socket.ip().to_string(), socket.port()))
}

fn extract_json_field(value: &serde_json::Value, field: &str) -> Option<String> {
    value.get(field).and_then(|value| match value {
        serde_json::Value::String(value) => Some(value.clone()),
        serde_json::Value::Number(value) => Some(value.to_string()),
        _ => None,
    })
}

fn with_proxy_diagnostic(err: anyhow::Error, endpoint: &str) -> anyhow::Error {
    if let Some(hint) = roze_config::http_proxy_environment_diagnostic(endpoint) {
        anyhow::anyhow!("{err}; {hint}")
    } else {
        err
    }
}

fn consul_to_instance(name: &str, service: ConsulHealthService) -> Option<ServiceInstance> {
    let mut addr = service.service.address;
    if addr.is_empty() {
        return None;
    }
    if service.service.port != 0 {
        addr = format!("{}:{}", addr, service.service.port);
    }

    let mut instance = ServiceInstance::new(name, addr);
    if let Some(meta) = service.service.meta {
        if let Some(weight) = meta.get("weight") {
            if let Ok(parsed) = weight.parse::<u32>() {
                instance.weight = parsed.max(1);
            }
        }
        instance.metadata = meta;
    }

    Some(instance)
}

pub fn build_registry(config: &RegistryConfig) -> anyhow::Result<Arc<dyn Registry>> {
    match config.kind {
        RegistryKind::Memory => Ok(Arc::new(MemoryRegistry::default())),
        RegistryKind::Dns => Ok(Arc::new(DnsRegistry::new(config.endpoints.clone()))),
        RegistryKind::Etcd => Ok(Arc::new(EtcdRegistry::try_new(config)?)),
        RegistryKind::Consul => Ok(Arc::new(ConsulRegistry::new(config))),
    }
}

pub fn build_service_registry(config: &ServiceConfig) -> anyhow::Result<Option<Arc<dyn Registry>>> {
    match config.registry.as_ref() {
        Some(registry) => build_registry(registry).map(Some),
        None => Ok(None),
    }
}

pub fn registry_from_kind(kind: RegistryKind) -> anyhow::Result<Arc<dyn Registry>> {
    build_registry(&RegistryConfig {
        kind,
        endpoints: Vec::new(),
        prefix: "/roze/services".to_string(),
        ttl_seconds: 10,
        renew_interval_secs: 3,
        user: None,
        pass: None,
        cert_file: None,
        cert_key_file: None,
        ca_cert_file: None,
        insecure_skip_verify: false,
    })
}

pub fn registry_config_from_rpc_client_etcd(config: &RpcClientEtcdConfig) -> RegistryConfig {
    RegistryConfig {
        kind: RegistryKind::Etcd,
        endpoints: config.hosts.clone(),
        prefix: "/roze/services".to_string(),
        ttl_seconds: 10,
        renew_interval_secs: 3,
        user: config.user.clone(),
        pass: config.pass.clone(),
        cert_file: config.cert_file.clone(),
        cert_key_file: config.cert_key_file.clone(),
        ca_cert_file: config.ca_cert_file.clone(),
        insecure_skip_verify: config.insecure_skip_verify,
    }
}

pub struct RegistryResolver<R, B> {
    registry: R,
    balancer: B,
}

impl<R, B> RegistryResolver<R, B>
where
    R: Registry,
    B: Balancer,
{
    pub fn new(registry: R, balancer: B) -> Self {
        Self { registry, balancer }
    }

    pub async fn pick(&self, name: &str) -> anyhow::Result<Option<ServiceInstance>> {
        let instances = self.registry.discover(name).await?;
        let picked = self.balancer.pick(&instances);
        tracing::debug!(
            protocol = "rpc",
            service = name,
            candidate_count = instances.len(),
            selected_endpoint = picked
                .as_ref()
                .map(|instance| safe_endpoint_label(&instance.addr)),
            "RPC registry endpoint selected"
        );
        Ok(picked)
    }

    pub async fn discover(&self, name: &str) -> anyhow::Result<Vec<ServiceInstance>> {
        self.registry.discover(name).await
    }
}

impl<R> RegistryResolver<R, EwmaP2cBalancer>
where
    R: Registry,
{
    pub async fn pick_tracked(&self, name: &str) -> anyhow::Result<Option<AttemptLease>> {
        let instances = self.registry.discover(name).await?;
        let picked = self.balancer.pick_tracked(&instances);
        tracing::debug!(
            protocol = "rpc",
            service = name,
            candidate_count = instances.len(),
            selected = picked.is_some(),
            "tracked RPC registry endpoint selected"
        );
        Ok(picked)
    }
}

#[derive(Debug, Clone)]
pub struct CachedRegistryResolver<R, B> {
    registry: Arc<R>,
    balancer: Arc<B>,
    cache_ttl: Duration,
    refresh_interval: Duration,
    cache: Arc<Mutex<HashMap<String, CachedEntry>>>,
    refresh_tasks: Arc<Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>,
    watch_tasks: Arc<Mutex<HashMap<String, tokio::task::JoinHandle<()>>>>,
}

#[derive(Debug, Clone)]
struct CachedEntry {
    discovered_at: Instant,
    instances: Vec<ServiceInstance>,
}

impl<R, B> CachedRegistryResolver<R, B>
where
    R: Registry,
    B: Balancer,
{
    pub fn new(registry: R, balancer: B, cache_ttl: Duration) -> Self {
        let refresh_interval = if cache_ttl.is_zero() {
            Duration::from_secs(1)
        } else {
            cache_ttl / 2
        }
        .max(Duration::from_millis(1));

        Self {
            registry: Arc::new(registry),
            balancer: Arc::new(balancer),
            cache_ttl,
            refresh_interval,
            cache: Arc::new(Mutex::new(HashMap::new())),
            refresh_tasks: Arc::new(Mutex::new(HashMap::new())),
            watch_tasks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub fn with_refresh_interval(mut self, refresh_interval: Duration) -> Self {
        self.refresh_interval = refresh_interval.max(Duration::from_millis(1));
        self
    }

    pub async fn discover(&self, name: &str) -> anyhow::Result<Vec<ServiceInstance>> {
        if let Some(instances) = self.cached_instances(name) {
            self.ensure_watch_task(name.to_string());
            self.ensure_refresh_task(name.to_string());
            return Ok(instances);
        }

        let instances = self.registry.discover(name).await?;
        self.store(name, instances.clone());
        self.ensure_watch_task(name.to_string());
        self.ensure_refresh_task(name.to_string());
        Ok(instances)
    }

    pub async fn pick(&self, name: &str) -> anyhow::Result<Option<ServiceInstance>> {
        let instances = self.discover(name).await?;
        let picked = self.balancer.pick(&instances);
        tracing::debug!(
            protocol = "rpc",
            service = name,
            candidate_count = instances.len(),
            selected_endpoint = picked
                .as_ref()
                .map(|instance| safe_endpoint_label(&instance.addr)),
            source = "cache",
            "RPC registry endpoint selected"
        );
        Ok(picked)
    }

    pub fn invalidate(&self, name: &str) {
        self.cache
            .lock()
            .expect("registry cache lock poisoned")
            .remove(name);
        if let Some(handle) = self
            .refresh_tasks
            .lock()
            .expect("registry refresh lock poisoned")
            .remove(name)
        {
            handle.abort();
        }
        if let Some(handle) = self
            .watch_tasks
            .lock()
            .expect("registry watch lock poisoned")
            .remove(name)
        {
            handle.abort();
        }
    }

    fn cached_instances(&self, name: &str) -> Option<Vec<ServiceInstance>> {
        let cache = self.cache.lock().expect("registry cache lock poisoned");
        let entry = cache.get(name)?;
        if entry.discovered_at.elapsed() <= self.cache_ttl {
            Some(entry.instances.clone())
        } else {
            None
        }
    }

    fn store(&self, name: &str, instances: Vec<ServiceInstance>) {
        self.cache
            .lock()
            .expect("registry cache lock poisoned")
            .insert(
                name.to_string(),
                CachedEntry {
                    discovered_at: Instant::now(),
                    instances,
                },
            );
    }

    fn ensure_refresh_task(&self, name: String) {
        let mut refresh_tasks = self
            .refresh_tasks
            .lock()
            .expect("registry refresh lock poisoned");
        if refresh_tasks.contains_key(&name) {
            return;
        }

        let registry = Arc::clone(&self.registry);
        let cache = Arc::clone(&self.cache);
        let refresh_interval = self.refresh_interval;
        let name_for_task = name.clone();
        let handle = tokio::spawn(async move {
            let mut ticker = interval(refresh_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                match registry.discover(&name_for_task).await {
                    Ok(instances) => {
                        cache.lock().expect("registry cache lock poisoned").insert(
                            name_for_task.clone(),
                            CachedEntry {
                                discovered_at: Instant::now(),
                                instances,
                            },
                        );
                    }
                    Err(err) => {
                        tracing::warn!(service = %name_for_task, error = %err, "registry refresh failed");
                    }
                }
            }
        });

        refresh_tasks.insert(name, handle);
    }

    fn ensure_watch_task(&self, name: String) {
        if !self.registry.supports_watch() {
            return;
        }
        let mut watch_tasks = self
            .watch_tasks
            .lock()
            .expect("registry watch lock poisoned");
        if watch_tasks.contains_key(&name) {
            return;
        }

        let registry = Arc::clone(&self.registry);
        let cache = Arc::clone(&self.cache);
        let name_for_task = name.clone();
        let handle = tokio::spawn(async move {
            match registry.watch(&name_for_task).await {
                Ok(mut rx) => {
                    while let Some(instances) = rx.recv().await {
                        cache.lock().expect("registry cache lock poisoned").insert(
                            name_for_task.clone(),
                            CachedEntry {
                                discovered_at: Instant::now(),
                                instances,
                            },
                        );
                    }
                }
                Err(err) => {
                    tracing::warn!(
                        service = %name_for_task,
                        error = %err,
                        "registry watch unavailable"
                    );
                }
            }
        });

        watch_tasks.insert(name, handle);
    }
}

impl<R> CachedRegistryResolver<R, EwmaP2cBalancer>
where
    R: Registry,
{
    pub async fn pick_tracked(&self, name: &str) -> anyhow::Result<Option<AttemptLease>> {
        let instances = self.discover(name).await?;
        let picked = self.balancer.pick_tracked(&instances);
        tracing::debug!(
            protocol = "rpc",
            service = name,
            candidate_count = instances.len(),
            selected = picked.is_some(),
            source = "cache",
            "tracked RPC cached endpoint selected"
        );
        Ok(picked)
    }

    pub fn ewma_balancer(&self) -> &EwmaP2cBalancer {
        self.balancer.as_ref()
    }
}

fn safe_endpoint_label(endpoint: &str) -> String {
    let endpoint = endpoint
        .split(['?', '#'])
        .next()
        .unwrap_or(endpoint)
        .trim_end_matches('/');
    if let Some((scheme, rest)) = endpoint.split_once("://") {
        let authority = rest.split('/').next().unwrap_or_default();
        let authority = authority
            .rsplit_once('@')
            .map_or(authority, |(_, host)| host);
        format!("{scheme}://{authority}")
    } else {
        let authority = endpoint.split('/').next().unwrap_or_default();
        authority
            .rsplit_once('@')
            .map_or(authority, |(_, host)| host)
            .to_string()
    }
}

pub fn weighted_instances(instances: &[ServiceInstance]) -> Vec<ServiceInstance> {
    let mut out = Vec::new();
    for instance in instances {
        let weight = instance.weight.max(1);
        for _ in 0..weight {
            out.push(instance.clone());
        }
    }
    out
}

pub fn instance_score(instance: &ServiceInstance) -> i64 {
    if let Some(value) = instance.metadata.get("healthy") {
        if matches!(value.as_str(), "false" | "0" | "no") {
            return i64::MIN / 2;
        }
    }

    let weight = instance.weight.max(1) as i64;
    let load_penalty = instance
        .metadata
        .get("load")
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or_default();
    let latency_penalty = instance
        .metadata
        .get("latency_ms")
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or_default();
    let error_penalty = instance
        .metadata
        .get("errors")
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or_default();

    weight * 1000 - load_penalty - latency_penalty - error_penalty * 10
}

pub fn pick_with_strategy(
    strategy: balance::BalancerKind,
    instances: &[ServiceInstance],
) -> Option<ServiceInstance> {
    balance::pick(strategy, instances)
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        net::TcpListener,
        sync::RwLock,
    };

    use super::*;

    #[test]
    fn debug_endpoint_label_redacts_credentials_and_url_details() {
        assert_eq!(
            safe_endpoint_label("http://user:secret@registry.local:8080/rpc?token=secret"),
            "http://registry.local:8080"
        );
    }

    #[tokio::test]
    async fn memory_registry_registers_and_discovers() {
        let registry = MemoryRegistry::default();
        registry
            .register(ServiceInstance::new("user", "127.0.0.1:8080"))
            .await
            .expect("register");
        registry
            .register(ServiceInstance::new("user", "127.0.0.1:8081"))
            .await
            .expect("register");

        let instances = registry.discover("user").await.expect("discover");
        assert_eq!(instances.len(), 2);

        registry
            .deregister("user", "127.0.0.1:8080")
            .await
            .expect("deregister");
        let instances = registry.discover("user").await.expect("discover");
        assert_eq!(instances.len(), 1);
        assert_eq!(instances[0].addr, "127.0.0.1:8081");
    }

    #[test]
    fn weighted_instances_expand_by_weight() {
        let mut a = ServiceInstance::new("user", "127.0.0.1:8080");
        a.weight = 2;
        let mut b = ServiceInstance::new("user", "127.0.0.1:8081");
        b.weight = 1;

        let weighted = weighted_instances(&[a.clone(), b.clone()]);
        assert_eq!(weighted.len(), 3);
        assert_eq!(weighted[0].addr, a.addr);
        assert_eq!(weighted[1].addr, a.addr);
        assert_eq!(weighted[2].addr, b.addr);
    }

    #[test]
    fn pick_with_strategy_supports_round_robin() {
        use crate::balance::{Balancer, RoundRobinBalancer};

        let mut a = ServiceInstance::new("user", "127.0.0.1:8080");
        a.weight = 1;
        let mut b = ServiceInstance::new("user", "127.0.0.1:8081");
        b.weight = 1;
        let balancer = RoundRobinBalancer::default();

        let first = balancer.pick(&[a.clone(), b.clone()]).expect("pick");
        let second = balancer.pick(&[a.clone(), b.clone()]).expect("pick");

        assert_ne!(first.addr, second.addr);
    }

    #[test]
    fn registry_from_kind_builds_memory_registry() {
        let registry = registry_from_kind(RegistryKind::Memory).expect("registry");
        let _ = registry;
    }

    #[test]
    fn registry_endpoint_accepts_hosts_without_scheme() {
        assert_eq!(
            normalize_registry_endpoint("127.0.0.1:2379"),
            "http://127.0.0.1:2379"
        );
        assert_eq!(
            normalize_registry_endpoint("http://127.0.0.1:2379/"),
            "http://127.0.0.1:2379"
        );
        assert_eq!(
            normalize_registry_endpoint("https://etcd.example:2379"),
            "https://etcd.example:2379"
        );
    }

    #[test]
    fn etcd_registry_prefix_defaults_and_normalizes() {
        assert_eq!(normalize_etcd_registry_prefix(""), "/roze/services");
        assert_eq!(
            normalize_etcd_registry_prefix("/shop/services/"),
            "/shop/services"
        );
        assert_eq!(
            etcd_service_prefix("/shop/services", "catalog"),
            "/shop/services/catalog/"
        );
        assert_eq!(
            etcd_instance_key("/shop/services", "catalog", "127.0.0.1:4000"),
            "/shop/services/catalog/127.0.0.1:4000"
        );
    }

    #[test]
    fn rpc_client_etcd_config_builds_registry_config() {
        let config = RpcClientEtcdConfig {
            hosts: vec!["127.0.0.1:2379".to_string()],
            key: "order.rpc".to_string(),
            user: Some("roze".to_string()),
            pass: Some("secret".to_string()),
            cert_file: Some("client.pem".to_string()),
            cert_key_file: Some("client.key".to_string()),
            ca_cert_file: Some("ca.pem".to_string()),
            insecure_skip_verify: true,
            ..Default::default()
        };
        let registry = registry_config_from_rpc_client_etcd(&config);

        assert_eq!(registry.kind, RegistryKind::Etcd);
        assert_eq!(registry.endpoints, config.hosts);
        assert_eq!(registry.prefix, "/roze/services");
        assert_eq!(registry.ttl_seconds, 10);
        assert_eq!(registry.renew_interval_secs, 3);
        assert_eq!(registry.user, config.user);
        assert_eq!(registry.pass, config.pass);
        assert_eq!(registry.cert_file, config.cert_file);
        assert_eq!(registry.cert_key_file, config.cert_key_file);
        assert_eq!(registry.ca_cert_file, config.ca_cert_file);
        assert!(registry.insecure_skip_verify);
    }

    #[test]
    fn etcd_registry_rejects_incomplete_security_configuration() {
        let mut config = external_registry_config(RegistryKind::Etcd, "localhost:2379".into());
        config.user = Some("roze".into());
        assert!(EtcdRegistry::try_new(&config)
            .expect_err("password must be required")
            .to_string()
            .contains("user and pass"));

        config.pass = Some("secret".into());
        config.cert_file = Some("client.pem".into());
        assert!(EtcdRegistry::try_new(&config)
            .expect_err("client key must be required")
            .to_string()
            .contains("cert_file and cert_key_file"));
    }

    #[tokio::test]
    async fn etcd_registry_authenticates_and_refreshes_rejected_token() {
        let (endpoint, requests, server) = spawn_http_sequence(vec![
            (200, r#"{"token":"token-1"}"#),
            (401, r#"{"error":"invalid auth token"}"#),
            (200, r#"{"token":"token-2"}"#),
            (200, r#"{"kvs":[]}"#),
        ]);
        let mut config = external_registry_config(RegistryKind::Etcd, endpoint);
        config.user = Some("roze".into());
        config.pass = Some("secret".into());
        let registry = EtcdRegistry::try_new(&config).expect("registry");

        assert!(registry
            .discover("orders")
            .await
            .expect("discover")
            .is_empty());
        server.join().expect("mock etcd server");
        let requests: Vec<_> = requests.try_iter().collect();
        assert_eq!(requests.len(), 4);
        assert!(requests[0].starts_with("POST /v3/auth/authenticate "));
        assert!(requests[0].contains(r#"{"name":"roze","password":"secret"}"#));
        assert!(requests[1].starts_with("POST /v3/kv/range "));
        assert!(requests[1]
            .to_ascii_lowercase()
            .contains("authorization: token-1"));
        assert!(requests[2].starts_with("POST /v3/auth/authenticate "));
        assert!(requests[3]
            .to_ascii_lowercase()
            .contains("authorization: token-2"));
    }

    #[tokio::test]
    async fn etcd_registry_authentication_fails_over_to_next_endpoint() {
        let (endpoint, requests, server) = spawn_http_sequence(vec![
            (200, r#"{"token":"cluster-token"}"#),
            (200, r#"{"kvs":[]}"#),
        ]);
        let unavailable = TcpListener::bind("127.0.0.1:0").expect("reserve unavailable endpoint");
        let unavailable_endpoint = format!(
            "http://{}",
            unavailable.local_addr().expect("unavailable addr")
        );
        drop(unavailable);
        let mut config = external_registry_config(RegistryKind::Etcd, unavailable_endpoint);
        config.endpoints.push(endpoint);
        config.user = Some("roze".into());
        config.pass = Some("secret".into());
        let registry = EtcdRegistry::try_new(&config).expect("registry");

        assert!(registry
            .discover("orders")
            .await
            .expect("discover")
            .is_empty());
        server.join().expect("mock etcd server");
        let requests: Vec<_> = requests.try_iter().collect();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].starts_with("POST /v3/auth/authenticate "));
        assert!(requests[1]
            .to_ascii_lowercase()
            .contains("authorization: cluster-token"));
    }

    fn spawn_http_sequence(
        responses: Vec<(u16, &'static str)>,
    ) -> (
        String,
        std::sync::mpsc::Receiver<String>,
        std::thread::JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock etcd");
        let endpoint = format!("http://{}", listener.local_addr().expect("local addr"));
        let (tx, rx) = std::sync::mpsc::channel();
        let handle = std::thread::spawn(move || {
            for (status, body) in responses {
                let (mut stream, _) = listener.accept().expect("accept mock request");
                let mut request = Vec::new();
                let mut buffer = [0u8; 4096];
                loop {
                    let read = stream.read(&mut buffer).expect("read mock request");
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&buffer[..read]);
                    let Some(header_end) = request.windows(4).position(|part| part == b"\r\n\r\n")
                    else {
                        continue;
                    };
                    let headers = String::from_utf8_lossy(&request[..header_end]);
                    let content_length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().ok())
                                .flatten()
                        })
                        .unwrap_or(0);
                    if request.len() >= header_end + 4 + content_length {
                        break;
                    }
                }
                tx.send(String::from_utf8(request).expect("UTF-8 HTTP request"))
                    .expect("capture request");
                let reason = if status == 200 { "OK" } else { "Unauthorized" };
                write!(
                    stream,
                    "HTTP/1.1 {status} {reason}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .expect("write mock response");
                stream.flush().expect("flush mock response");
            }
        });
        (endpoint, rx, handle)
    }

    #[test]
    fn instance_score_prefers_healthy_low_load_instances() {
        let mut good = ServiceInstance::new("user", "127.0.0.1:8080");
        good.metadata.insert("load".into(), "1".into());
        good.metadata.insert("latency_ms".into(), "5".into());
        let mut bad = ServiceInstance::new("user", "127.0.0.1:8081");
        bad.metadata.insert("healthy".into(), "false".into());
        bad.metadata.insert("load".into(), "100".into());
        assert!(instance_score(&good) > instance_score(&bad));
    }

    #[test]
    fn service_resolver_picks_instance() {
        let registry = MemoryRegistry::default();
        let balancer = crate::balance::FirstAvailableBalancer;
        let resolver = RegistryResolver::new(registry, balancer);
        let _ = resolver;
    }

    #[tokio::test]
    async fn cached_resolver_reuses_discovery_until_expired() {
        let registry = MemoryRegistry::default();
        registry
            .register(ServiceInstance::new("user", "127.0.0.1:8080"))
            .await
            .expect("register");
        let resolver = CachedRegistryResolver::new(
            registry,
            crate::balance::FirstAvailableBalancer,
            Duration::from_secs(60),
        );

        let first = resolver.discover("user").await.expect("discover");
        assert_eq!(first.len(), 1);
        let second = resolver.discover("user").await.expect("discover");
        assert_eq!(second.len(), 1);
        assert_eq!(first[0].addr, second[0].addr);
    }

    #[tokio::test]
    async fn cached_resolver_refreshes_in_background() {
        #[derive(Debug, Clone, Default)]
        struct CountingRegistry {
            instances: Arc<RwLock<HashMap<String, Vec<ServiceInstance>>>>,
            discoveries: Arc<std::sync::atomic::AtomicUsize>,
        }

        #[async_trait]
        impl Registry for CountingRegistry {
            async fn register(&self, instance: ServiceInstance) -> anyhow::Result<()> {
                let mut instances = self.instances.write().expect("registry lock poisoned");
                instances
                    .entry(instance.name.clone())
                    .or_default()
                    .push(instance);
                Ok(())
            }

            async fn deregister(&self, name: &str, addr: &str) -> anyhow::Result<()> {
                let mut instances = self.instances.write().expect("registry lock poisoned");
                if let Some(service_instances) = instances.get_mut(name) {
                    service_instances.retain(|instance| instance.addr != addr);
                }
                Ok(())
            }

            async fn discover(&self, name: &str) -> anyhow::Result<Vec<ServiceInstance>> {
                self.discoveries
                    .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let instances = self.instances.read().expect("registry lock poisoned");
                Ok(instances.get(name).cloned().unwrap_or_default())
            }
        }

        let registry = CountingRegistry::default();
        registry
            .register(ServiceInstance::new("user", "127.0.0.1:8080"))
            .await
            .expect("register");
        let resolver = CachedRegistryResolver::new(
            registry.clone(),
            crate::balance::FirstAvailableBalancer,
            Duration::from_millis(20),
        )
        .with_refresh_interval(Duration::from_millis(5));

        let initial = resolver.discover("user").await.expect("discover");
        assert_eq!(initial.len(), 1);

        tokio::time::sleep(Duration::from_millis(30)).await;
        let discoveries = registry
            .discoveries
            .load(std::sync::atomic::Ordering::SeqCst);
        assert!(
            discoveries >= 2,
            "expected background refresh to run, got {discoveries}"
        );

        resolver.invalidate("user");
    }

    #[tokio::test]
    async fn cached_resolver_updates_from_registry_watch() {
        #[derive(Debug, Clone)]
        struct WatchRegistry {
            current: Arc<RwLock<Vec<ServiceInstance>>>,
            tx: mpsc::UnboundedSender<Vec<ServiceInstance>>,
            rx: Arc<Mutex<Option<mpsc::UnboundedReceiver<Vec<ServiceInstance>>>>>,
        }

        impl WatchRegistry {
            fn new(initial: Vec<ServiceInstance>) -> Self {
                let (tx, rx) = mpsc::unbounded_channel();
                Self {
                    current: Arc::new(RwLock::new(initial)),
                    tx,
                    rx: Arc::new(Mutex::new(Some(rx))),
                }
            }

            fn send_snapshot(&self, snapshot: Vec<ServiceInstance>) {
                *self.current.write().expect("registry lock poisoned") = snapshot.clone();
                self.tx.send(snapshot).expect("send snapshot");
            }
        }

        #[async_trait]
        impl Registry for WatchRegistry {
            async fn register(&self, instance: ServiceInstance) -> anyhow::Result<()> {
                self.current
                    .write()
                    .expect("registry lock poisoned")
                    .push(instance);
                Ok(())
            }

            async fn deregister(&self, _name: &str, addr: &str) -> anyhow::Result<()> {
                self.current
                    .write()
                    .expect("registry lock poisoned")
                    .retain(|instance| instance.addr != addr);
                Ok(())
            }

            async fn discover(&self, _name: &str) -> anyhow::Result<Vec<ServiceInstance>> {
                Ok(self.current.read().expect("registry lock poisoned").clone())
            }

            fn supports_watch(&self) -> bool {
                true
            }

            fn watch(&self, _name: &str) -> RegistryWatchFuture<'_> {
                Box::pin(async {
                    self.rx
                        .lock()
                        .expect("registry lock poisoned")
                        .take()
                        .ok_or_else(|| anyhow::anyhow!("watch already taken"))
                })
            }
        }

        let registry = WatchRegistry::new(vec![ServiceInstance::new("user", "127.0.0.1:8080")]);
        let resolver = CachedRegistryResolver::new(
            registry.clone(),
            crate::balance::FirstAvailableBalancer,
            Duration::from_secs(60),
        );

        let initial = resolver.discover("user").await.expect("discover");
        assert_eq!(initial[0].addr, "127.0.0.1:8080");

        registry.send_snapshot(vec![ServiceInstance::new("user", "127.0.0.1:8081")]);
        tokio::time::sleep(Duration::from_millis(20)).await;

        let watched = resolver.discover("user").await.expect("discover");
        assert_eq!(watched[0].addr, "127.0.0.1:8081");
        resolver.invalidate("user");
    }

    #[tokio::test]
    async fn cached_resolver_exposes_tracked_attempt_lifecycle() {
        let registry = MemoryRegistry::default();
        registry
            .register(ServiceInstance::new("user", "127.0.0.1:8080"))
            .await
            .expect("register");
        let resolver = CachedRegistryResolver::new(
            registry,
            EwmaP2cBalancer::default(),
            Duration::from_secs(60),
        );

        let lease = resolver
            .pick_tracked("user")
            .await
            .expect("pick")
            .expect("lease");
        let instance = lease.instance().clone();
        assert_eq!(
            resolver
                .ewma_balancer()
                .snapshot(&instance)
                .expect("state")
                .inflight,
            1
        );
        lease.finish(crate::balance::AttemptOutcome::Success);
        assert_eq!(
            resolver
                .ewma_balancer()
                .snapshot(&instance)
                .expect("state")
                .inflight,
            0
        );
        resolver.invalidate("user");
    }

    fn external_registry_config(kind: RegistryKind, endpoint: String) -> RegistryConfig {
        RegistryConfig {
            kind,
            endpoints: vec![endpoint],
            prefix: "/roze/services".to_string(),
            ttl_seconds: 10,
            renew_interval_secs: 2,
            user: None,
            pass: None,
            cert_file: None,
            cert_key_file: None,
            ca_cert_file: None,
            insecure_skip_verify: false,
        }
    }

    #[tokio::test]
    #[ignore = "requires ROZE_TEST_ETCD_ENDPOINT, for example http://127.0.0.1:12379"]
    async fn etcd_registry_registers_discovers_and_deregisters_against_real_service() {
        let endpoint =
            std::env::var("ROZE_TEST_ETCD_ENDPOINT").expect("ROZE_TEST_ETCD_ENDPOINT is required");
        let config = external_registry_config(RegistryKind::Etcd, endpoint);
        let registry = EtcdRegistry::new(&config);
        let name = format!("roze-test-etcd-{}", std::process::id());
        let addr = "127.0.0.1:18080";
        let mut instance = ServiceInstance::new(&name, addr);
        instance.weight = 3;
        instance
            .metadata
            .insert("version".to_string(), "integration".to_string());

        registry.register(instance).await.expect("register");
        let instances = registry.discover(&name).await.expect("discover");
        assert_eq!(instances.len(), 1);
        assert_eq!(instances[0].addr, addr);
        assert_eq!(instances[0].weight, 3);
        assert_eq!(
            instances[0].metadata.get("version").map(String::as_str),
            Some("integration")
        );

        registry.deregister(&name, addr).await.expect("deregister");
        let instances = registry
            .discover(&name)
            .await
            .expect("discover after deregister");
        assert!(instances.is_empty());
    }

    #[tokio::test]
    #[ignore = "requires ROZE_TEST_CONSUL_ENDPOINT, for example http://127.0.0.1:18500"]
    async fn consul_registry_registers_discovers_and_deregisters_against_real_service() {
        let endpoint = std::env::var("ROZE_TEST_CONSUL_ENDPOINT")
            .expect("ROZE_TEST_CONSUL_ENDPOINT is required");
        let config = external_registry_config(RegistryKind::Consul, endpoint);
        let registry = ConsulRegistry::new(&config);
        let name = format!("roze-test-consul-{}", std::process::id());
        let addr = "127.0.0.1:18081";
        let mut instance = ServiceInstance::new(&name, addr);
        instance.weight = 5;
        instance
            .metadata
            .insert("version".to_string(), "integration".to_string());

        registry.register(instance).await.expect("register");
        tokio::time::sleep(Duration::from_millis(200)).await;
        let instances = registry.discover(&name).await.expect("discover");
        assert_eq!(instances.len(), 1);
        assert_eq!(instances[0].addr, addr);
        assert_eq!(instances[0].weight, 5);
        assert_eq!(
            instances[0].metadata.get("version").map(String::as_str),
            Some("integration")
        );

        registry.deregister(&name, addr).await.expect("deregister");
        let instances = registry
            .discover(&name)
            .await
            .expect("discover after deregister");
        assert!(instances.is_empty());
    }
}
