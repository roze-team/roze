use std::{
    collections::BTreeMap,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    time::Duration,
};

use anyhow::{bail, ensure, Context};
use async_trait::async_trait;
use futures_util::StreamExt;
use reqwest::{Client, StatusCode, Url};
use serde::Deserialize;
use tokio::sync::mpsc;

use super::{Registry, RegistryWatchFuture, ServiceInstance};

const SERVICE_ACCOUNT_DIR: &str = "/var/run/secrets/kubernetes.io/serviceaccount";
const MAX_WATCH_EVENT_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone)]
pub(crate) struct KubernetesRegistry {
    client: Client,
    endpoint_slices: Url,
    token_file: PathBuf,
    service: String,
    port: Option<u16>,
}

impl KubernetesRegistry {
    pub(crate) fn in_cluster(target: &str) -> anyhow::Result<Self> {
        let (namespace, service, port) = parse_target(target)?;
        let host = std::env::var("KUBERNETES_SERVICE_HOST")
            .context("Kubernetes API host is unavailable")?;
        let api_port = std::env::var("KUBERNETES_SERVICE_PORT_HTTPS")
            .or_else(|_| std::env::var("KUBERNETES_SERVICE_PORT"))
            .unwrap_or_else(|_| "443".to_string())
            .parse::<u16>()
            .context("invalid Kubernetes API port")?;
        let mut endpoint_slices = Url::parse("https://kubernetes.default.svc")?;
        if let Ok(ip) = host.parse::<IpAddr>() {
            endpoint_slices
                .set_ip_host(ip)
                .map_err(|_| anyhow::anyhow!("invalid Kubernetes API host"))?;
        } else {
            endpoint_slices
                .set_host(Some(&host))
                .context("invalid Kubernetes API host")?;
        }
        endpoint_slices
            .set_port(Some(api_port))
            .map_err(|_| anyhow::anyhow!("invalid Kubernetes API port"))?;
        endpoint_slices.set_path(&format!(
            "/apis/discovery.k8s.io/v1/namespaces/{namespace}/endpointslices"
        ));
        let service_account = PathBuf::from(SERVICE_ACCOUNT_DIR);
        let ca = std::fs::read(service_account.join("ca.crt"))
            .context("read Kubernetes service account CA")?;
        let client = Client::builder()
            .add_root_certificate(reqwest::Certificate::from_pem(&ca)?)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(40))
            .build()?;
        Ok(Self {
            client,
            endpoint_slices,
            token_file: service_account.join("token"),
            service: service.to_string(),
            port,
        })
    }

    pub(crate) fn service_name(&self) -> &str {
        &self.service
    }

    async fn request(
        &self,
        verb: &str,
        query: &[(&str, &str)],
    ) -> anyhow::Result<reqwest::Response> {
        let token = tokio::fs::read_to_string(&self.token_file)
            .await
            .context("read Kubernetes service account token")?;
        let token = token.trim();
        ensure!(
            !token.is_empty(),
            "Kubernetes service account token is empty"
        );
        let selector = format!("kubernetes.io/service-name={}", self.service);
        let response = self
            .client
            .get(self.endpoint_slices.clone())
            .bearer_auth(token)
            .query(&[("labelSelector", selector.as_str())])
            .query(query)
            .send()
            .await?;
        match response.status() {
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                bail!("Kubernetes API denied EndpointSlice {verb} for {}; check the service account's {verb} permission on discovery.k8s.io/endpointslices", self.service)
            }
            StatusCode::GONE => bail!("Kubernetes EndpointSlice resource version expired"),
            status if status.is_success() => Ok(response),
            status => bail!("Kubernetes EndpointSlice {verb} returned HTTP {status}"),
        }
    }

    async fn list(&self) -> anyhow::Result<(BTreeMap<String, EndpointSlice>, String)> {
        let mut slices = BTreeMap::new();
        let mut continuation = String::new();
        loop {
            let page: SliceList = self
                .request("list", &[("limit", "500"), ("continue", &continuation)])
                .await?
                .json()
                .await?;
            for slice in page.items {
                slices.insert(slice.metadata.name.clone(), slice);
            }
            ensure!(
                page.metadata.continuation.is_empty() || page.metadata.continuation != continuation,
                "Kubernetes EndpointSlice pagination did not advance"
            );
            continuation = page.metadata.continuation;
            if continuation.is_empty() {
                ensure!(
                    !page.metadata.resource_version.is_empty(),
                    "Kubernetes EndpointSlice list has no resource version"
                );
                return Ok((slices, page.metadata.resource_version));
            }
        }
    }

    fn instances(&self, slices: &BTreeMap<String, EndpointSlice>) -> Vec<ServiceInstance> {
        let mut addresses = BTreeMap::new();
        for slice in slices.values() {
            let port = self.port.or_else(|| {
                slice.ports.iter().find_map(|port| {
                    (port.protocol.as_deref().unwrap_or("TCP") == "TCP")
                        .then_some(port.port)
                        .flatten()
                        .filter(|port| *port != 0)
                })
            });
            let Some(port) = port else {
                continue;
            };
            for endpoint in &slice.endpoints {
                if endpoint.conditions.ready.unwrap_or(true)
                    && endpoint.conditions.terminating != Some(true)
                {
                    for address in &endpoint.addresses {
                        if let Ok(ip) = address.parse::<IpAddr>() {
                            addresses.insert(SocketAddr::new(ip, port), endpoint.zone.clone());
                        }
                    }
                }
            }
        }
        addresses
            .into_iter()
            .map(|(address, zone)| {
                let mut instance = ServiceInstance::new(&self.service, address.to_string());
                if let Some(zone) = zone {
                    instance.metadata.insert("zone".into(), zone);
                }
                instance
            })
            .collect()
    }

    async fn watch_once(
        &self,
        sender: &mpsc::UnboundedSender<Vec<ServiceInstance>>,
        last: &mut Option<Vec<ServiceInstance>>,
    ) -> anyhow::Result<()> {
        let (mut slices, resource_version) = self.list().await?;
        self.publish(&slices, sender, last);
        let mut stream = self
            .request(
                "watch",
                &[
                    ("watch", "true"),
                    ("resourceVersion", &resource_version),
                    ("timeoutSeconds", "30"),
                ],
            )
            .await?
            .bytes_stream();
        let mut pending = Vec::new();
        while let Some(chunk) = stream.next().await {
            let chunk = chunk?;
            for line in chunk.split_inclusive(|byte| *byte == b'\n') {
                ensure!(
                    pending.len() + line.len() <= MAX_WATCH_EVENT_BYTES,
                    "Kubernetes EndpointSlice watch event exceeded size limit"
                );
                pending.extend_from_slice(line);
                if !line.ends_with(b"\n") {
                    continue;
                }
                if pending.iter().any(|byte| !byte.is_ascii_whitespace()) {
                    match serde_json::from_slice::<SliceEvent>(&pending)? {
                        SliceEvent::Added(slice) | SliceEvent::Modified(slice) => {
                            slices.insert(slice.metadata.name.clone(), slice);
                        }
                        SliceEvent::Deleted(slice) => {
                            slices.remove(&slice.metadata.name);
                        }
                        SliceEvent::Error { code } => {
                            bail!("Kubernetes watch returned status {code}")
                        }
                    }
                    self.publish(&slices, sender, last);
                }
                pending.clear();
            }
        }
        Ok(())
    }

    fn publish(
        &self,
        slices: &BTreeMap<String, EndpointSlice>,
        sender: &mpsc::UnboundedSender<Vec<ServiceInstance>>,
        last: &mut Option<Vec<ServiceInstance>>,
    ) {
        let next = self.instances(slices);
        if last.as_ref() != Some(&next) {
            let _ = sender.send(next.clone());
            *last = Some(next);
        }
    }
}

#[async_trait]
impl Registry for KubernetesRegistry {
    async fn register(&self, _instance: ServiceInstance) -> anyhow::Result<()> {
        bail!("Kubernetes EndpointSlices are managed by Kubernetes")
    }

    async fn deregister(&self, _name: &str, _addr: &str) -> anyhow::Result<()> {
        bail!("Kubernetes EndpointSlices are managed by Kubernetes")
    }

    async fn discover(&self, _name: &str) -> anyhow::Result<Vec<ServiceInstance>> {
        let (slices, _) = self.list().await?;
        Ok(self.instances(&slices))
    }

    fn supports_watch(&self) -> bool {
        true
    }

    fn watch(&self, _name: &str) -> RegistryWatchFuture<'_> {
        let registry = self.clone();
        Box::pin(async move {
            let (sender, receiver) = mpsc::unbounded_channel();
            tokio::spawn(async move {
                let mut last = None;
                loop {
                    tokio::select! {
                        _ = sender.closed() => break,
                        result = registry.watch_once(&sender, &mut last) => {
                            if let Err(error) = result {
                                tracing::warn!(service = %registry.service, error = %error, "Kubernetes EndpointSlice watch will reconnect");
                            }
                        }
                    }
                    tokio::select! {
                        _ = sender.closed() => break,
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                    }
                }
            });
            Ok(receiver)
        })
    }
}

fn parse_target(target: &str) -> anyhow::Result<(&str, &str, Option<u16>)> {
    let (namespace, service) = target
        .split_once('/')
        .context("expected k8s://namespace/service[:port]")?;
    let (service, port) = match service.split_once(':') {
        Some((service, port)) => {
            let port = port
                .parse::<u16>()
                .context("invalid Kubernetes target port")?;
            ensure!(port != 0, "Kubernetes target port must be nonzero");
            (service, Some(port))
        }
        None => (service, None),
    };
    ensure!(
        valid_label(namespace) && valid_label(service),
        "invalid Kubernetes namespace or service name"
    );
    Ok((namespace, service, port))
}

fn valid_label(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 63
        && !name.starts_with('-')
        && !name.ends_with('-')
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

#[derive(Deserialize)]
struct SliceList {
    metadata: ListMetadata,
    items: Vec<EndpointSlice>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListMetadata {
    resource_version: String,
    #[serde(default, rename = "continue")]
    continuation: String,
}

#[derive(Deserialize)]
struct EndpointSlice {
    metadata: SliceMetadata,
    #[serde(default)]
    ports: Vec<SlicePort>,
    #[serde(default)]
    endpoints: Vec<SliceEndpoint>,
}

#[derive(Deserialize)]
struct SliceMetadata {
    name: String,
}

#[derive(Deserialize)]
struct SlicePort {
    port: Option<u16>,
    protocol: Option<String>,
}

#[derive(Deserialize)]
struct SliceEndpoint {
    zone: Option<String>,
    addresses: Vec<String>,
    #[serde(default)]
    conditions: SliceConditions,
}

#[derive(Default, Deserialize)]
struct SliceConditions {
    terminating: Option<bool>,
    ready: Option<bool>,
}

#[derive(Deserialize)]
#[serde(tag = "type", content = "object", rename_all = "UPPERCASE")]
enum SliceEvent {
    Added(EndpointSlice),
    Modified(EndpointSlice),
    Deleted(EndpointSlice),
    Error { code: u16 },
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore = "requires a Kubernetes pod with EndpointSlice list/watch RBAC and a dedicated test service"]
    async fn real_kubernetes_endpoint_slice_list_and_watch() -> anyhow::Result<()> {
        let target = std::env::var("ROZE_TEST_KUBE_TARGET")?;
        let initial = std::env::var("ROZE_TEST_KUBE_INITIAL_ADDR")?;
        let updated = std::env::var("ROZE_TEST_KUBE_UPDATED_ADDR")?;
        ensure!(
            initial != updated,
            "EndpointSlice test addresses must differ"
        );
        let registry = KubernetesRegistry::in_cluster(&target)?;
        let mut changes = registry.watch(registry.service_name()).await?;
        let first = tokio::time::timeout(Duration::from_secs(20), changes.recv())
            .await?
            .context("EndpointSlice watch closed")?;
        ensure!(
            first
                .iter()
                .map(|instance| instance.addr.as_str())
                .eq([initial.as_str()]),
            "unexpected EndpointSlice address list"
        );
        println!("EndpointSlice list verified; update the dedicated test slice");
        tokio::time::timeout(Duration::from_secs(60), async {
            while let Some(instances) = changes.recv().await {
                if instances
                    .iter()
                    .map(|instance| instance.addr.as_str())
                    .eq([updated.as_str()])
                {
                    return Ok(());
                }
            }
            anyhow::bail!("EndpointSlice watch closed before the updated address arrived")
        })
        .await?
    }

    #[test]
    fn accepts_a_namespace_and_service_with_optional_port() {
        assert_eq!(
            parse_target("default/order").unwrap(),
            ("default", "order", None)
        );
        assert_eq!(
            parse_target("orders/order-rpc:8080").unwrap(),
            ("orders", "order-rpc", Some(8080))
        );
        for invalid in [
            "order",
            "default/order:0",
            "default/order/other",
            "../order",
            "default/order?token=x",
        ] {
            assert!(parse_target(invalid).is_err(), "{invalid}");
        }
    }

    #[tokio::test]
    async fn merges_slices_and_updates_routes_from_watch_events() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint_slices =
            Url::parse(&format!("http://{}/slices", listener.local_addr().unwrap())).unwrap();
        let token = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(token.path(), "test-token\n").unwrap();
        let registry = KubernetesRegistry {
            client: Client::builder().no_proxy().build().unwrap(),
            endpoint_slices,
            token_file: token.path().into(),
            service: "order".to_string(),
            port: None,
        };
        let slice_a = r#"{"metadata":{"name":"a"},"ports":[{"port":8080}],"endpoints":[{"addresses":["10.0.0.1"]},{"addresses":["10.0.0.9"],"conditions":{"ready":false}}]}"#;
        let slice_b = r#"{"metadata":{"name":"b"},"ports":[{"port":8080}],"endpoints":[{"addresses":["10.0.0.1","fd00::2"],"zone":"east"},{"addresses":["10.0.0.2"],"conditions":{"terminating":true}}]}"#;
        let server = tokio::spawn(async move {
            let list = format!(
                r#"{{"metadata":{{"resourceVersion":"10"}},"items":[{slice_a},{slice_b}]}}"#
            );
            let watch = format!("{{\"type\":\"DELETED\",\"object\":{slice_b}}}\n{{\"type\":\"DELETED\",\"object\":{slice_a}}}\n");
            for (response, query) in [(list, "limit=500"), (watch, "resourceVersion=10")] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buffer = Vec::new();
                while !buffer.ends_with(b"\r\n\r\n") {
                    buffer.push(stream.read_u8().await.unwrap());
                }
                let request = String::from_utf8(buffer).unwrap();
                assert!(request.contains("labelSelector=kubernetes.io%2Fservice-name%3Dorder"));
                assert!(request.contains(query));
                assert!(request
                    .to_ascii_lowercase()
                    .contains("authorization: bearer test-token"));
                stream.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{response}", response.len()).as_bytes()).await.unwrap();
            }
        });
        let (sender, mut receiver) = mpsc::unbounded_channel();
        tokio::time::timeout(
            Duration::from_secs(5),
            registry.watch_once(&sender, &mut None),
        )
        .await
        .unwrap()
        .unwrap();
        let addresses = |instances: Vec<ServiceInstance>| {
            instances
                .into_iter()
                .map(|instance| instance.addr)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            addresses({
                let first = receiver.try_recv().unwrap();
                assert_eq!(first[1].metadata["zone"], "east");
                first
            }),
            ["10.0.0.1:8080", "[fd00::2]:8080"]
        );
        assert_eq!(addresses(receiver.try_recv().unwrap()), ["10.0.0.1:8080"]);
        assert!(receiver.try_recv().unwrap().is_empty());
        server.await.unwrap();
    }
}
