//! RabbitMQ publisher and consumer for the Roze message envelope.

use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{bail, ensure, Context as _};
use async_trait::async_trait;
use futures_util::StreamExt as _;
use lapin::{
    options::{
        BasicAckOptions, BasicConsumeOptions, BasicNackOptions, BasicPublishOptions,
        BasicQosOptions, ConfirmSelectOptions, ExchangeDeclareOptions, QueueBindOptions,
        QueueDeclareOptions,
    },
    types::{AMQPValue, FieldTable},
    BasicProperties, Channel, Confirmation, Connection, ConnectionProperties, ExchangeKind,
};
use roze_mq::{Delivery, Message, Publisher, Subscriber};
use serde::{Deserialize, Serialize};
use tokio::sync::broadcast;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct RabbitMqConfig {
    pub exchange: String,
    pub group: String,
    pub prefetch: u16,
    pub dead_letter_exchange: Option<String>,
}

impl Default for RabbitMqConfig {
    fn default() -> Self {
        Self {
            exchange: "roze.events".into(),
            group: "roze".into(),
            prefetch: 32,
            dead_letter_exchange: None,
        }
    }
}

#[derive(Clone)]
pub struct RabbitMq {
    connection: Arc<Connection>,
    publisher: Channel,
    config: RabbitMqConfig,
}

impl RabbitMq {
    /// Connect and declare a durable direct exchange. Supply the broker URL from a secret.
    pub async fn connect(url: &str, config: RabbitMqConfig) -> anyhow::Result<Self> {
        validate_segment(&config.exchange)?;
        validate_segment(&config.group)?;
        ensure!(config.prefetch > 0, "RabbitMQ prefetch must be nonzero");
        if let Some(exchange) = &config.dead_letter_exchange {
            validate_segment(exchange)?;
            ensure!(
                exchange != &config.exchange,
                "RabbitMQ dead-letter exchange must be distinct from the publishing exchange"
            );
        }
        let connection =
            Connection::connect(url, ConnectionProperties::default().enable_auto_recover())
                .await
                .map_err(|_| anyhow::anyhow!("failed to connect to RabbitMQ"))?;
        let publisher = connection.create_channel().await?;
        publisher
            .exchange_declare(
                config.exchange.as_str().into(),
                ExchangeKind::Direct,
                ExchangeDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                FieldTable::default(),
            )
            .await?;
        publisher
            .confirm_select(ConfirmSelectOptions::default())
            .await?;
        Ok(Self {
            connection: Arc::new(connection),
            publisher,
            config,
        })
    }

    /// Provision a group's queue and binding before publishing events to a new topic.
    pub async fn declare_topic(&self, topic: &str) -> anyhow::Result<()> {
        let channel = self.connection.create_channel().await?;
        self.declare_queue(&channel, topic).await?;
        channel
            .close(200, "topic declaration finished".into())
            .await?;
        Ok(())
    }

    async fn declare_queue(&self, channel: &Channel, topic: &str) -> anyhow::Result<String> {
        validate_segment(topic)?;
        // Length prefixes disambiguate names containing separators across exchanges and groups.
        let queue = format!(
            "roze.{}-{}.{}-{}.{topic}",
            self.config.exchange.len(),
            self.config.exchange,
            self.config.group.len(),
            self.config.group
        );
        ensure!(queue.len() <= 255, "RabbitMQ queue name exceeds 255 bytes");
        let mut arguments = FieldTable::default();
        if let Some(exchange) = &self.config.dead_letter_exchange {
            arguments.insert(
                "x-dead-letter-exchange".into(),
                AMQPValue::LongString(exchange.as_str().into()),
            );
        }
        channel
            .queue_declare(
                queue.as_str().into(),
                QueueDeclareOptions {
                    durable: true,
                    ..Default::default()
                },
                arguments,
            )
            .await?;
        channel
            .queue_bind(
                queue.as_str().into(),
                self.config.exchange.as_str().into(),
                topic.into(),
                QueueBindOptions::default(),
                FieldTable::default(),
            )
            .await?;
        Ok(queue)
    }
}

#[async_trait]
impl Publisher for RabbitMq {
    async fn publish(&self, mut message: Message) -> anyhow::Result<()> {
        validate_segment(&message.topic)?;
        if let Some(available_at) = message.available_at_millis {
            let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
            ensure!(
                u128::from(available_at) <= now,
                "RabbitMQ publisher requires delayed events to be scheduled before publishing"
            );
        }
        message.ensure_trace_id();
        let data = serde_json::to_vec(&message).context("encode Roze RabbitMQ envelope")?;
        let confirmation = self
            .publisher
            .basic_publish(
                self.config.exchange.as_str().into(),
                message.topic.as_str().into(),
                BasicPublishOptions {
                    mandatory: true,
                    ..Default::default()
                },
                &data,
                BasicProperties::default()
                    .with_content_type("application/json".into())
                    .with_delivery_mode(2),
            )
            .await?
            .await?;
        match confirmation {
            Confirmation::Ack(None) => Ok(()),
            Confirmation::Ack(Some(_)) | Confirmation::Nack(Some(_)) => {
                bail!("RabbitMQ event was unroutable: {}", message.topic)
            }
            _ => bail!("RabbitMQ did not confirm the event"),
        }
    }
}

#[async_trait]
impl Subscriber for RabbitMq {
    async fn subscribe(&self, topic: &str) -> anyhow::Result<broadcast::Receiver<Delivery>> {
        let channel = self.connection.create_channel().await?;
        let queue = self.declare_queue(&channel, topic).await?;
        channel
            .basic_qos(self.config.prefetch, BasicQosOptions::default())
            .await?;
        let mut consumer = channel
            .basic_consume(
                queue.as_str().into(),
                "".into(),
                BasicConsumeOptions::default(),
                FieldTable::default(),
            )
            .await?;
        let group = self.config.group.clone();
        let topic = topic.to_string();
        let (sender, receiver) = broadcast::channel(usize::from(self.config.prefetch));
        let connection = self.connection.clone();
        tokio::spawn(async move {
            let _connection = connection;
            while let Some(delivery) = tokio::select! {
                _ = sender.closed() => None,
                delivery = consumer.next() => delivery,
            } {
                let delivery = match delivery {
                    Ok(delivery) => delivery,
                    Err(error) => {
                        tracing::warn!(%topic, %group, %error, "RabbitMQ consumer stream ended");
                        break;
                    }
                };
                let mut message: Message = match serde_json::from_slice(&delivery.data) {
                    Ok(message) => message,
                    Err(_) => {
                        if delivery
                            .acker
                            .nack(BasicNackOptions::default())
                            .await
                            .is_err()
                        {
                            break;
                        }
                        tracing::warn!(%topic, %group, "RabbitMQ rejected an invalid Roze envelope");
                        continue;
                    }
                };
                message.topic.clone_from(&topic);
                message.group = Some(group.clone());
                message.ensure_trace_id();
                let acker = delivery.acker;
                let nacker = acker.clone();
                let delivery = Delivery::from_handlers(
                    message,
                    move || {
                        let acker = acker.clone();
                        async move {
                            ensure!(
                                acker.ack(BasicAckOptions::default()).await?,
                                "RabbitMQ delivery is no longer active"
                            );
                            Ok(())
                        }
                    },
                    move || {
                        let acker = nacker.clone();
                        async move {
                            ensure!(
                                acker.nack(BasicNackOptions::default()).await?,
                                "RabbitMQ delivery is no longer active"
                            );
                            Ok(())
                        }
                    },
                );
                if sender.send(delivery).is_err() {
                    break;
                }
            }
            let _ = channel.close(200, "Roze subscriber closed".into()).await;
        });
        Ok(receiver)
    }
}

fn validate_segment(value: &str) -> anyhow::Result<()> {
    ensure!(
        !value.is_empty() && value.len() <= 255 && !value.contains('\0'),
        "RabbitMQ exchange, group, and topic must contain 1 to 255 bytes without NUL"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use lapin::options::{ExchangeDeleteOptions, QueueDeleteOptions};
    use std::time::Duration;

    #[tokio::test]
    #[ignore = "requires ROZE_TEST_RABBITMQ_URL for a RabbitMQ test vhost"]
    async fn rabbitmq_confirms_publishes_and_settles_deliveries() -> anyhow::Result<()> {
        let url = std::env::var("ROZE_TEST_RABBITMQ_URL")
            .context("set ROZE_TEST_RABBITMQ_URL for a RabbitMQ test vhost")?;
        let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
        let exchange = format!("roze.integration.{}.{nonce}", std::process::id());
        let config = RabbitMqConfig {
            exchange: exchange.clone(),
            group: "integration".into(),
            prefetch: 1,
            dead_letter_exchange: None,
        };
        let broker = tokio::time::timeout(Duration::from_secs(10), RabbitMq::connect(&url, config))
            .await??;
        let channel = broker.connection.create_channel().await?;
        let mut queue = None;
        let exercise = tokio::time::timeout(Duration::from_secs(20), async {
            let missing = broker
                .publish(Message::new("unbound", serde_json::json!({})))
                .await;
            ensure!(
                missing.is_err_and(|error| error.to_string().contains("unroutable")),
                "the broker should return mandatory messages without a binding"
            );
            queue = Some(broker.declare_queue(&channel, "orders").await?);
            let mut deliveries = broker.subscribe("orders").await?;
            for (number, ack) in [(1, true), (2, false)] {
                let message = Message::new("orders", serde_json::json!({"number": number}));
                let expected = message.event_id.clone();
                broker.publish(message).await?;
                let delivery = deliveries.recv().await?;
                ensure!(
                    delivery.message().event_id == expected,
                    "wrong RabbitMQ event"
                );
                ensure!(
                    delivery.message().group.as_deref() == Some("integration"),
                    "wrong RabbitMQ consumption group"
                );
                if ack {
                    delivery.ack().await?;
                    ensure!(delivery.is_acked(), "RabbitMQ delivery did not acknowledge");
                } else {
                    delivery.nack().await?;
                    ensure!(delivery.is_nacked(), "RabbitMQ delivery did not reject");
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
        let cleanup_queue = if let Some(queue) = queue {
            channel
                .queue_delete(queue.into(), QueueDeleteOptions::default())
                .await
                .map(|_| ())
        } else {
            Ok(())
        };
        let cleanup_exchange = broker
            .publisher
            .exchange_delete(exchange.into(), ExchangeDeleteOptions::default())
            .await;
        cleanup_queue.context("delete temporary RabbitMQ queue")?;
        cleanup_exchange.context("delete temporary RabbitMQ exchange")?;
        exercise?
    }
}
