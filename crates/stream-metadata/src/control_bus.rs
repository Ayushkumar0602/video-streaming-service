//! Cross-pod cluster control-plane synchronization (`Postgres LISTEN/NOTIFY` + in-process bus).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgListener;
use sqlx::PgPool;
use stream_core::{
    new_id, ClusterControlBus, ClusterEvent, CoreError, CoreResult, InProcessControlBus,
};
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

use crate::{map_sqlx_err, MetadataBackend};

const PG_CONTROL_CHANNEL: &str = "stream_control_events";

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum NotifyPayload {
    Envelope {
        origin_instance_id: String,
        event: ClusterEvent,
    },
    Legacy(ClusterEvent),
}

fn should_forward_notify_payload(raw: &str, self_instance_id: &str) -> Option<ClusterEvent> {
    let parsed: NotifyPayload = serde_json::from_str(raw).ok()?;
    match parsed {
        NotifyPayload::Envelope {
            origin_instance_id,
            event,
        } => {
            if origin_instance_id == self_instance_id {
                None
            } else {
                Some(event)
            }
        }
        NotifyPayload::Legacy(event) => Some(event),
    }
}

/// PostgreSQL `LISTEN/NOTIFY` implementation of [`ClusterControlBus`].
#[derive(Clone)]
pub struct PostgresNotifyControlBus {
    pool: PgPool,
    instance_id: String,
    tx: broadcast::Sender<ClusterEvent>,
}

impl std::fmt::Debug for PostgresNotifyControlBus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PostgresNotifyControlBus")
            .field("instance_id", &self.instance_id)
            .finish()
    }
}

impl PostgresNotifyControlBus {
    /// Connects a dedicated [`PgListener`] on `stream_control_events` and spawns a resilient
    /// reconnect loop forwarding remote pod notifications into an in-memory broadcast channel.
    pub fn spawn(pool: PgPool, shutdown: CancellationToken) -> Self {
        let instance_id = new_id();
        let (tx, _) = broadcast::channel(512);
        let listener_pool = pool.clone();
        let listener_tx = tx.clone();
        let self_instance_id = instance_id.clone();

        tokio::spawn(async move {
            loop {
                if shutdown.is_cancelled() {
                    break;
                }
                match PgListener::connect_with(&listener_pool).await {
                    Ok(mut listener) => {
                        if let Err(err) = listener.listen(PG_CONTROL_CHANNEL).await {
                            warn!(error = %err, "failed to LISTEN on postgres control channel");
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            continue;
                        }
                        info!(
                            channel = PG_CONTROL_CHANNEL,
                            "postgres cluster control bus listener active"
                        );
                        // Trigger catch-up sync for all subscribers on initial connect and reconnect.
                        let _ = listener_tx.send(ClusterEvent::RuntimePolicyChanged { version: 0 });
                        let _ = listener_tx.send(ClusterEvent::StorageProfileChanged {
                            profile_id: "*".to_string(),
                            version: 0,
                        });
                        let _ = listener_tx.send(ClusterEvent::AuthPolicyChanged { version: 0 });
                        loop {
                            tokio::select! {
                                biased;
                                _ = shutdown.cancelled() => return,
                                msg = listener.recv() => match msg {
                                    Ok(notification) => {
                                        if let Some(ev) = should_forward_notify_payload(
                                            notification.payload(),
                                            &self_instance_id,
                                        ) {
                                            let _ = listener_tx.send(ev);
                                        }
                                    }
                                    Err(err) => {
                                        warn!(error = %err, "postgres control bus listener disconnected; reconnecting");
                                        break;
                                    }
                                }
                            }
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, "failed to connect postgres control bus listener; retrying");
                    }
                }
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_secs(2)) => {}
                }
            }
        });

        Self {
            pool,
            instance_id,
            tx,
        }
    }
}

#[async_trait]
impl ClusterControlBus for PostgresNotifyControlBus {
    async fn publish(&self, event: ClusterEvent) -> CoreResult<()> {
        let payload = serde_json::to_string(&NotifyPayload::Envelope {
            origin_instance_id: self.instance_id.clone(),
            event: event.clone(),
        })
        .map_err(|err| CoreError::External(format!("failed to serialize cluster event: {err}")))?;
        sqlx::query("SELECT pg_notify($1, $2)")
            .bind(PG_CONTROL_CHANNEL)
            .bind(payload)
            .execute(&self.pool)
            .await
            .map_err(map_sqlx_err)?;
        // Also wake local listeners synchronously without waiting on PgListener roundtrip.
        let _ = self.tx.send(event);
        Ok(())
    }

    fn subscribe(&self) -> broadcast::Receiver<ClusterEvent> {
        self.tx.subscribe()
    }
}

/// Builds the backend-appropriate [`ClusterControlBus`] (`PostgresNotifyControlBus` for Postgres,
/// [`InProcessControlBus`] for SQLite).
pub fn connect_control_bus(
    backend: &MetadataBackend,
    shutdown: CancellationToken,
) -> Arc<dyn ClusterControlBus> {
    match backend {
        MetadataBackend::Sqlite(_) => Arc::new(InProcessControlBus::default()),
        MetadataBackend::Postgres(pg) => {
            Arc::new(PostgresNotifyControlBus::spawn(pg.pool().clone(), shutdown))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_bus_ignores_self_echo() {
        let ev = ClusterEvent::StorageProfileChanged {
            profile_id: "p1".into(),
            version: 2,
        };
        let payload = serde_json::to_string(&NotifyPayload::Envelope {
            origin_instance_id: "pod-a".into(),
            event: ev.clone(),
        })
        .unwrap();
        assert!(should_forward_notify_payload(&payload, "pod-a").is_none());
        assert_eq!(
            should_forward_notify_payload(&payload, "pod-b"),
            Some(ev.clone())
        );

        let legacy = serde_json::to_string(&ev).unwrap();
        assert_eq!(should_forward_notify_payload(&legacy, "pod-a"), Some(ev));
    }

    #[test]
    fn cluster_event_runtime_policy_changed_roundtrips_pg_notify_json() {
        let event = ClusterEvent::RuntimePolicyChanged { version: 7 };
        let payload = serde_json::to_string(&event).unwrap();
        assert_eq!(payload, r#"{"type":"runtime_policy_changed","version":7}"#);
        let decoded: ClusterEvent = serde_json::from_str(&payload).unwrap();
        assert_eq!(decoded, event);

        let profile_event = ClusterEvent::StorageProfileChanged {
            profile_id: "r2".into(),
            version: 3,
        };
        let profile_payload = serde_json::to_string(&profile_event).unwrap();
        let profile_decoded: ClusterEvent = serde_json::from_str(&profile_payload).unwrap();
        assert_eq!(profile_decoded, profile_event);
    }
}
