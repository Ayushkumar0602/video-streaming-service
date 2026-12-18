//! Cross-pod cluster control-plane synchronization (`Postgres LISTEN/NOTIFY` + in-process bus).

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
const RECONNECT_BASE_MS: u64 = 500;
const RECONNECT_MAX_MS: u64 = 30_000;
static BACKOFF_JITTER_SEQ: AtomicU64 = AtomicU64::new(1);

fn next_reconnect_backoff(attempt: u32) -> Duration {
    let shift = attempt.min(6);
    let base_ms = RECONNECT_BASE_MS
        .saturating_mul(1u64 << shift)
        .min(RECONNECT_MAX_MS);
    let half_ms = (base_ms / 2).max(1);
    let seq = BACKOFF_JITTER_SEQ.fetch_add(1, Ordering::Relaxed);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos() as u64)
        .unwrap_or(0);
    let mut x = seq ^ nanos.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^= x >> 31;
    let jitter_ms = x % half_ms;
    if base_ms >= RECONNECT_MAX_MS {
        // Equal jitter [RECONNECT_MAX_MS / 2, RECONNECT_MAX_MS) prevents reconnect thundering herds at cap.
        Duration::from_millis((RECONNECT_MAX_MS / 2).saturating_add(jitter_ms))
    } else {
        Duration::from_millis(base_ms.saturating_add(jitter_ms))
    }
}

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

const MAX_PG_NOTIFY_PAYLOAD_BYTES: usize = 7900;

fn serialize_notify_payload(origin_instance_id: &str, event: &ClusterEvent) -> CoreResult<String> {
    let payload = serde_json::to_string(&NotifyPayload::Envelope {
        origin_instance_id: origin_instance_id.to_string(),
        event: event.clone(),
    })
    .map_err(|err| CoreError::External(format!("failed to serialize cluster event: {err}")))?;
    if payload.len() > MAX_PG_NOTIFY_PAYLOAD_BYTES {
        return Err(CoreError::Validation(format!(
            "cluster notify payload ({} bytes) exceeds safe PostgreSQL pg_notify cap ({MAX_PG_NOTIFY_PAYLOAD_BYTES} bytes)",
            payload.len()
        )));
    }
    Ok(payload)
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
            let mut reconnect_attempt: u32 = 0;
            loop {
                if shutdown.is_cancelled() {
                    break;
                }
                match PgListener::connect_with(&listener_pool).await {
                    Ok(mut listener) => {
                        if let Err(err) = listener.listen(PG_CONTROL_CHANNEL).await {
                            warn!(error = %err, "failed to LISTEN on postgres control channel");
                        } else {
                            reconnect_attempt = 0;
                            info!(
                                channel = PG_CONTROL_CHANNEL,
                                "postgres cluster control bus listener active"
                            );
                            // Trigger full catch-up resync (policies, storage profiles, auth keys, caches)
                            // on initial connect and explicit reconnect.
                            let _ = listener_tx.send(ClusterEvent::ControlBusResynced);
                            loop {
                                tokio::select! {
                                    biased;
                                    _ = shutdown.cancelled() => return,
                                    msg = listener.try_recv() => match msg {
                                        Ok(Some(notification)) => {
                                            reconnect_attempt = 0;
                                            if let Some(ev) = should_forward_notify_payload(
                                                notification.payload(),
                                                &self_instance_id,
                                            ) {
                                                let _ = listener_tx.send(ev);
                                            }
                                        }
                                        Ok(None) => {
                                            // sqlx 0.8 PgListener eagerly reconnected after a socket drop;
                                            // force full state catch-up so missed revocations/cancels cannot stick.
                                            warn!("postgres control bus listener reconnected after stream gap; resyncing caches");
                                            let _ = listener_tx.send(ClusterEvent::ControlBusResynced);
                                        }
                                        Err(err) => {
                                            warn!(error = %err, "postgres control bus listener disconnected; reconnecting");
                                            break;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Err(err) => {
                        warn!(error = %err, "failed to connect postgres control bus listener; retrying");
                    }
                }
                let backoff = next_reconnect_backoff(reconnect_attempt);
                reconnect_attempt = reconnect_attempt.saturating_add(1);
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = tokio::time::sleep(backoff) => {}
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
        let payload = serialize_notify_payload(&self.instance_id, &event)?;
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

    #[test]
    fn reconnect_backoff_is_exponential_capped_and_jittered() {
        let d0 = next_reconnect_backoff(0);
        let d3 = next_reconnect_backoff(3);
        let d20 = next_reconnect_backoff(20);
        assert!(d0 >= Duration::from_millis(500) && d0 < Duration::from_millis(750));
        assert!(d3 >= Duration::from_millis(4000) && d3 < Duration::from_millis(6000));
        assert!(d20 >= Duration::from_millis(RECONNECT_MAX_MS / 2));
        assert!(d20 < Duration::from_millis(RECONNECT_MAX_MS));

        let cap_samples: std::collections::HashSet<u128> = (0..16)
            .map(|_| next_reconnect_backoff(20).as_millis())
            .collect();
        assert!(
            cap_samples.len() > 1,
            "expected equal jitter [15s, 30s) variation at cap: {cap_samples:?}"
        );

        let samples: std::collections::HashSet<u128> = (0..16)
            .map(|_| next_reconnect_backoff(3).as_millis())
            .collect();
        assert!(
            samples.len() > 1,
            "expected jittered variation across samples: {samples:?}"
        );
    }

    #[test]
    fn control_bus_payload_exceeding_7900_bytes_rejected_safely() {
        let oversized = ClusterEvent::VideoInvalidated {
            video_id: "v".repeat(8000),
        };
        let err = serialize_notify_payload("pod-a", &oversized).unwrap_err();
        assert!(matches!(err, CoreError::Validation(_)));
    }
}
