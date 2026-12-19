//! Permanent built-in DTN BPv7 service handling incoming `dtn://<station>/senml` bundles.

use bytes::Bytes;
use hardy_async::async_trait;
use hardy_bpa::services::{Result as ServiceResult, Service, ServiceSink, StatusNotify};
use hardy_bpa::stream::{Receiver, Segment, buffer_stream};
use hardy_bpv7::bundle::Id;
use hardy_bpv7::eid::Eid;
use hardy_bpv7::parse::parse;
use hardy_bpv7::status_report::ReasonCode;
use std::sync::Arc;
use time::OffsetDateTime;
use tokio::sync::OnceCell;
use tracing::{debug, info, warn};

use super::manager::SenmlManager;
use super::parser::{MAX_SENML_PAYLOAD_BYTES, parse_senml_payload};
use dtnpm_core::security::{AuthStatus, DirectionalKeyStore, VerifyPolicy, verify_parsed_bundle};
use dtnpm_core::service_tracker::ServiceTracker;

/// Generous upper bound on BPv7 bundle envelope overhead around a 1 MiB SenML payload.
const MAX_SENML_BUNDLE_BYTES: u64 = (MAX_SENML_PAYLOAD_BYTES as u64) + 64 * 1024;

/// Permanent DTN BPv7 service for receiving, authenticating and ingesting SenML sensor telemetry.
#[derive(Clone)]
pub struct SenmlService {
    manager: SenmlManager,
    _service_tracker: ServiceTracker,
    keystore: Arc<DirectionalKeyStore>,
    sink: Arc<OnceCell<Box<dyn ServiceSink>>>,
}

impl SenmlService {
    /// Creates a new `SenmlService` bound to manager, service tracker and keystore.
    pub fn new(
        manager: SenmlManager,
        service_tracker: ServiceTracker,
        keystore: Arc<DirectionalKeyStore>,
    ) -> Self {
        Self {
            manager,
            _service_tracker: service_tracker,
            keystore,
            sink: Arc::new(OnceCell::new()),
        }
    }

    async fn handle_delivered_bundle(&self, data: Bytes) -> ServiceResult<()> {
        let Ok(parsed) = parse(data) else {
            debug!("SenmlService: failed to parse delivered bundle");
            return Ok(());
        };

        // BPSec verification
        let auth_status = verify_parsed_bundle(&parsed, &self.keystore);
        let policy = self.keystore.get_policy();
        if policy == VerifyPolicy::Strict && auth_status != AuthStatus::Valid {
            warn!(
                auth_status = ?auth_status,
                "SenmlService: dropping delivered bundle due to strict policy without valid BPSec signature"
            );
            return Ok(());
        } else if policy == VerifyPolicy::Warn && auth_status != AuthStatus::Valid {
            warn!(
                auth_status = ?auth_status,
                "SenmlService: accepting delivered bundle under warn policy without valid BPSec signature"
            );
        }

        let bundle = &parsed.bundle;
        let source_eid = &bundle.primary.id.source;

        if source_eid.is_null() || bundle.primary.flags.is_admin_record {
            debug!("SenmlService: ignoring null source or administrative bundle");
            return Ok(());
        }

        // Extract payload block (#1)
        let Some(payload_slice) = bundle
            .blocks
            .get(&1)
            .and_then(|block| block.payload(&parsed.data))
        else {
            debug!("SenmlService: delivered bundle has no payload block");
            return Ok(());
        };

        let creation_time_ms = bundle
            .primary
            .id
            .timestamp
            .as_datetime()
            .unwrap_or_else(OffsetDateTime::now_utc)
            .unix_timestamp_nanos()
            / 1_000_000;

        match parse_senml_payload(payload_slice, creation_time_ms as i64) {
            Ok(records) => {
                if records.is_empty() {
                    debug!("SenmlService: parsed empty SenML records list");
                    return Ok(());
                }

                info!(
                    "SenmlService: ingesting {} SenML records from {}",
                    records.len(),
                    source_eid
                );

                match self.manager.storage().insert_records(&records) {
                    Ok(points) => {
                        self.manager.broadcast_points(points);
                    }
                    Err(e) => {
                        warn!("SenmlService: failed to insert SenML records into SQLite: {e}");
                    }
                }
            }
            Err(e) => {
                debug!("SenmlService: failed to parse payload as SenML: {e}");
            }
        }

        Ok(())
    }
}

#[async_trait]
impl Service for SenmlService {
    async fn on_register(&self, _source: &Eid, sink: Box<dyn ServiceSink>) {
        let _ = self.sink.set(sink);
        debug!("SenmlService registered with BPA");
    }

    async fn on_unregister(&self) {
        debug!("SenmlService unregistered from BPA");
    }

    async fn on_status_notify(
        &self,
        _bundle_id: &Id,
        _from: &Eid,
        _kind: StatusNotify,
        _reason: ReasonCode,
        _timestamp: Option<OffsetDateTime>,
    ) {
    }

    async fn on_deliver(
        &self,
        bundle_id: &Id,
        _expiry: OffsetDateTime,
        total_len: u64,
        stream: &mut dyn Receiver<Segment>,
    ) -> ServiceResult<()> {
        debug!("SenmlService on_deliver called for bundle_id={bundle_id:?}, len={total_len}");
        if total_len > MAX_SENML_BUNDLE_BYTES {
            warn!(
                bundle_id = ?bundle_id,
                total_len,
                max_bundle_bytes = MAX_SENML_BUNDLE_BYTES,
                "SenmlService: dropping incoming bundle before buffering because total_len exceeds SenML limit"
            );
            return Ok(());
        }
        let data = buffer_stream(stream, total_len).await?;
        self.handle_delivered_bundle(data).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::SenmlStorage;
    use dtnpm_core::MockBpa;
    use dtnpm_core::security::{Direction, KeyEntry, sign_bundle_with_key};
    use hardy_bpa::stream::RecvError;
    use hardy_bpv7::builder::Builder;
    use hardy_bpv7::creation_timestamp::CreationTimestamp;
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;
    use tracing::instrument::WithSubscriber;

    fn make_senml_service(keystore: Arc<DirectionalKeyStore>) -> (SenmlService, SenmlManager) {
        let storage = SenmlStorage::new(None, None).unwrap();
        let manager = SenmlManager::new(storage);
        let bpa = Arc::new(MockBpa::new("dtn://stata/"));
        let tracker = ServiceTracker::new(bpa);
        (
            SenmlService::new(manager.clone(), tracker, keystore),
            manager,
        )
    }

    fn build_senml_bundle(src: &str, dst: &str, payload: &[u8]) -> Vec<u8> {
        let src_eid: Eid = src.parse().unwrap();
        let dst_eid: Eid = dst.parse().unwrap();
        let (_bundle, raw) = Builder::new(src_eid, dst_eid)
            .with_lifetime(Duration::from_secs(3600))
            .with_payload(payload.to_vec().into())
            .build(CreationTimestamp::now())
            .unwrap();
        raw.into_vec()
    }

    #[tokio::test]
    async fn strict_policy_rejects_unsigned_missing_key_and_invalid_accepts_valid() {
        let keystore = Arc::new(DirectionalKeyStore::empty());
        keystore.set_policy(VerifyPolicy::Strict).unwrap();
        let valid_secret = b"senml_inbound_secret_key_32_byte".to_vec();
        keystore
            .add_key(
                Direction::Inbound,
                "dtn://f4jxq/*".to_string(),
                valid_secret.clone(),
                None,
            )
            .unwrap();

        let (service, manager) = make_senml_service(keystore);
        let payload = br#"[{"bn":"urn:dtn:s:","n":"temp","v":21.5}]"#;

        // 1. Unsigned bundle must be dropped
        let unsigned = build_senml_bundle("dtn://f4jxq/senml", "dtn://stata/senml", payload);
        service
            .handle_delivered_bundle(Bytes::from(unsigned.clone()))
            .await
            .unwrap();
        assert!(manager.storage().list_metrics().unwrap().is_empty());

        // 2. MissingKey bundle must be dropped
        let unknown_raw = build_senml_bundle("dtn://unknown/senml", "dtn://stata/senml", payload);
        let unknown_parsed = parse(Bytes::from(unknown_raw.clone())).unwrap();
        let unknown_key = KeyEntry {
            id: "u1".into(),
            direction: Direction::Outbound,
            pattern: "dtn://stata/*".into(),
            label: None,
            secret: b"other_secret_key_32_bytes_123456".to_vec(),
            created_at: "now".into(),
        };
        let missing_signed =
            sign_bundle_with_key(&unknown_parsed.bundle, &unknown_raw, &unknown_key, None).unwrap();
        service
            .handle_delivered_bundle(Bytes::from(missing_signed))
            .await
            .unwrap();
        assert!(manager.storage().list_metrics().unwrap().is_empty());

        // 3. Invalid signature must be dropped
        let parsed = parse(Bytes::from(unsigned.clone())).unwrap();
        let wrong_key = KeyEntry {
            id: "bad".into(),
            direction: Direction::Outbound,
            pattern: "dtn://stata/*".into(),
            label: None,
            secret: b"wrong_secret_key_32_bytes_123456".to_vec(),
            created_at: "now".into(),
        };
        let invalid_signed =
            sign_bundle_with_key(&parsed.bundle, &unsigned, &wrong_key, None).unwrap();
        service
            .handle_delivered_bundle(Bytes::from(invalid_signed))
            .await
            .unwrap();
        assert!(manager.storage().list_metrics().unwrap().is_empty());

        // 4. Valid signature must be accepted
        let good_key = KeyEntry {
            id: "good".into(),
            direction: Direction::Outbound,
            pattern: "dtn://stata/*".into(),
            label: None,
            secret: valid_secret,
            created_at: "now".into(),
        };
        let valid_signed =
            sign_bundle_with_key(&parsed.bundle, &unsigned, &good_key, None).unwrap();
        service
            .handle_delivered_bundle(Bytes::from(valid_signed))
            .await
            .unwrap();
        assert_eq!(manager.storage().list_metrics().unwrap().len(), 1);
    }

    #[derive(Debug, Clone)]
    struct CapturedEvent {
        level: tracing::Level,
        fields: BTreeMap<String, String>,
    }

    struct FieldRecorder(BTreeMap<String, String>);

    impl tracing::field::Visit for FieldRecorder {
        fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
            self.0.insert(field.name().to_string(), value.to_string());
        }

        fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
            self.0
                .insert(field.name().to_string(), format!("{value:?}"));
        }
    }

    struct CapturingSubscriber {
        events: Arc<Mutex<Vec<CapturedEvent>>>,
    }

    impl CapturingSubscriber {
        fn new() -> (Self, Arc<Mutex<Vec<CapturedEvent>>>) {
            let events = Arc::new(Mutex::new(Vec::new()));
            (
                Self {
                    events: Arc::clone(&events),
                },
                events,
            )
        }
    }

    impl tracing::Subscriber for CapturingSubscriber {
        fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            let mut recorder = FieldRecorder(BTreeMap::new());
            event.record(&mut recorder);
            if let Ok(mut guard) = self.events.lock() {
                guard.push(CapturedEvent {
                    level: *event.metadata().level(),
                    fields: recorder.0,
                });
            }
        }

        fn enter(&self, _span: &tracing::span::Id) {}

        fn exit(&self, _span: &tracing::span::Id) {}
    }

    fn sign_senml_bundle(raw: &[u8], secret: &[u8]) -> Vec<u8> {
        let parsed = parse(Bytes::from(raw.to_vec())).unwrap();
        let key = KeyEntry {
            id: "test-key".into(),
            direction: Direction::Outbound,
            pattern: "dtn://stata/*".into(),
            label: None,
            secret: secret.to_vec(),
            created_at: "now".into(),
        };
        sign_bundle_with_key(&parsed.bundle, raw, &key, None).unwrap()
    }

    async fn deliver_capturing_warns(service: &SenmlService, raw: Vec<u8>) -> Vec<CapturedEvent> {
        let (subscriber, events) = CapturingSubscriber::new();
        service
            .handle_delivered_bundle(Bytes::from(raw))
            .with_subscriber(subscriber)
            .await
            .unwrap();
        events
            .lock()
            .unwrap()
            .iter()
            .filter(|ev| ev.level == tracing::Level::WARN)
            .cloned()
            .collect()
    }

    #[tokio::test]
    async fn warn_policy_logs_and_accepts_unverified_while_ignore_stays_silent() {
        let valid_secret = b"senml_inbound_secret_key_32_byte";
        let wrong_secret = b"wrong_secret_key_32_bytes_123456";

        // 1. VerifyPolicy::Warn: warns on Unsigned, MissingKey, Invalid; silent on Valid; accepts all
        let warn_keystore = Arc::new(DirectionalKeyStore::empty());
        warn_keystore.set_policy(VerifyPolicy::Warn).unwrap();
        warn_keystore
            .add_key(
                Direction::Inbound,
                "dtn://f4jxq/*".to_string(),
                valid_secret.to_vec(),
                None,
            )
            .unwrap();
        let (warn_service, warn_manager) = make_senml_service(warn_keystore);

        let unsigned_raw = build_senml_bundle(
            "dtn://f4jxq/senml",
            "dtn://stata/senml",
            br#"[{"bn":"urn:dtn:s:","n":"volt_unsigned","v":13.8}]"#,
        );
        let missing_base = build_senml_bundle(
            "dtn://unknown/senml",
            "dtn://stata/senml",
            br#"[{"bn":"urn:dtn:s:","n":"volt_missing","v":13.7}]"#,
        );
        let missing_raw = sign_senml_bundle(&missing_base, valid_secret);
        let invalid_base = build_senml_bundle(
            "dtn://f4jxq/senml",
            "dtn://stata/senml",
            br#"[{"bn":"urn:dtn:s:","n":"volt_invalid","v":13.6}]"#,
        );
        let invalid_raw = sign_senml_bundle(&invalid_base, wrong_secret);
        let valid_base = build_senml_bundle(
            "dtn://f4jxq/senml",
            "dtn://stata/senml",
            br#"[{"bn":"urn:dtn:s:","n":"volt_valid","v":13.9}]"#,
        );
        let valid_raw = sign_senml_bundle(&valid_base, valid_secret);

        for (raw, expected_status) in [
            (unsigned_raw, "Unsigned"),
            (missing_raw, "MissingKey"),
            (invalid_raw, "Invalid"),
        ] {
            let warns = deliver_capturing_warns(&warn_service, raw).await;
            assert_eq!(
                warns.len(),
                1,
                "VerifyPolicy::Warn should emit one WARN for {expected_status}, got {warns:?}"
            );
            assert_eq!(
                warns[0].fields.get("auth_status").map(String::as_str),
                Some(expected_status)
            );
            assert!(
                warns[0]
                    .fields
                    .get("message")
                    .is_some_and(|m| m.contains("warn policy")),
                "unexpected warn message: {:?}",
                warns[0].fields.get("message")
            );
        }

        let valid_warns = deliver_capturing_warns(&warn_service, valid_raw).await;
        assert!(
            valid_warns.is_empty(),
            "VerifyPolicy::Warn must not emit WARN for valid signature, got {valid_warns:?}"
        );
        assert_eq!(
            warn_manager.storage().list_metrics().unwrap().len(),
            4,
            "VerifyPolicy::Warn should accept all four bundles"
        );

        // 2. VerifyPolicy::Ignore: accepts silently without WARN logs
        let ignore_keystore = Arc::new(DirectionalKeyStore::empty());
        ignore_keystore.set_policy(VerifyPolicy::Ignore).unwrap();
        ignore_keystore
            .add_key(
                Direction::Inbound,
                "dtn://f4jxq/*".to_string(),
                valid_secret.to_vec(),
                None,
            )
            .unwrap();
        let (ignore_service, ignore_manager) = make_senml_service(ignore_keystore);

        let ignore_unsigned = build_senml_bundle(
            "dtn://f4jxq/senml",
            "dtn://stata/senml",
            br#"[{"bn":"urn:dtn:s:","n":"ign_unsigned","v":12.4}]"#,
        );
        let ignore_invalid_base = build_senml_bundle(
            "dtn://f4jxq/senml",
            "dtn://stata/senml",
            br#"[{"bn":"urn:dtn:s:","n":"ign_invalid","v":12.5}]"#,
        );
        let ignore_invalid = sign_senml_bundle(&ignore_invalid_base, wrong_secret);

        for raw in [ignore_unsigned, ignore_invalid] {
            let warns = deliver_capturing_warns(&ignore_service, raw).await;
            assert!(
                warns.is_empty(),
                "VerifyPolicy::Ignore must stay silent, got {warns:?}"
            );
        }
        assert_eq!(
            ignore_manager.storage().list_metrics().unwrap().len(),
            2,
            "VerifyPolicy::Ignore should accept bundles silently"
        );
    }

    struct TrackingRejectStream {
        recv_called: Arc<AtomicBool>,
    }

    #[async_trait]
    impl Receiver<Segment> for TrackingRejectStream {
        async fn recv(&mut self) -> core::result::Result<Segment, RecvError> {
            self.recv_called.store(true, Ordering::SeqCst);
            Err(RecvError)
        }
    }

    #[tokio::test]
    async fn on_deliver_rejects_oversized_bundle_before_buffering_stream() {
        let keystore = Arc::new(DirectionalKeyStore::empty());
        let (service, _manager) = make_senml_service(keystore);
        let recv_called = Arc::new(AtomicBool::new(false));
        let mut stream = TrackingRejectStream {
            recv_called: recv_called.clone(),
        };
        let raw = build_senml_bundle("dtn://f4jxq/senml", "dtn://stata/senml", b"[]");
        let parsed = parse(Bytes::from(raw)).unwrap();

        service
            .on_deliver(
                &parsed.bundle.primary.id,
                OffsetDateTime::now_utc(),
                MAX_SENML_BUNDLE_BYTES + 1,
                &mut stream,
            )
            .await
            .unwrap();

        assert!(
            !recv_called.load(Ordering::SeqCst),
            "buffer_stream must not pull segments when total_len exceeds SenML limit"
        );
    }
}
