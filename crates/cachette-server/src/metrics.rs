use std::collections::HashMap;
use std::time::Duration;

use cachette_core::auth::TrustTier;
use cachette_core::key::CacheProtocol;
use cachette_store::CacheStore;
use http::StatusCode;
use metrics::{Counter, Gauge, Histogram, Key, Level, Metadata, Recorder};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};

const PROTOCOLS: [CacheProtocol; 6] = [
    CacheProtocol::Gradle,
    CacheProtocol::Sccache,
    CacheProtocol::Turbo,
    CacheProtocol::BazelAc,
    CacheProtocol::BazelCas,
    CacheProtocol::Action,
];
const TIERS: [Option<TrustTier>; 3] = [None, Some(TrustTier::Blessed), Some(TrustTier::Swarm)];
const STATUSES: [u16; 19] = [
    200, 201, 202, 204, 207, 400, 401, 403, 404, 405, 408, 409, 411, 413, 415, 422, 429, 500, 503,
];

#[derive(Debug)]
pub(crate) struct Metrics {
    handle: PrometheusHandle,
    requests: HashMap<(CacheProtocol, Option<TrustTier>, u16), Counter>,
    latency: HashMap<CacheProtocol, Histogram>,
    read: HashMap<CacheProtocol, Counter>,
    written: HashMap<CacheProtocol, Counter>,
    blessed_evictions: Counter,
    swarm_evictions: Counter,
    pub(crate) connections: Gauge,
    pub(crate) transfers: Gauge,
    pub(crate) turbo_hits: Counter,
    pub(crate) turbo_misses: Counter,
    pub(crate) claims: Counter,
    pub(crate) supersedes: Counter,
    pub(crate) flakes: Counter,
}

impl Metrics {
    pub(crate) fn new() -> Self {
        let recorder = PrometheusBuilder::new().build_recorder();
        let meta = Metadata::new(module_path!(), Level::INFO, Some(module_path!()));
        let counter = |name| recorder.register_counter(&Key::from_name(name), &meta);
        let gauge = |name| recorder.register_gauge(&Key::from_name(name), &meta);
        let mut requests = HashMap::new();
        let mut latency = HashMap::new();
        let mut read = HashMap::new();
        let mut written = HashMap::new();
        for protocol in PROTOCOLS {
            let key = |name| Key::from_parts(name, &[("protocol", protocol.as_str())]);
            latency.insert(
                protocol,
                recorder.register_histogram(&key("cachette_request_duration_seconds"), &meta),
            );
            read.insert(
                protocol,
                recorder.register_counter(&key("cachette_read_bytes_total"), &meta),
            );
            written.insert(
                protocol,
                recorder.register_counter(&key("cachette_written_bytes_total"), &meta),
            );
            for tier in TIERS {
                for status in STATUSES.into_iter().chain([0]) {
                    let labels = [
                        ("protocol", protocol.to_string()),
                        ("tier", tier.map_or("none", TrustTier::as_str).to_owned()),
                        (
                            "status",
                            if status == 0 {
                                "other".to_owned()
                            } else {
                                status.to_string()
                            },
                        ),
                    ];
                    let handle = recorder.register_counter(
                        &Key::from_parts("cachette_requests_total", &labels),
                        &meta,
                    );
                    requests.insert((protocol, tier, status), handle);
                }
            }
        }
        let eviction = |tier: TrustTier| {
            recorder.register_counter(
                &Key::from_parts("cachette_evictions_total", &[("tier", tier.as_str())]),
                &meta,
            )
        };
        Self {
            handle: recorder.handle(),
            requests,
            latency,
            read,
            written,
            blessed_evictions: eviction(TrustTier::Blessed),
            swarm_evictions: eviction(TrustTier::Swarm),
            connections: gauge("cachette_connections"),
            transfers: gauge("cachette_transfers"),
            turbo_hits: counter("cachette_turbo_hits_total"),
            turbo_misses: counter("cachette_turbo_misses_total"),
            claims: counter("cachette_claims_total"),
            supersedes: counter("cachette_supersedes_total"),
            flakes: counter("cachette_flakes_total"),
        }
    }

    pub(crate) fn request(
        &self,
        protocol: CacheProtocol,
        tier: Option<TrustTier>,
        status: StatusCode,
        elapsed: Duration,
    ) {
        let status = status.as_u16();
        let counters = &self.requests;
        if let Some(counter) = counters
            .get(&(protocol, tier, status))
            .or_else(|| counters.get(&(protocol, tier, 0)))
        {
            counter.increment(1);
        }
        if let Some(histogram) = self.latency.get(&protocol) {
            histogram.record(elapsed.as_secs_f64());
        }
    }

    pub(crate) fn read(&self, protocol: CacheProtocol, bytes: usize) {
        if let Some(counter) = self.read.get(&protocol) {
            counter.increment(u64::try_from(bytes).unwrap_or_default());
        }
    }

    pub(crate) fn written(&self, protocol: CacheProtocol, bytes: u64) {
        if let Some(counter) = self.written.get(&protocol) {
            counter.increment(bytes);
        }
    }

    pub(crate) fn render(&self, store: &CacheStore) -> String {
        self.blessed_evictions
            .absolute(store.eviction_count(TrustTier::Blessed));
        self.swarm_evictions
            .absolute(store.eviction_count(TrustTier::Swarm));
        self.handle.render()
    }
}
