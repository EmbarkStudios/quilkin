use corrosion::persistent::mutator::BroadcastingTransactor;
use eyre::ContextCompat;
use std::sync::Arc;

use crate::{
    config::{Config, filter::CachedFilterChain},
    net::SessionPool,
    signal::ShutdownHandler,
    tls::{parse_pem_cert, parse_pem_key, read_pem_file, validate_pem_cert, validate_pem_key},
};

/// The long name of the flag that allows empty datagrams, without the dashes
///
/// Shared so the log that points operators at it can't name a flag that was
/// since renamed.
pub const ALLOW_EMPTY_PACKETS_FLAG: &str = "service.udp.allow-empty-packets";

// The long names of the TLS flags, without the dashes. Shared so the error
// that tells operators which pair to supply can't name a flag that was since
// renamed.
const TLS_CERT_FLAG: &str = "service.tls.cert";
const TLS_KEY_FLAG: &str = "service.tls.key";
const TLS_CERT_PATH_FLAG: &str = "service.tls.cert-path";
const TLS_KEY_PATH_FLAG: &str = "service.tls.key-path";
const TLS_CLIENT_CA_PATH_FLAG: &str = "service.tls.client-ca-path";
const TLS_CLIENT_AUTH_FLAG: &str = "service.tls.client-auth";

/// Whether the mds and xds services ask a connecting peer for a certificate.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum ClientAuth {
    /// Serve any peer, without asking for a certificate.
    None,
    /// Ask for a certificate, and verify one that is offered, but serve a peer
    /// that offers none.
    Optional,
    /// Serve only a peer that presents a certificate signed by the client CA.
    Required,
}

/// Re-reads the mds and xds listener's TLS materials from the files they came
/// from.
struct TlsReloader {
    cert: std::path::PathBuf,
    key: std::path::PathBuf,
    client_ca: Option<std::path::PathBuf>,
    client_auth_optional: bool,
}

/// Names this listener in the reload logs and metrics.
const SUBJECT: &str = "xds and mds listener";

impl TlsReloader {
    fn materials(&self) -> crate::Result<quilkin_xds::server::TlsMaterials> {
        Ok(quilkin_xds::server::TlsMaterials {
            cert: read_pem_file(&self.cert, TLS_CERT_PATH_FLAG, validate_pem_cert)?,
            key: read_pem_file(&self.key, TLS_KEY_PATH_FLAG, validate_pem_key)?,
            client_ca: self
                .client_ca
                .as_deref()
                .map(|ca| read_pem_file(ca, TLS_CLIENT_CA_PATH_FLAG, validate_pem_cert))
                .transpose()?,
            client_auth_optional: self.client_auth_optional,
        })
    }

    /// The files this reads, which are the ones worth watching.
    fn paths(&self) -> Vec<std::path::PathBuf> {
        [Some(&self.cert), Some(&self.key), self.client_ca.as_ref()]
            .into_iter()
            .flatten()
            .cloned()
            .collect()
    }

    /// Serves new connections with whatever is on disk whenever it changes.
    fn spawn(
        self,
        tls: quilkin_xds::server::TlsIdentity,
        shutdown: tokio::sync::watch::Receiver<()>,
    ) -> crate::Result<()> {
        let paths = self.paths();

        crate::tls::spawn_reload(SUBJECT.into(), paths, shutdown, move || {
            let materials = self.materials()?;
            tls.reload(&materials)?;
            Ok(materials.cert)
        })
    }
}

#[derive(Debug, clap::Parser)]
#[command(next_help_heading = "Service Options")]
pub struct Service {
    /// The identifier for an instance. Defaults to $HOSTNAME if unset, or a UUID4 if $HOSTNAME is
    /// empty.
    #[arg(long = "service.id", env = "QUILKIN_SERVICE_ID")]
    pub id: Option<String>,
    /// Whether to serve mDS requests.
    #[arg(
        long = "service.mds",
        env = "QUILKIN_SERVICE_MDS",
        default_value_t = false,
        hide = true
    )]
    mds_enabled: bool,
    /// The TCP port to listen to serve xDS requests.
    #[clap(
        long = "service.mds.port",
        env = "QUILKIN_SERVICE_MDS_PORT",
        default_value_t = 7900,
        hide = true
    )]
    mds_port: u16,
    /// Whether to serve UDP requests.
    #[arg(
        long = "service.phoenix",
        env = "QUILKIN_SERVICE_PHOENIX",
        default_value_t = false
    )]
    phoenix_enabled: bool,
    /// The UDP port to listen for UDP packets.
    #[clap(
        long = "service.phoenix.port",
        env = "QUILKIN_SERVICE_PHOENIX_PORT",
        default_value_t = 7600
    )]
    phoenix_port: u16,
    /// Whether to serve UDP requests.
    #[arg(
        long = "service.qcmp",
        env = "QUILKIN_SERVICE_QCMP",
        default_value_t = false
    )]
    qcmp_enabled: bool,
    /// The UDP port to listen for UDP packets.
    #[clap(
        long = "service.qcmp.port",
        env = "QUILKIN_SERVICE_QCMP_PORT",
        default_value_t = 7600
    )]
    qcmp_port: u16,
    /// How many QCMP replies a single source address may be sent per second,
    /// or 0 to not limit them.
    ///
    /// QCMP is answered for anyone, like ICMP, so this is what keeps the
    /// service from being used to reflect traffic at an address that didn't
    /// ask for it. On the XDP backend the budget is per worker, as the workers
    /// share no state, so a source steered across them can be answered more.
    #[clap(
        long = "service.qcmp.rate-limit",
        env = "QUILKIN_SERVICE_QCMP_RATE_LIMIT",
        default_value_t = 256
    )]
    pub qcmp_rate_limit: u32,
    /// Whether to serve UDP requests.
    #[arg(
        long = "service.udp",
        env = "QUILKIN_SERVICE_UDP",
        default_value_t = false
    )]
    udp_enabled: bool,
    /// The UDP port to listen for UDP packets.
    #[clap(
        long = "service.udp.port",
        env = "QUILKIN_SERVICE_UDP_PORT",
        default_value_t = 7777
    )]
    udp_port: u16,
    #[clap(flatten)]
    pub xdp: XdpOptions,
    /// Amount of UDP workers to run.
    #[clap(long = "service.udp.workers", env = "QUILKIN_SERVICE_UDP_WORKERS", default_value_t = std::num::NonZeroUsize::new(num_cpus::get()).unwrap())]
    pub udp_workers: std::num::NonZeroUsize,
    /// Maximum number of concurrent UDP sessions. New sessions are rejected with a
    /// metric increment once the limit is reached, preventing unbounded memory growth.
    #[clap(
        long = "service.udp.sessions.limit",
        env = "QUILKIN_SERVICE_UDP_SESSIONS_LIMIT",
        default_value_t = 5_000
    )]
    pub udp_session_limit: usize,
    /// Forward datagrams that carry no payload. They are dropped by default,
    /// since each one a client sends costs a session and an upstream send.
    #[clap(
        long = ALLOW_EMPTY_PACKETS_FLAG,
        env = "QUILKIN_SERVICE_UDP_ALLOW_EMPTY_PACKETS",
        default_value_t = false
    )]
    pub udp_allow_empty_packets: bool,
    /// The number of entries allocated in a ring buffer for receives
    #[clap(
        long = "service.udp.ringbuffer.len",
        env = "QUILKIN_SERVICE_UDP_RING_BUFFER_LEN",
        default_value_t = 2048
    )]
    pub udp_ring_buffer: u16,
    /// The number of entries allocated in a ring buffer for receives per session
    #[clap(
        long = "service.udp.session.ringbuffer.len",
        env = "QUILKIN_SERVICE_UDP_SESSION_RING_BUFFER_LEN",
        default_value_t = 256
    )]
    pub session_pool_ring_buffer: u16,
    #[clap(flatten)]
    pub session_metrics: SessionMetricsCli,
    /// The UDP I/O backend to use.
    /// auto selects the best available: kernel (XDP) -> completion (io-uring) -> poll (epoll).
    #[clap(
        long = "service.udp.backend",
        env = "QUILKIN_SERVICE_UDP_BACKEND",
        default_value = "auto"
    )]
    udp_backend: crate::net::io::UdpBackend,
    /// Whether to serve xDS requests.
    #[arg(
        long = "service.xds",
        env = "QUILKIN_SERVICE_XDS",
        default_value_t = false,
        hide = true
    )]
    xds_enabled: bool,
    /// The TCP port to listen to serve xDS requests.
    #[clap(
        long = "service.xds.port",
        env = "QUILKIN_SERVICE_XDS_PORT",
        default_value_t = 7800,
        hide = true
    )]
    xds_port: u16,
    /// Whether to serve xDS and/or mDS requests.
    #[arg(
        long = "service.grpc",
        env = "QUILKIN_SERVICE_GRPC",
        default_value_t = false,
        hide = true
    )]
    grpc_enabled: bool,
    /// A PEM encoded certificate, if supplied, applies to the mds and xds service(s)
    ///
    /// Pair with `--service.tls.key`. The path pair is the alternative; the two
    /// pairs cannot be mixed.
    #[clap(
        long = TLS_CERT_FLAG,
        env = "QUILKIN_SERVICE_TLS_CERT",
        value_parser = parse_pem_cert,
        // PEM opens with `-----BEGIN`, which clap reads as a flag otherwise.
        allow_hyphen_values = true,
        hide = true
    )]
    tls_cert: Option<String>,
    /// The private key for the cert
    #[clap(
        long = TLS_KEY_FLAG,
        env = "QUILKIN_SERVICE_TLS_KEY",
        value_parser = parse_pem_key,
        // PEM opens with `-----BEGIN`, which clap reads as a flag otherwise.
        allow_hyphen_values = true,
        hide = true
    )]
    tls_key: Option<String>,
    /// Path to a PEM encoded certificate, if supplied, applies to the mds and xds service(s)
    ///
    /// Pair with `--service.tls.key-path`.
    #[clap(
        long = TLS_CERT_PATH_FLAG,
        env = "QUILKIN_SERVICE_TLS_CERT_PATH",
        hide = true
    )]
    tls_cert_path: Option<std::path::PathBuf>,
    /// Path to the private key for the cert
    #[clap(
        long = TLS_KEY_PATH_FLAG,
        env = "QUILKIN_SERVICE_TLS_KEY_PATH",
        hide = true
    )]
    tls_key_path: Option<std::path::PathBuf>,
    /// Path to a PEM encoded CA bundle that connecting proxies and agents are verified against.
    ///
    /// Supplying this requires a client certificate unless
    /// `--service.tls.client-auth` says otherwise.
    #[clap(
        long = TLS_CLIENT_CA_PATH_FLAG,
        env = "QUILKIN_SERVICE_TLS_CLIENT_CA_PATH",
        hide = true
    )]
    tls_client_ca_path: Option<std::path::PathBuf>,
    /// Whether a connecting peer has to present a certificate.
    #[clap(
        long = TLS_CLIENT_AUTH_FLAG,
        env = "QUILKIN_SERVICE_TLS_CLIENT_AUTH",
        hide = true
    )]
    tls_client_auth: Option<ClientAuth>,

    // START CORROSION OPTIONS
    #[clap(
        long = "service.corrosion.port",
        env = "QUILKIN_SERVICE_CORROSION_PORT",
        default_value_t = 7901
    )]
    corrosion_port: u16,

    /// Path to the root directory where the `SQLite` databases are stored
    ///
    /// If not specified, defaults to `$TMPDIR/quilkin_db`
    #[clap(
        long = "service.corrosion.db-path",
        env = "QUILKIN_SERVICE_CORROSION_DB_PATH"
    )]
    corrosion_db_path: Option<camino::Utf8PathBuf>,

    /// The time in seconds that servers can be kept in the database if there are no contributors (agents) for that server
    ///
    /// If not specified, defaults to 10m
    #[clap(
        long = "service.corrosion.server-reap",
        env = "QUILKIN_SERVICE_CORROSION_SERVER_REAP"
    )]
    corrosion_server_reap: Option<u32>,

    /// Maximum database size as a page count (default page size: 4 KiB, so 262144 = 1 GiB).
    /// When set, `SQLite` returns `SQLITE_FULL` instead of exhausting disk.
    /// The volume must have more free space than (`max_page_count` * 4096) + `journal_size_limit`.
    #[clap(
        long = "service.corrosion.max-page-count",
        env = "QUILKIN_SERVICE_CORROSION_MAX_PAGE_COUNT"
    )]
    corrosion_max_page_count: Option<u64>,

    /// Maximum WAL file size in bytes left on disk after a checkpoint.
    /// Prevents unbounded WAL growth when checkpoints lag behind writes.
    #[clap(
        long = "service.corrosion.journal-size-limit",
        env = "QUILKIN_SERVICE_CORROSION_JOURNAL_SIZE_LIMIT"
    )]
    corrosion_journal_size_limit: Option<u64>,

    /// How long, in seconds, a deleted server's `CRDT` tombstone is kept before it is
    /// collected. `0` disables collection, which lets the database grow without bound
    /// under server churn.
    ///
    /// Must exceed the time a partitioned relay can take to rejoin and converge, or that
    /// relay can resurrect a server deleted while it was away. If not specified, defaults to 1h.
    #[clap(
        long = "service.corrosion.tombstone-retention",
        env = "QUILKIN_SERVICE_CORROSION_TOMBSTONE_RETENTION"
    )]
    corrosion_tombstone_retention: Option<u64>,

    /// The port the corrosion gossip service listens on
    #[clap(
        long = "service.corrosion.gossip-port",
        env = "QUILKIN_SERVICE_CORROSION_GOSSIP_PORT",
        default_value_t = 7902
    )]
    corrosion_gossip_port: u16,

    /// Whether the corrosion gossip service is enabled, required if setting gossip endpoints
    ///
    /// Note that this will only spawn a service if `service.mds` and thus the corrosion service itself is also enabled
    #[clap(
        long = "service.corrosion.gossip-enable",
        env = "QUILKIN_SERVICE_CORROSION_GOSSIP_ENABLE"
    )]
    corrosion_gossip_enable: bool,

    /// Address of other Quilkin nodes to exchange corrosion database state with
    ///
    /// Note that an error will occur if endpoints are provided but `service.corrosion.gossip-enable` is not true, but
    /// it is possible to enable gossip without providing endpoints, allowing other services to connect to this instance
    /// and connect to the mesh that way
    #[clap(
        long = "service.corrosion.gossip-endpoints",
        env = "QUILKIN_SERVICE_CORROSION_GOSSIP_ENDPOINTS"
    )]
    corrosion_gossip_endpoints: Vec<crate::net::EndpointAddress>,

    // END CORROSION
    #[clap(long = "termination-timeout")]
    termination_timeout: Option<crate::cli::Duration>,
    #[clap(skip)]
    testing: bool,
    #[clap(skip)]
    xds_to_corrosion: Option<tokio::sync::mpsc::UnboundedReceiver<Vec<corrosion::api::Statement>>>,
}

pub type Finalizer = Box<dyn FnOnce() + Send>;

/// Options for the aggregation that turns per-session connection quality into
/// bounded metrics.
///
/// Per-player and per-ISP breakdowns can't be labels, so the proxy aggregates
/// them internally and exports a projection whose series count these options
/// bound.
#[derive(Debug, Clone, clap::Parser)]
#[command(next_help_heading = "Session Metrics Options")]
pub struct SessionMetricsCli {
    /// How often, in seconds, per-session connection quality is folded into
    /// metrics.
    #[clap(
        long = "service.udp.metrics.interval",
        env = "QUILKIN_SERVICE_UDP_METRICS_INTERVAL",
        default_value_t = 15
    )]
    pub interval_secs: u64,
    /// Fraction of sessions whose jitter is recorded into
    /// `quilkin_session_jitter_seconds` each interval.
    #[clap(
        long = "service.udp.metrics.sample-fraction",
        env = "QUILKIN_SERVICE_UDP_METRICS_SAMPLE_FRACTION",
        default_value_t = 1.0
    )]
    pub sample_fraction: f64,
    /// Number of client ASNs to report, largest first, with the rest counted
    /// under `asn="other"`. 0 disables per-ASN reporting.
    #[clap(
        long = "service.udp.metrics.top-asns",
        env = "QUILKIN_SERVICE_UDP_METRICS_TOP_ASNS",
        default_value_t = 32
    )]
    pub top_asns: usize,
    /// Jitter, in milliseconds, at or above which a session counts as degraded.
    #[clap(
        long = "service.udp.metrics.jitter-threshold-ms",
        env = "QUILKIN_SERVICE_UDP_METRICS_JITTER_THRESHOLD_MS",
        default_value_t = 30
    )]
    pub jitter_threshold_ms: u64,
    /// URL or file path of an IP database in mmdb format. When set, client
    /// metrics are labelled with the client's ASN and country.
    #[clap(
        long = "service.udp.telemetry.ip-database",
        env = "QUILKIN_SERVICE_UDP_TELEMETRY_IP_DATABASE"
    )]
    ip_database: Option<crate::net::maxmind_db::Source>,
    /// Deprecated, use `--service.udp.telemetry.ip-database`.
    #[clap(
        long = "provider.mmdb.endpoints",
        env = "QUILKIN_PROVIDERS_MMDB_ENDPOINTS",
        hide = true
    )]
    deprecated_mmdb_endpoints: Option<crate::net::maxmind_db::Source>,
}

impl SessionMetricsCli {
    /// The IP database source. `--service.udp.telemetry.ip-database` takes
    /// precedence over the deprecated `--provider.mmdb.endpoints`.
    fn ip_database(&self) -> Option<crate::net::maxmind_db::Source> {
        if self.deprecated_mmdb_endpoints.is_some() {
            tracing::warn!(
                "`--provider.mmdb.endpoints` (`QUILKIN_PROVIDERS_MMDB_ENDPOINTS`) is deprecated, use `--service.udp.telemetry.ip-database` (`QUILKIN_SERVICE_UDP_TELEMETRY_IP_DATABASE`) instead"
            );
        }

        self.ip_database
            .clone()
            .or_else(|| self.deprecated_mmdb_endpoints.clone())
    }
}

impl Default for SessionMetricsCli {
    fn default() -> Self {
        Self {
            interval_secs: 15,
            sample_fraction: 1.0,
            top_asns: 32,
            jitter_threshold_ms: 30,
            ip_database: None,
            deprecated_mmdb_endpoints: None,
        }
    }
}

impl From<&SessionMetricsCli> for crate::net::sessions::quality::AggregationConfig {
    fn from(cli: &SessionMetricsCli) -> Self {
        // Deliberately not clamped: `AggregationConfig::validate` rejects values
        // that would silently produce meaningless metrics
        Self {
            interval: std::time::Duration::from_secs(cli.interval_secs),
            sample_fraction: cli.sample_fraction,
            top_asns: cli.top_asns,
            jitter_threshold: std::time::Duration::from_millis(cli.jitter_threshold_ms),
        }
    }
}

pub struct ServicePorts {
    pub mds: Option<u16>,
    pub phoenix: Option<u16>,
    pub qcmp: Option<u16>,
    pub udp: Option<u16>,
    pub xds: Option<u16>,
    pub corrosion: Option<u16>,
}

impl Default for Service {
    fn default() -> Self {
        Self {
            id: None,
            mds_enabled: <_>::default(),
            mds_port: 7900,
            phoenix_enabled: <_>::default(),
            phoenix_port: 7600,
            qcmp_enabled: <_>::default(),
            qcmp_port: 7600,
            qcmp_rate_limit: 256,
            udp_enabled: <_>::default(),
            udp_port: 7777,
            udp_workers: std::num::NonZeroUsize::new(num_cpus::get()).unwrap(),
            session_metrics: <_>::default(),
            udp_session_limit: 10_000,
            udp_allow_empty_packets: false,
            udp_ring_buffer: 2048,
            session_pool_ring_buffer: 256,
            udp_backend: crate::net::io::UdpBackend::Auto,
            xds_enabled: <_>::default(),
            xds_port: 7800,
            grpc_enabled: false,
            xdp: <_>::default(),
            tls_cert: None,
            tls_key: None,
            tls_cert_path: None,
            tls_key_path: None,
            tls_client_ca_path: None,
            tls_client_auth: None,
            corrosion_port: 7901,
            corrosion_db_path: None,
            corrosion_server_reap: None,
            corrosion_max_page_count: None,
            corrosion_journal_size_limit: None,
            corrosion_tombstone_retention: None,
            corrosion_gossip_enable: false,
            corrosion_gossip_port: 7902,
            corrosion_gossip_endpoints: Vec::new(),
            termination_timeout: None,
            testing: false,
            xds_to_corrosion: None,
        }
    }
}

impl Service {
    pub fn builder() -> Self {
        Self::default()
    }

    /// Enables the UDP service.
    pub fn udp(mut self) -> Self {
        self.udp_enabled = true;
        self
    }

    /// Sets how often per-session connection quality is folded into metrics.
    pub fn session_metrics_interval(mut self, interval_secs: u64) -> Self {
        self.session_metrics.interval_secs = interval_secs;
        self
    }

    /// Sets the UDP service port.
    pub fn udp_port(mut self, port: u16) -> Self {
        self.udp_port = port;
        self
    }

    /// Gets the UDP port for the UDP service if it is enabled
    #[inline]
    pub fn get_udp_port(&self) -> Option<u16> {
        self.udp_enabled.then_some(self.udp_port)
    }

    /// Enables the QCMP service.
    pub fn qcmp(mut self) -> Self {
        self.qcmp_enabled = true;
        self
    }

    /// Sets the UDP service port.
    pub fn qcmp_port(mut self, port: u16) -> Self {
        self.qcmp_port = port;
        self
    }

    /// Enables the mDS service.
    pub fn mds(mut self) -> Self {
        self.mds_enabled = true;
        self
    }

    /// Sets the mDS service port.
    pub fn mds_port(mut self, port: u16) -> Self {
        self.mds_port = port;
        self
    }

    /// Set the port used for the corrosion service
    pub fn corrosion_port(mut self, port: u16) -> Self {
        self.corrosion_port = port;
        self
    }

    /// Enable the corrosion gossip service
    pub fn corrosion_gossip(mut self) -> Self {
        self.corrosion_gossip_enable = true;
        self
    }

    /// Sets the port used by the corrosion gossip service
    pub fn corrosion_gossip_port(mut self, port: u16) -> Self {
        self.corrosion_gossip_port = port;
        self
    }

    /// The endpoints of other
    pub fn corrosion_gossip_endpoints(
        mut self,
        endpoints: Vec<crate::net::EndpointAddress>,
    ) -> Self {
        self.corrosion_gossip_endpoints = endpoints;
        self
    }

    /// What this node offers other nodes, from the services it runs.
    pub fn capabilities(&self) -> quilkin_types::Capabilities {
        quilkin_types::Capabilities::empty()
            .with_if(quilkin_types::Capabilities::INGRESS, self.udp_enabled)
            .with_if(quilkin_types::Capabilities::QCMP, self.qcmp_enabled)
            .with_if(quilkin_types::Capabilities::PHOENIX, self.phoenix_enabled)
    }

    /// Enables the Phoenix service.
    pub fn phoenix(mut self) -> Self {
        self.phoenix_enabled = true;
        self
    }

    /// Sets the Phoenix service port.
    pub fn phoenix_port(mut self, port: u16) -> Self {
        self.phoenix_port = port;
        self
    }

    /// Enables the xDS service.
    pub fn xds(mut self) -> Self {
        self.xds_enabled = true;
        self
    }

    /// Sets the xDS service port.
    pub fn xds_port(mut self, port: u16) -> Self {
        self.xds_port = port;
        self
    }

    pub fn grpc(mut self) -> Self {
        self.mds_enabled = true;
        self.xds_enabled = true;
        self.grpc_enabled = true;
        self
    }

    pub fn xdp(mut self, xdp_opts: XdpOptions) -> Self {
        self.xdp = xdp_opts;
        self
    }

    /// Serves the mds and xds services with this PEM certificate and key.
    pub fn tls_pem(mut self, cert: impl Into<String>, key: impl Into<String>) -> Self {
        self.tls_cert = Some(cert.into());
        self.tls_key = Some(key.into());
        self
    }

    /// Requires peers to present a certificate signed by this CA.
    pub fn tls_client_ca_path(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls_client_ca_path = Some(path.into());
        self
    }

    pub fn testing(mut self) -> Self {
        self.testing = true;
        self
    }

    /// Sets the UDP I/O backend.
    pub fn udp_backend(mut self, backend: crate::net::io::UdpBackend) -> Self {
        self.udp_backend = backend;
        self
    }

    pub fn udp_ring_buffer_len(mut self, len: u16) -> Self {
        self.udp_ring_buffer = len;
        self
    }

    pub fn session_pool_ring_buffer_len(mut self, len: u16) -> Self {
        self.session_pool_ring_buffer = len;
        self
    }

    /// Sets the xDS service port.
    pub fn any_service_enabled(&self) -> bool {
        self.udp_enabled
            || self.qcmp_enabled
            || self.phoenix_enabled
            || self.xds_enabled
            || self.mds_enabled
            || self.grpc_enabled
    }

    /// Adds the required typemap entries to the config depending on what services are enabled
    pub fn init_config(&mut self, config: &mut Config) {
        use crate::config::{self, insert_default};

        if self.udp_enabled || self.xds_enabled || self.mds_enabled {
            insert_default::<crate::filters::FilterChain>(&mut config.dyn_cfg.typemap);
            insert_default::<config::DatacenterMap>(&mut config.dyn_cfg.typemap);
        }

        if self.mds_enabled {
            let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
            config
                .dyn_cfg
                .typemap
                .insert::<crate::config::DbTx>(crate::config::DbTx { tx });
            self.xds_to_corrosion = Some(rx);
        }

        if self.qcmp_enabled {
            config
                .dyn_cfg
                .typemap
                .insert::<config::qcmp::QcmpPort>(config::qcmp::QcmpPort::new(self.qcmp_port));
        }

        insert_default::<crate::net::ClusterMap>(&mut config.dyn_cfg.typemap);
    }

    pub fn termination_timeout(mut self, timeout: Option<crate::cli::Duration>) -> Self {
        self.termination_timeout = timeout;
        self
    }

    /// The TLS flags that were supplied, for the half-configured error.
    fn tls_flags_supplied(&self) -> String {
        [
            (self.tls_cert.is_some(), TLS_CERT_FLAG),
            (self.tls_key.is_some(), TLS_KEY_FLAG),
            (self.tls_cert_path.is_some(), TLS_CERT_PATH_FLAG),
            (self.tls_key_path.is_some(), TLS_KEY_PATH_FLAG),
        ]
        .into_iter()
        .filter_map(|(supplied, flag)| supplied.then_some(format!("--{flag}")))
        .collect::<Vec<_>>()
        .join(" and ")
    }

    /// Reads the certificate and key for the mds and xds services.
    ///
    /// Cert and key must come from the same pair. Any other combination is an
    /// error rather than `None`, since falling through to `None` serves the
    /// control plane in plaintext without saying so.
    fn tls_identity_pem(&self) -> crate::Result<Option<(Vec<u8>, Vec<u8>)>> {
        match (
            self.tls_cert.as_ref(),
            self.tls_key.as_ref(),
            self.tls_cert_path.as_ref(),
            self.tls_key_path.as_ref(),
        ) {
            (None, None, None, None) => Ok(None),
            (Some(cert), Some(key), None, None) => {
                Ok(Some((cert.as_bytes().to_vec(), key.as_bytes().to_vec())))
            }
            (None, None, Some(cert), Some(key)) => {
                let cert = read_pem_file(cert, TLS_CERT_PATH_FLAG, validate_pem_cert)?;
                let key = read_pem_file(key, TLS_KEY_PATH_FLAG, validate_pem_key)?;
                Ok(Some((cert, key)))
            }
            _ => {
                let supplied = self.tls_flags_supplied();
                Err(eyre::eyre!(
                    "TLS is half configured: supplied {supplied}. Supply either \
                     --{TLS_CERT_FLAG} with --{TLS_KEY_FLAG}, or --{TLS_CERT_PATH_FLAG} \
                     with --{TLS_KEY_PATH_FLAG}"
                ))
            }
        }
    }

    /// Reads everything the mds and xds listeners are configured from.
    ///
    /// Client verification is layered onto the service's own identity, since
    /// there is nothing to verify a peer on without a TLS connection to begin
    /// with.
    fn tls_materials(&self) -> crate::Result<Option<quilkin_xds::server::TlsMaterials>> {
        let identity = self.tls_identity_pem()?;

        let optional = match (self.tls_client_ca_path.as_deref(), self.tls_client_auth) {
            (None, None | Some(ClientAuth::None)) => {
                return Ok(
                    identity.map(|(cert, key)| quilkin_xds::server::TlsMaterials {
                        cert,
                        key,
                        client_ca: None,
                        client_auth_optional: false,
                    }),
                );
            }
            (None, Some(mode)) => {
                let mode = format!("{mode:?}").to_lowercase();
                eyre::bail!(
                    "--{TLS_CLIENT_AUTH_FLAG} {mode} needs --{TLS_CLIENT_CA_PATH_FLAG} to verify \
                     peers against"
                );
            }
            (Some(_), Some(ClientAuth::None)) => {
                eyre::bail!(
                    "--{TLS_CLIENT_AUTH_FLAG} none contradicts --{TLS_CLIENT_CA_PATH_FLAG}; drop \
                     one of them"
                );
            }
            (Some(_), Some(ClientAuth::Optional)) => true,
            (Some(_), Some(ClientAuth::Required) | None) => false,
        };

        let Some((cert, key)) = identity else {
            eyre::bail!(
                "--{TLS_CLIENT_CA_PATH_FLAG} verifies peers over TLS, so this service needs its \
                 own certificate: supply --{TLS_CERT_PATH_FLAG} with --{TLS_KEY_PATH_FLAG}"
            );
        };

        let client_ca = read_pem_file(
            self.tls_client_ca_path.as_deref().expect("checked above"),
            TLS_CLIENT_CA_PATH_FLAG,
            validate_pem_cert,
        )?;

        Ok(Some(quilkin_xds::server::TlsMaterials {
            cert,
            key,
            client_ca: Some(client_ca),
            client_auth_optional: optional,
        }))
    }

    /// Re-reads the listener's materials from disk, when they came from files.
    ///
    /// Inline PEM is not reloadable: there is no file behind it to change.
    fn tls_reloader(&self) -> Option<TlsReloader> {
        Some(TlsReloader {
            cert: self.tls_cert_path.clone()?,
            key: self.tls_key_path.clone()?,
            client_ca: self.tls_client_ca_path.clone(),
            client_auth_optional: self.tls_client_auth == Some(ClientAuth::Optional),
        })
    }

    /// The main entrypoint for listening network servers.
    ///
    /// When called will spawn any and all enabled services, if successful
    /// returning a future that can be await to wait on services to be cancelled.
    pub async fn spawn_services(
        mut self,
        config: &Arc<Config>,
        mut shutdown: ShutdownHandler,
    ) -> crate::Result<(
        tokio::task::JoinHandle<(ShutdownHandler, crate::Result<()>)>,
        ServicePorts,
    )> {
        let mut ports = ServicePorts {
            mds: None,
            phoenix: None,
            qcmp: None,
            udp: None,
            xds: None,
            corrosion: None,
        };

        // Resolved before anything binds, so a half-configured pair fails while
        // no listener is up.
        let tls = self
            .tls_materials()?
            .map(|materials| {
                // Reported now as well as on reload, so the expiry gauge is
                // there to alert on before anything has rotated.
                crate::tls::report_certificate(SUBJECT, &materials.cert);
                quilkin_xds::server::TlsIdentity::new(&materials)
            })
            .transpose()?;

        if let Some(tls) = &tls
            && let Some(reloader) = self.tls_reloader()
        {
            reloader.spawn(tls.clone(), shutdown.shutdown_rx())?;
        }

        {
            let shutdown = &mut shutdown;
            self.publish_mds(config, shutdown, &mut ports, tls.clone())
                .await?;
            self.publish_phoenix(config, shutdown, &mut ports)?;
            // We need to call this before qcmp since if we use XDP we handle QCMP
            // internally without a separate task
            self.publish_udp(config, shutdown, &mut ports)?;
            self.publish_qcmp(config, shutdown, &mut ports)?;
            self.publish_xds(config, shutdown, &mut ports, tls)?;
        }

        Ok((
            tokio::spawn(async move {
                let (tx, rx, results) = shutdown.await_any_then_shutdown().await;

                let mut errors = 0;
                for (task, res) in &results {
                    match res {
                        Ok(_o) => {
                            tracing::info!(task, "service task finished");
                        }
                        Err(error) => {
                            tracing::error!(task, %error, "service task failed");
                            errors += 1;
                        }
                    }
                }

                let res = match errors {
                    0 => Ok(()),
                    1 => Err(results.into_iter().find_map(|(_, res)| res.err()).unwrap()),
                    _ => {
                        use std::fmt::Write as _;
                        let mut err_str = String::new();
                        writeln!(&mut err_str, "encountered {errors} errors:").unwrap();

                        for (which, res) in results {
                            if let Err(error) = res {
                                writeln!(&mut err_str, "  {which}: {error:#}").unwrap();
                            }
                        }

                        Err(eyre::Report::msg(err_str))
                    }
                };

                (ShutdownHandler::new(tx, rx), res)
            }),
            ports,
        ))
    }

    /// Spawns an QCMP server if enabled, otherwise returns a future which never completes.
    fn publish_phoenix(
        &self,
        config: &Arc<Config>,
        shutdown: &mut ShutdownHandler,
        ports: &mut ServicePorts,
    ) -> crate::Result<()> {
        if !self.phoenix_enabled {
            return Ok(());
        }

        let Some(datacenters) = config.dyn_cfg.datacenters() else {
            tracing::info!(
                "not starting phoenix service even though it was requested, datacenters were not configured"
            );
            return Ok(());
        };

        tracing::info!(port=%self.qcmp_port, "starting phoenix service");

        let phoenix = {
            let mut builder =
                crate::net::phoenix::Phoenix::builder(crate::codec::qcmp::QcmpTransceiver::new()?);
            if let Some(hosts) = config.dyn_cfg.reference_hosts() {
                builder = builder.reference_hosts(hosts);
            }
            if let Some(informer) = config.bad_node_informer() {
                builder = builder.inform_bad_nodes(informer);
            }
            builder.build()
        };

        let listener = quilkin_system::net::tcp::default_nonblocking_listener((
            std::net::Ipv6Addr::UNSPECIFIED,
            self.phoenix_port,
        ))?;
        let port = listener.local_addr()?.port();

        let finalizer = crate::net::phoenix::spawn(
            listener,
            datacenters.clone(),
            phoenix,
            shutdown.shutdown_rx(),
        )?;

        ports.phoenix = Some(port);

        let finished = shutdown.push("phoenix");
        let mut srx = shutdown.shutdown_rx();
        tokio::spawn(async move {
            let _ = srx.changed().await;

            finalizer();

            drop(finished.send(Ok(())));
        });

        Ok(())
    }

    /// Spawns an QCMP server if enabled, otherwise returns a future which never completes.
    fn publish_qcmp(
        &self,
        config: &Config,
        shutdown: &mut ShutdownHandler,
        ports: &mut ServicePorts,
    ) -> crate::Result<()> {
        if !self.qcmp_enabled {
            return Ok(());
        }

        let qcmp = crate::net::raw_socket_with_reuse(self.qcmp_port)?;
        let port = crate::net::socket_port(&qcmp);
        ports.qcmp = Some(port);

        let qcmp_port = config
            .dyn_cfg
            .qcmp_port()
            .context("QCMP was enabled, but QCMP port was not inserted into typemap")?;

        qcmp_port.store(port);

        tracing::info!(port, "starting qcmp service");

        crate::codec::qcmp::spawn(qcmp, self.qcmp_rate_limit, qcmp_port.subscribe(), shutdown)?;

        Ok(())
    }

    /// Spawns an xDS server if enabled
    fn publish_xds(
        &self,
        config: &Arc<Config>,
        shutdown: &mut ShutdownHandler,
        ports: &mut ServicePorts,
        tls: Option<quilkin_xds::server::TlsIdentity>,
    ) -> crate::Result<()> {
        if !self.xds_enabled && !self.grpc_enabled {
            return Ok(());
        }

        let listener = crate::net::TcpListener::bind(Some(self.xds_port))?;
        ports.xds = Some(listener.port());

        let finished = shutdown.push("xds");
        let srx = shutdown.shutdown_rx();

        let xds_server = crate::net::xds::server::ControlPlane::from_arc(
            config.clone(),
            crate::components::admin::IDLE_REQUEST_INTERVAL,
            srx,
        )
        .management_server(listener, tls)?;

        tokio::spawn(async move {
            let res = xds_server.await;
            drop(finished.send(res));
        });

        Ok(())
    }

    /// Spawns an xDS server and/or corrosion server if enabled
    async fn publish_mds(
        &mut self,
        config: &Arc<Config>,
        shutdown: &mut ShutdownHandler,
        ports: &mut ServicePorts,
        tls: Option<quilkin_xds::server::TlsIdentity>,
    ) -> crate::Result<()> {
        if !self.mds_enabled {
            return Ok(());
        }

        self.spawn_corrosion_server(config.clone(), shutdown, ports)
            .await?;

        // Transition compatibility, previously mds would be enable if _either_ mds_enabled or grpc_enabled
        // were true
        // if !self.grpc_enabled {
        //     return Ok(());
        // }

        tracing::info!(port=%self.mds_port, "starting mds service");
        let listener = crate::net::TcpListener::bind(Some(self.mds_port))?;
        ports.mds = Some(listener.port());

        let finished = shutdown.push("mds");
        let srx = shutdown.shutdown_rx();

        let mds_server = crate::net::xds::server::ControlPlane::from_arc(
            config.clone(),
            crate::components::admin::IDLE_REQUEST_INTERVAL,
            srx,
        )
        .relay_server(listener, tls)?;

        tokio::spawn(async move {
            let res = mds_server.await;
            drop(finished.send(res));
        });

        Ok(())
    }

    pub fn publish_udp(
        &mut self,
        config: &Arc<Config>,
        shutdown: &mut ShutdownHandler,
        ports: &mut ServicePorts,
    ) -> crate::Result<()> {
        if !self.udp_enabled && !self.qcmp_enabled {
            return Ok(());
        }

        // Only a proxy has sessions to aggregate; a QCMP-only instance would
        // otherwise run the task over an empty registry
        if self.udp_enabled {
            crate::net::sessions::quality::spawn_aggregator(
                (&self.session_metrics).into(),
                shutdown,
            )?;

            if let Some(source) = self.session_metrics.ip_database() {
                crate::MaxmindDb::spawn_loader(source, shutdown.shutdown_rx());
            }
        }

        let resolved_backend = self.udp_backend.resolve();
        tracing::info!(
            port=%self.udp_port,
            selected_backend=%self.udp_backend,
            %resolved_backend,
            "starting udp service"
        );

        #[cfg(target_os = "linux")]
        {
            let explicit_kernel = matches!(self.udp_backend, crate::net::io::UdpBackend::Kernel);
            if explicit_kernel || matches!(resolved_backend, crate::net::io::UdpBackend::Kernel) {
                match self.spawn_xdp(config.clone(), shutdown) {
                    Ok(()) => {
                        // XDP handles QCMP in-kernel; disable the user-space QCMP service.
                        self.qcmp_enabled = false;

                        assert!(self.udp_port != 0, "don't use ephemeral ports with XDP");
                        assert!(
                            !self.qcmp_enabled || self.qcmp_port != 0,
                            "don't use ephemeral ports with XDP"
                        );

                        ports.qcmp = Some(self.qcmp_port);
                        ports.udp = Some(self.udp_port);

                        return Ok(());
                    }
                    Err(err) => {
                        if let Some(diagnosis) =
                            crate::net::io::nic::xdp::diagnostics::diagnose(&err)
                        {
                            tracing::warn!(%diagnosis, "XDP setup failed with a permission error");
                        }

                        if explicit_kernel {
                            return Err(err);
                        }
                        // Auto probed XDP as available but setup failed — fall back.
                        tracing::warn!(
                            ?err,
                            "XDP setup failed, falling back to user-space backend"
                        );
                        self.udp_backend = crate::net::io::UdpBackend::probe_user_space();
                    }
                }
            }
        }

        if !self.udp_enabled {
            return Ok(());
        }

        self.spawn_user_space_router(config.clone(), shutdown, ports)
    }

    /// Launches the user space implementation of the packet router using
    /// sockets.
    ///
    /// This implementation uses a pool of buffers and sockets to manage UDP
    /// sessions and sockets. On Linux this will prefer `io-uring`, falling
    /// back to `epoll` if io-uring is unavailable. The backend can also be
    /// overridden via the `--service.udp.backend` CLI flag.
    #[allow(clippy::type_complexity)]
    pub fn spawn_user_space_router(
        &self,
        config: Arc<Config>,
        shutdown: &mut ShutdownHandler,
        ports: &mut ServicePorts,
    ) -> crate::Result<()> {
        let backend = match self.udp_backend {
            crate::net::io::UdpBackend::Auto => {
                let resolved = crate::net::io::UdpBackend::Auto.resolve();
                tracing::debug!(backend = resolved.name(), "selected UDP backend");
                resolved
            }
            explicit => {
                // Validate explicit Completion selection on Linux
                #[cfg(target_os = "linux")]
                if matches!(explicit, crate::net::io::UdpBackend::Completion)
                    && let Err(err) = io_uring::IoUring::new(2)
                {
                    fn in_container() -> bool {
                        let sched = match std::fs::read_to_string("/proc/1/sched") {
                            Ok(s) => s,
                            Err(error) => {
                                tracing::warn!(
                                    %error,
                                    "unable to read /proc/1/sched to determine if quilkin is in a container"
                                );
                                return false;
                            }
                        };
                        let Some(line) = sched.lines().next() else {
                            tracing::warn!("/proc/1/sched was empty");
                            return false;
                        };
                        let Some(proc) = line.split(' ').next() else {
                            tracing::warn!("first line of /proc/1/sched was empty");
                            return false;
                        };
                        proc != "init" && proc != "systemd"
                    }

                    if err.kind() == std::io::ErrorKind::PermissionDenied && in_container() {
                        eyre::bail!(
                            "failed to call `io_uring_setup` due to EPERM ({err}), quilkin seems to be running inside a container meaning this is likely due to the seccomp profile not allowing the syscall"
                        );
                    } else {
                        eyre::bail!("failed to call `io_uring_setup` due to {err}");
                    }
                }
                explicit
            }
        };

        let socket = crate::net::raw_socket_with_reuse(self.udp_port)?;
        ports.udp = Some(crate::net::socket_port(&socket));
        let workers = self.udp_workers.get();

        let mut worker_sends = Vec::with_capacity(workers);
        let mut session_sends = Vec::with_capacity(workers);
        for _ in 0..workers {
            let queue = crate::net::queue(15, backend)?;
            session_sends.push(queue.0.clone());
            worker_sends.push(queue);
        }

        let cached_filters = config
            .dyn_cfg
            .cached_filter_chain()
            .context("a cached FilterChain should have been configured")?;

        let sessions = SessionPool::new(
            session_sends,
            cached_filters,
            // Used to tell an endpoint disappearing from underneath a session
            // apart from a player going quiet. The `destination` label doesn't
            // need it: the cluster arrives with the routing decision.
            config.dyn_cfg.clusters().cloned(),
            self.udp_session_limit,
            backend,
            self.session_pool_ring_buffer,
        );
        crate::net::packet::spawn_receivers(
            config,
            socket,
            worker_sends,
            &sessions,
            backend,
            self.udp_ring_buffer,
            self.udp_allow_empty_packets,
        )?;

        let finished = shutdown.push("udp");
        let mut srx = shutdown.shutdown_rx();
        let testing = self.testing;
        let termination_timeout = self.termination_timeout;

        tokio::spawn(async move {
            drop(srx.changed().await);

            if testing {
                drop(finished.send(Ok(())));
                return;
            }

            tracing::info!(sessions = %sessions.sessions().len(), "waiting for active sessions to expire");
            let start = std::time::Instant::now();

            let mut sessions_check = tokio::time::interval(std::time::Duration::from_millis(100));

            loop {
                sessions_check.tick().await;
                let elapsed = start.elapsed();
                if let Some(tt) = &termination_timeout
                    && elapsed > **tt
                {
                    tracing::info!(
                        ?elapsed,
                        "termination timeout was reached before all sessions expired"
                    );
                    break;
                }

                if sessions.sessions().is_empty() {
                    tracing::info!(shutdown_duration = ?elapsed, "all sessions expired");
                    break;
                }
            }

            drop(finished.send(Ok(())));
        });

        Ok(())
    }

    #[cfg(target_os = "linux")]
    fn spawn_xdp(&self, config: Arc<Config>, shutdown: &mut ShutdownHandler) -> eyre::Result<()> {
        use crate::net::io::nic::xdp;
        use eyre::{Context as _, ContextCompat as _};

        let filters = config
            .dyn_cfg
            .cached_filter_chain()
            .context("XDP requires a filter chain")?;
        let clusters = config
            .dyn_cfg
            .clusters()
            .context("XDP requires a cluster map")?
            .clone();

        let config = crate::net::io::nic::xdp::process::ConfigState {
            filters,
            clusters,
            allow_empty_packets: self.udp_allow_empty_packets,
        };

        let udp_port = if self.udp_enabled { self.udp_port } else { 0 };
        let qcmp_port = if self.qcmp_enabled { self.qcmp_port } else { 0 };

        tracing::info!(udp_port, qcmp_port, "setting up xdp module");
        let workers = xdp::setup_xdp_io(xdp::XdpConfig {
            nic: self
                .xdp
                .network_interface
                .as_deref()
                .map_or(xdp::NicConfig::Default, xdp::NicConfig::Name),
            external_port: udp_port,
            qcmp_port,
            qcmp_rate_limit: self.qcmp_rate_limit,
            require_zero_copy: self.xdp.force_zerocopy,
            require_tx_checksum: self.xdp.force_tx_checksum_offload,
            packets_per_queue: self.xdp.packets_per_queue,
            worker_thread_scheduling: crate::net::io::nic::xdp::WorkerThreadScheduling {
                thread_policy: self.xdp.schedule_policy.unwrap_or_default(),
                thread_priority: self.xdp.thread_priority as _,
                pin_threads: self.xdp.pin_to_core,
            },
        })
        .context("failed to setup XDP")?;

        let io_loop = xdp::spawn(workers, config).context("failed to spawn XDP I/O loop")?;
        let tt = self.termination_timeout.map(|tt| *tt);

        let finished = shutdown.push("xdp");
        let mut srx = shutdown.shutdown_rx();

        tokio::spawn(async move {
            drop(srx.changed().await);
            io_loop.shutdown(tt).await;
            drop(finished.send(Ok(())));
        });

        Ok(())
    }

    /// Spawn corrosion server
    ///
    /// Creates/open the database and machinery that allows clients to send mutation
    /// requests and/or subscription requests and be notified when a change has
    /// been made that matches their query
    ///
    /// Additionally, can also spawn services to gossip changes with remote nodes
    async fn spawn_corrosion_server(
        &mut self,
        config: Arc<Config>,
        shutdown: &mut ShutdownHandler,
        ports: &mut ServicePorts,
    ) -> eyre::Result<()> {
        use corrosion::types;

        tracing::info!(port = %self.corrosion_port, "starting corrosion service");

        eyre::ensure!(
            self.corrosion_gossip_endpoints.is_empty() || !self.corrosion_gossip_enable,
            "corrosion gossip endpoints were specified without enabling the corrosion gossip service"
        );

        let db_root = if let Some(cdb) = self.corrosion_db_path.clone() {
            std::fs::create_dir_all(&cdb)?;
            cdb
        } else {
            let mut dr = if self.testing {
                let mut dr = camino::Utf8PathBuf::from_path_buf(std::env::temp_dir()).unwrap();
                dr.push(format!("quilkin_{}", rand::random::<u32>()));
                dr
            } else {
                match camino::Utf8PathBuf::from_path_buf(std::env::temp_dir()) {
                    Ok(dr) => dr,
                    Err(td) => {
                        eyre::bail!("$TEMP_DIR {td:?} was not utf-8")
                    }
                }
            };

            dr.push("quilkin_db");

            std::fs::create_dir_all(&dr)?;

            dr
        };

        let sub_path = db_root.join("subs");
        let db_path = db_root.join("db.db");

        let mut maintenance = corrosion::db::DBMaintenance {
            limits: corrosion::db::DBLimits {
                max_page_count: self.corrosion_max_page_count,
                journal_size_limit: self.corrosion_journal_size_limit.map(|v| v as i64),
                // Normal is safe for replicated corrosion nodes: the WAL guarantees
                // crash recovery without per-commit fsync. Full fsync is only needed
                // for standalone, non-replicated instances.
                synchronous: Some(corrosion::db::WalSynchronous::Normal),
                ..Default::default()
            },
            ..Default::default()
        };

        if let Some(secs) = self.corrosion_tombstone_retention {
            maintenance.tombstone_retention =
                (secs > 0).then(|| std::time::Duration::from_secs(secs));
        }

        let db = corrosion::db::InitializedDb::setup(
            &db_path,
            corrosion::schema::SCHEMA,
            Some(maintenance),
        )
        .await?;

        let subs = types::pubsub::SubsManager::default();
        let updates = self
            .corrosion_gossip_enable
            .then(types::updates::UpdatesManager::default);

        let btx = corrosion::persistent::mutator::BroadcastingTransactor::new(
            db.actor_id,
            db.clock.clone(),
            db.pool.clone(),
            subs.clone(),
            updates.clone(),
            db.bookie.clone(),
            db.booked.clone(),
            None,
        );

        // Spawn a task to update the DB and broadcast changes when the filter changes
        if let Some((mut filters, mut filters_sub)) = config
            .dyn_cfg
            .cached_filter_chain()
            .zip(config.dyn_cfg.subscribe_filter_changes())
        {
            let finished = shutdown.push("corrosion_filter_mutator");
            let mut srx = shutdown.shutdown_rx();

            let btx = btx.clone();

            async fn update_filters(btx: &BroadcastingTransactor, filters: &mut CachedFilterChain) {
                let filters = filters.load();
                // A pending chain serializes as empty
                if filters.is_pending() {
                    return;
                }
                let serialized =
                    serde_json::to_string(&filters).expect("failed to serialize filter chain");
                let mut statement = corrosion::SmallVec::<[_; 1]>::new();
                {
                    let mut fdb = corrosion::db::write::Filter(&mut statement);
                    fdb.upsert(&serialized);
                }

                let statement = statement.pop().unwrap();
                let res = btx
                    .with_full_recovery(None, |tx| {
                        corrosion::db::write::exec_single_interruptible(tx, &statement).map_err(
                            |source| corrosion::types::agent::ChangeError::Rusqlite {
                                source,
                                actor_id: Some(btx.actor_id()),
                                version: None,
                            },
                        )
                    })
                    .await;

                match res {
                    Ok((_, version, elapsed)) => {
                        tracing::debug!(?version, ?elapsed, "updated filters");
                    }
                    Err(error) => {
                        tracing::error!(%error, "failed to update filters");
                    }
                }
            }

            tokio::spawn(async move {
                // Set the initial state, at this early stage we _probably_ won't
                // have subscribers, but we do the full DB + publish just in case
                update_filters(&btx, &mut filters).await;

                loop {
                    tokio::select! {
                        _fc = filters_sub.recv() => {
                            update_filters(&btx, &mut filters).await;
                        }
                        _ = srx.changed() => {
                            break;
                        }
                    }
                }

                drop(finished.send(Ok(())));
            });
        }

        // We explicitly set this up in init_config so it's a bug if that is not called
        {
            let mut rx = self
                .xds_to_corrosion
                .take()
                .expect("init_config was not called");

            let finished = shutdown.push("corrosion_mutator");
            let mut srx = shutdown.shutdown_rx();

            let btx = btx.clone();

            async fn update_db(
                btx: &BroadcastingTransactor,
                statements: Vec<corrosion::api::Statement>,
            ) {
                let res = btx
                    .with_full_recovery(None, |tx| {
                        let mut rows = 0;
                        for statement in &statements {
                            rows += corrosion::db::write::exec_single_interruptible(tx, statement)
                                .map_err(|source| {
                                    corrosion::types::agent::ChangeError::Rusqlite {
                                        source,
                                        actor_id: Some(btx.actor_id()),
                                        version: None,
                                    }
                                })?;
                        }
                        Ok(rows)
                    })
                    .await;

                match res {
                    Ok((count, version, elapsed)) => {
                        tracing::debug!(count, ?version, ?elapsed, "broadcasted server update");
                    }
                    Err(error) => {
                        tracing::error!(%error, "failed to update servers");
                    }
                }
            }

            tokio::spawn(async move {
                loop {
                    tokio::select! {
                        change = rx.recv() => {
                            let Some(statements) = change else {
                                tracing::debug!("config shutdown");
                                break;
                            };

                            update_db(&btx, statements).await;
                        }
                        _ = srx.changed() => {
                            break;
                        }
                    }
                }

                drop(finished.send(Ok(())));
            });
        }

        // Spawn a task to periodically reap old servers whose agents have disconnected abnormally but we want to give
        // an agent from the same cluster time to renew them if the servers are still valid before removing them entirely
        {
            const TEN_MINUTES: u32 = 10 * 60;

            let reap_time = self.corrosion_server_reap.unwrap_or(TEN_MINUTES) as _;

            eyre::ensure!(
                std::time::Duration::from_secs(reap_time)
                    > corrosion::persistent::server::NODE_REFRESH,
                "--service.corrosion.server-reap must exceed {:?}, the interval at which a \
                 connected node renews its registration, or live nodes are reaped",
                corrosion::persistent::server::NODE_REFRESH,
            );
            let check_interval = std::time::Duration::from_secs(reap_time / 2);
            let reap_time = std::time::Duration::from_secs(reap_time);

            let finished = shutdown.push("corrosion_reaper");
            let mut srx = shutdown.shutdown_rx();

            let btx = btx.clone();

            tokio::spawn(async move {
                let mut interval = tokio::time::interval(check_interval);

                loop {
                    tokio::select! {
                        _ = interval.tick() => {
                            let statements = [
                                corrosion::db::write::Server::<0>::reap_old(reap_time),
                                corrosion::db::write::Node::<0>::reap_old(reap_time),
                            ];

                            let res = btx
                                .with_full_recovery(None, |tx| {
                                    let failed = |source| {
                                        corrosion::types::agent::ChangeError::Rusqlite {
                                            source,
                                            actor_id: Some(btx.actor_id()),
                                            version: None,
                                        }
                                    };

                                    let servers = corrosion::db::write::exec_single_interruptible(
                                        tx,
                                        &statements[0],
                                    )
                                    .map_err(failed)?;
                                    let nodes = corrosion::db::write::exec_single_interruptible(
                                        tx,
                                        &statements[1],
                                    )
                                    .map_err(failed)?;

                                    // Read back inside the same transaction, so
                                    // the gauge cannot straddle another reap.
                                    let registered: i64 = tx
                                        .prepare_cached("SELECT COUNT(*) FROM node")
                                        .and_then(|mut s| s.query_row((), |row| row.get(0)))
                                        .map_err(failed)?;

                                    Ok((servers, nodes, registered))
                                })
                                .await;

                            match res {
                                Ok(((servers, nodes, registered), version, elapsed)) => {
                                    crate::metrics::corrosion_nodes().set(registered);
                                    crate::metrics::corrosion_nodes_reaped()
                                        .inc_by(nodes as u64);
                                    tracing::debug!(
                                        servers,
                                        nodes,
                                        registered,
                                        ?version,
                                        ?elapsed,
                                        "reaped stale rows"
                                    );
                                }
                                Err(error) => {
                                    tracing::error!(%error, "failed to reap stale rows");
                                }
                            }
                        }
                        _ = srx.changed() => {
                            break;
                        }
                    }
                }

                drop(finished.send(Ok(())));
            });
        }

        // Spawn a task that regularly updates metrics wrt database sizes on disk
        {
            let finished = shutdown.push("corrosion_db_metrics");
            let mut srx = shutdown.shutdown_rx();

            let update_interval = std::time::Duration::from_secs(5 * 60);

            let dbm = corrosion::metrics::DbMetrics::new(
                crate::metrics::registry(),
                db_path,
                sub_path.clone(),
            );

            tokio::spawn(async move {
                let mut interval = tokio::time::interval(update_interval);

                loop {
                    tokio::select! {
                        _ = interval.tick() => {
                            dbm.update();
                        }
                        _ = srx.changed() => {
                            break;
                        }
                    }
                }

                drop(finished.send(Ok(())));
            });
        }

        // Tripwire is how corrosion communicates a shutdown was requested
        let trip = corrosion::pubsub::Trip::new();

        if self.corrosion_gossip_enable {
            use eyre::WrapErr;

            self.spawn_gossip_service(
                &db,
                subs.clone(),
                updates.unwrap(),
                trip.tripwire(),
                shutdown,
            )
            .await
            .context("failed to spawn gossip service")?;
        }

        let ps_ctx = corrosion::pubsub::PubsubContext::new(
            subs,
            sub_path,
            db.pool,
            db.schema,
            trip.tripwire(),
            corrosion::pubsub::SubscriptionMetrics::new(crate::metrics::registry()),
        )?;

        // Spin up a UDP socket to receive state mutations from agents and send
        // events to proxy subscribers
        let udp_server = corrosion::persistent::server::Server::new_unencrypted(
            (std::net::Ipv6Addr::UNSPECIFIED, self.corrosion_port).into(),
            btx,
            ps_ctx,
            corrosion::persistent::Metrics::new(crate::metrics::registry()),
            // Advertised so subscribers can measure their latency to this
            // server; they have its host already, but not this port.
            self.qcmp_enabled.then_some(self.qcmp_port),
        )?;

        let port = udp_server.local_addr().port();
        ports.corrosion = Some(port);

        // Mainly for testing when the requested port is 0 and we bind to an ephemeral
        // port so the log message at the start is kind of useless
        tracing::debug!(port, "corrosion service running");

        let finished = shutdown.push("corrosion_server");
        let mut srx = shutdown.shutdown_rx();

        tokio::spawn(async move {
            drop(srx.changed().await);

            // Before the tripwire, which waits for the matchers that open
            // subscriptions keep alive
            tracing::info!("shutting down corrosion server");
            udp_server.shutdown("graceful shutdown").await;

            trip.shutdown().await;

            drop(finished.send(Ok(())));
        });

        Ok(())
    }

    async fn spawn_gossip_service(
        &self,
        db: &corrosion::db::InitializedDb,
        subs: corrosion::types::pubsub::SubsManager,
        updates: corrosion::types::updates::UpdatesManager,
        tripwire: corrosion::Tripwire,
        shutdown: &mut ShutdownHandler,
    ) -> eyre::Result<()> {
        use corrosion::gossip;
        use eyre::WrapErr;
        use tokio::sync::mpsc::channel;

        let metrics = gossip::GossipMetrics::new(crate::metrics::registry());

        // Note that all of the various hardcoded numbers here are taken from the corrosion defaults, we should
        // make them configurable and/or tune the numbers based on our usage in the future

        // Foca is the library corrosion uses to manage the cluster's SWIM state, the state is transmitted via QUIC
        // datagrams
        let (foca_tx, foca_rx) = channel(256);
        let (changes_tx, changes_rx) = channel(1024);
        let (rtt_tx, rtt_rx) = channel(128);
        let (broadcast_tx, broadcast_rx) = channel(512);
        let (to_send_tx, to_send_rx) = channel(512);
        let (notifications_tx, notifications_rx) = channel(512);
        let (apply_tx, apply_rx) = channel(2048);
        let (clear_buf_tx, clear_buf_rx) = channel(512);

        let member_states = gossip::swim::load_member_states(&db.pool).await;

        let members = gossip::Members(Default::default());

        let swim_ctx = gossip::swim::SwimCtx {
            metrics,
            pool: db.pool.clone(),
            actor_id: db.actor_id,
            cluster_id: db.cluster_id,
            // AFAICT this is literally only set by corrosion in tests...
            member_id: None,
            members: members.clone(),
        };

        let transport = gossip::transport::Transport::new_insecure(metrics, rtt_tx)
            .context("failed to spawn client transport")?;

        // Spawn the actual SWIM handler before we start accepting remote connections or making our own
        gossip::swim::swim_loop(
            swim_ctx,
            corrosion::types::actor::Actor::new(
                db.actor_id,
                (std::net::Ipv6Addr::UNSPECIFIED, self.corrosion_gossip_port).into(),
                db.clock.new_timestamp(),
                db.cluster_id,
                None,
            ),
            transport.clone(),
            foca_rx,
            broadcast_rx,
            to_send_tx,
            notifications_tx,
            tripwire.clone(),
            member_states,
        );

        gossip::swim::spawn_sender(transport, to_send_rx, tripwire.clone());
        gossip::swim::spawn_notification_handler(
            metrics,
            members.clone(),
            notifications_rx,
            foca_tx.clone(),
            tripwire.clone(),
        );

        let change_ctx = gossip::changes::ChangeCtx {
            metrics,
            pool: db.pool.clone(),
            sub_manager: subs,
            update_manager: updates,
            bookie: db.bookie.clone(),
            actor_id: db.actor_id,
            clock: db.clock.clone(),
            bcast_tx: broadcast_tx,
            apply_tx,
            clear_buf_tx,
            // TODO: maybe make this configurable/optional, but currently the change handler will signal shutdown if it
            // encounters a fatal DB issue
            shutdown: shutdown.shutdown_tx(),
        };

        // TODO: make this configurable or tune the defaults once we actually see numbers in real usage
        let change_opts = gossip::changes::ChangeOptions::default();

        gossip::changes::spawn_changes_handler(
            change_ctx.clone(),
            change_opts.clone(),
            changes_rx,
            tripwire.clone(),
        );

        gossip::changes::spawn_buffered_apply(
            change_ctx.clone(),
            change_opts.clone(),
            db.bookie.clone(),
            apply_rx,
            tripwire.clone(),
        );

        gossip::changes::spawn_buffered_cleanup(
            change_ctx,
            change_opts,
            clear_buf_rx,
            tripwire.clone(),
        );

        // Spawn a task to update the RTT state of the cluster members
        gossip::handler::spawn_rtt_handler(members.clone(), rtt_rx, tripwire.clone());

        let srv_ctx = gossip::GossipContext {
            metrics,
            foca_tx,
            changes_tx,
            sync_permits: std::sync::Arc::new(tokio::sync::Semaphore::new(3)),
            pool: db.pool.clone(),
            bookie: db.bookie.clone(),
            actor_id: db.actor_id,
            clock: db.clock.clone(),
            cluster_id: db.cluster_id,
        };

        corrosion::gossip::handler::spawn_gossipserver_unencrypted(
            srv_ctx,
            tripwire,
            (std::net::Ipv6Addr::UNSPECIFIED, self.corrosion_gossip_port).into(),
        )
        .context("failed to spawn gossip server")?;

        Ok(())
    }
}

fn validate_packet_count(p: &str) -> eyre::Result<u32> {
    use eyre::Context;

    let pc = p
        .parse::<u32>()
        .context("couldn't parse packet count as an unsigned integer")?;

    // Set our floor at 2k, ie. 512 per ring (fill/rx/tx/completion)
    eyre::ensure!(pc >= 2 * 1024, "{pc} needs to be at least 2K");

    // Obviously we could correct this instead, but better to just error and tell the user they need to use a power of 2
    eyre::ensure!(pc.is_power_of_two(), "{pc} is not a power of 2");

    Ok(pc)
}

/// XDP (eXpress Data Path) options
#[derive(clap::Args, Clone, Debug)]
pub struct XdpOptions {
    /// The name of the network interface to bind the XDP socket(s) to.
    ///
    /// If not specified quilkin will attempt to determine the most appropriate
    /// network interface to use. Quilkin will exit with an error if the network
    /// interface does not exist, or a suitable default cannot be determined.
    #[clap(
        long = "service.udp.xdp.network-interface",
        env = "QUILKIN_SERVICE_UDP_XDP_NETWORK_INTERFACE"
    )]
    pub network_interface: Option<String>,
    /// Forces the use of [`XDP_ZEROCOPY`](https://www.kernel.org/doc/html/latest/networking/af_xdp.html#xdp-copy-and-xdp-zerocopy-bind-flags)
    ///
    /// If zero copy is not available on the chosen NIC, Quilkin exits with an error
    #[clap(
        long = "service.udp.xdp.zerocopy",
        env = "QUILKIN_SERVICE_UDP_XDP_ZEROCOPY"
    )]
    pub force_zerocopy: bool,
    /// Forces the use of [TX checksum offload](https://docs.kernel.org/6.8/networking/xsk-tx-metadata.html)
    ///
    /// TX checksum offload is an optional feature allowing the data portion of
    /// a packet to have its internet checksum calculation offloaded to the NIC,
    /// as otherwise this is done in software
    #[clap(long = "service.udp.xdp.tco", env = "QUILKIN_SERVICE_UDP_XDP_TCO")]
    pub force_tx_checksum_offload: bool,
    /// The total packets allocated per queue
    ///
    /// We bind to the maximum amount of queues allowed by the NIC, each with its own memory pool where individual
    /// packets for both RX and TX are allocated from.
    #[clap(long = "service.udp.xdp.packets-per-queue", env = "QUILKIN_SERVICE_UDP_XDP_PACKETS_PER_QUEUE", default_value_t = 8192, value_parser = validate_packet_count)]
    pub packets_per_queue: u32,
    /// Set the thread scheduling policy for the XDP worker threads
    #[clap(
        long = "service.udp.xdp.schedule-policy",
        env = "QUILKIN_SERVICE_UDP_XDP_SCHEDULE_POLICY"
    )]
    pub schedule_policy: Option<crate::net::io::nic::ThreadPolicy>,
    /// Sets the thread priority for the XDP worker threads
    ///
    /// This only matters when using the `SCHED_FIFO` or `SCHED_RR` realtime policies. This value will be clamped within
    /// the valid range automatically.
    #[clap(
        long = "service.udp.xdp.thread-priority",
        env = "QUILKIN_SERVICE_UDP_XDP_THREAD_PRIORITY",
        default_value_t = 99
    )]
    pub thread_priority: u32,
    /// If true, each XDP worker is pinned to its own core
    #[clap(
        long = "service.udp.xdp.pin-to-core",
        env = "QUILKIN_SERVICE_UDP_XDP_PIN_TO_CORE"
    )]
    pub pin_to_core: bool,
}

#[allow(clippy::derivable_impls)]
impl Default for XdpOptions {
    fn default() -> Self {
        Self {
            network_interface: None,
            force_zerocopy: false,
            force_tx_checksum_offload: false,
            packets_per_queue: 8 * 1024,
            schedule_policy: None,
            thread_priority: 99,
            pin_to_core: false,
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser as _;
    use quilkin_types::Capabilities;
    use std::sync::Arc;

    const CERT: &str = "-----BEGIN CERTIFICATE-----\nMIIBhDCCASugAwIBAgIULoRNveo8xDO1HQfk9DRlHBbwTtIwCgYIKoZIzj0EAwIw\nFzEVMBMGA1UEAwwMcXVpbGtpbi10ZXN0MCAXDTI2MTAyMjExMTQ1M1oYDzIxMjYw\nOTI4MTExNDUzWjAXMRUwEwYDVQQDDAxxdWlsa2luLXRlc3QwWTATBgcqhkjOPQIB\nBggqhkjOPQMBBwNCAAQMLifsWPZiGTxAZhjvOGMNd5aL8Y3tbHPx1QO7YrHE1oMh\n9J10tavPtNa59o36QsAUAxwAgRdnT11pw4Uy5Fmlo1MwUTAdBgNVHQ4EFgQUxTfr\nVa26UI40YQAm4FsC7FDmDUcwHwYDVR0jBBgwFoAUxTfrVa26UI40YQAm4FsC7FDm\nDUcwDwYDVR0TAQH/BAUwAwEB/zAKBggqhkjOPQQDAgNHADBEAiAqP9ui6Pxshhs/\nBMiScja+O7iYBSjRcfEQSF67NyS5lQIgTpThxbsbipMYgfExzcKyzHTxpbsUgQ0d\nebzBBXaf1p0=\n-----END CERTIFICATE-----\n";
    const KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgZmCZmw4saRvJeIj7\nWD7NvuE1ns/kvJApZ6h1vIelzKWhRANCAAQMLifsWPZiGTxAZhjvOGMNd5aL8Y3t\nbHPx1QO7YrHE1oMh9J10tavPtNa59o36QsAUAxwAgRdnT11pw4Uy5Fml\n-----END PRIVATE KEY-----\n";

    const ROTATED_CERT: &str = "-----BEGIN CERTIFICATE-----\nMIIBizCCATGgAwIBAgIURsDOsXolzltVP1TgteC26L/Md4MwCgYIKoZIzj0EAwIw\nGjEYMBYGA1UEAwwPcXVpbGtpbi1yb3RhdGVkMCAXDTI2MTAyNjA5MjIwOFoYDzIx\nMjYxMDAyMDkyMjA4WjAaMRgwFgYDVQQDDA9xdWlsa2luLXJvdGF0ZWQwWTATBgcq\nhkjOPQIBBggqhkjOPQMBBwNCAAReHEMmipwR+exb9sU055b6v7froYPJrbFWdt43\nq01CDNI/kZWXfup/O0O2zfxYFYvzhZHckQ6jHAi3+Ebte1Xko1MwUTAdBgNVHQ4E\nFgQUvDgFYoS69sQeTAZwB2EolyRmNeMwHwYDVR0jBBgwFoAUvDgFYoS69sQeTAZw\nB2EolyRmNeMwDwYDVR0TAQH/BAUwAwEB/zAKBggqhkjOPQQDAgNIADBFAiA9BQoA\nkCJx72p04lQl7lI2kP/EhG5oAGR4agsL9v3H+QIhAN1nHeNiEitsOzXKYN1p2g39\nWCSr+1fgW97F4NAYD012\n-----END CERTIFICATE-----\n";
    const ROTATED_KEY: &str = "-----BEGIN PRIVATE KEY-----\nMIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgn6iKKa4+1nL1qUON\nJRDrK8k+t+jRFGgY0x4B7xOXPU2hRANCAAReHEMmipwR+exb9sU055b6v7froYPJ\nrbFWdt43q01CDNI/kZWXfup/O0O2zfxYFYvzhZHckQ6jHAi3+Ebte1Xk\n-----END PRIVATE KEY-----\n";

    fn service_with_tls(
        cert: Option<&str>,
        key: Option<&str>,
        cert_path: Option<&str>,
        key_path: Option<&str>,
    ) -> super::Service {
        super::Service {
            tls_cert: cert.map(String::from),
            tls_key: key.map(String::from),
            tls_cert_path: cert_path.map(Into::into),
            tls_key_path: key_path.map(Into::into),
            ..super::Service::default()
        }
    }

    /// A node advertises what it offers others, not how it is built. The
    /// "neither" case matters most: a relay takes no client traffic and hosts
    /// no gameservers, so nothing should route to it.
    #[test]
    fn capabilities_describe_the_role() {
        let relay = super::Service::default().xds().mds();
        assert!(relay.capabilities().is_empty());

        let proxy = super::Service::default().udp().qcmp().phoenix();
        assert_eq!(
            proxy.capabilities(),
            Capabilities::empty()
                .with(Capabilities::INGRESS)
                .with(Capabilities::QCMP)
                .with(Capabilities::PHOENIX),
        );
        assert!(!proxy.capabilities().contains(Capabilities::GAMESERVERS));
    }

    /// The flags took a `Vec<u8>`, so clap parsed every value as a single
    /// integer and rejected certificates outright. Both the flag and the env
    /// form have to carry PEM in one value.
    #[test]
    fn tls_flags_carry_pem() {
        let service = super::Service::try_parse_from([
            "quilkin",
            "--service.tls.cert",
            CERT,
            "--service.tls.key",
            KEY,
        ])
        .unwrap();

        assert_eq!(service.tls_cert.as_deref(), Some(CERT));
        assert_eq!(service.tls_key.as_deref(), Some(KEY));
        assert!(service.tls_identity_pem().unwrap().is_some());
    }

    /// Content that is not PEM is reported against the flag it came from,
    /// rather than failing later inside the TLS stack.
    #[test]
    fn non_pem_is_rejected_by_flag() {
        let error =
            super::Service::try_parse_from(["quilkin", "--service.tls.cert", "/etc/certs/tls.crt"])
                .unwrap_err()
                .to_string();

        assert!(error.contains("--service.tls.cert"), "{error}");
        assert!(error.contains("not a PEM encoded certificate"), "{error}");
    }

    /// The content behind a path flag never passes through clap, so the check
    /// has to name both the flag and the file itself.
    #[test]
    fn non_pem_file_is_rejected_by_path_flag() {
        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join("tls.crt");
        let key_path = dir.path().join("tls.key");
        let service = || service_with_tls(None, None, cert_path.to_str(), key_path.to_str());
        let rejection = || {
            service()
                .tls_identity_pem()
                .expect_err("an unusable file must not resolve")
                .to_string()
        };

        std::fs::write(&cert_path, CERT).unwrap();
        std::fs::write(&key_path, KEY).unwrap();
        assert!(service().tls_identity_pem().unwrap().is_some());

        // A DER certificate is the likely mistake: a real certificate, but not
        // in the encoding the flag takes.
        std::fs::write(&cert_path, b"\x30\x82\x01\x0a").unwrap();
        let error = rejection();
        assert!(error.contains("--service.tls.cert-path"), "{error}");
        assert!(error.contains("tls.crt"), "{error}");
        assert!(error.contains("not a PEM encoded certificate"), "{error}");

        // The key is checked too, not just the certificate.
        std::fs::write(&cert_path, CERT).unwrap();
        std::fs::write(&key_path, "nonsense").unwrap();
        let error = rejection();
        assert!(error.contains("--service.tls.key-path"), "{error}");
        assert!(error.contains("not a PEM encoded private key"), "{error}");

        // A path that does not resolve names the flag as well, since a wrong
        // mount point looks the same as a wrong flag otherwise.
        std::fs::remove_file(&key_path).unwrap();
        let error = rejection();
        assert!(error.contains("--service.tls.key-path"), "{error}");
        assert!(error.contains("failed to read"), "{error}");
    }

    /// Rotation has to be all-or-nothing: a usable replacement takes over, and
    /// anything else leaves the running certificate serving.
    ///
    /// A certificate and its key are written separately, so the window where
    /// one has landed and the other has not is the case that matters, and it
    /// is the reason the watcher debounces rather than reading on every event.
    #[test]
    fn a_reload_swaps_only_a_usable_pair() {
        let dir = tempfile::tempdir().unwrap();
        let cert_path = dir.path().join("tls.crt");
        let key_path = dir.path().join("tls.key");
        let write = |cert: &str, key: &str| {
            std::fs::write(&cert_path, cert).unwrap();
            std::fs::write(&key_path, key).unwrap();
        };

        write(CERT, KEY);
        let service = service_with_tls(None, None, cert_path.to_str(), key_path.to_str());
        let reloader = service.tls_reloader().expect("the paths are reloadable");
        let tls = quilkin_xds::server::TlsIdentity::new(
            &service
                .tls_materials()
                .unwrap()
                .expect("a certificate was supplied"),
        )
        .unwrap();

        let reload = || reloader.materials().and_then(|m| tls.reload(&m));
        let serving = tls.config();

        // A different, usable pair takes over.
        write(ROTATED_CERT, ROTATED_KEY);
        reload().expect("a usable pair must be accepted");
        let rotated = tls.config();
        assert!(
            !Arc::ptr_eq(&serving, &rotated),
            "a usable pair should have replaced the running configuration"
        );

        // The torn write: the new certificate, still the old key.
        write(ROTATED_CERT, KEY);
        let error = reload().expect_err("a mismatched pair must be refused");
        assert!(
            format!("{error:#}").contains("do not make a usable pair"),
            "the refusal should name the mismatch, not some earlier failure: {error:#}"
        );
        assert!(
            Arc::ptr_eq(&rotated, &tls.config()),
            "a refused reload must leave the running configuration in place: {error}"
        );
    }

    /// A client CA is only meaningful alongside the server's own certificate
    /// and a mode that asks for one, so every other combination is rejected
    /// rather than quietly serving unauthenticated peers.
    #[test]
    fn client_auth_needs_a_ca_and_an_identity() {
        let dir = tempfile::tempdir().unwrap();
        let ca_path = dir.path().join("ca.pem");
        std::fs::write(&ca_path, CERT).unwrap();

        let service = |ca: Option<&std::path::Path>, auth, identity: bool| super::Service {
            tls_cert: identity.then(|| CERT.to_owned()),
            tls_key: identity.then(|| KEY.to_owned()),
            tls_client_ca_path: ca.map(Into::into),
            tls_client_auth: auth,
            ..super::Service::default()
        };
        let rejected = |ca, auth, identity| {
            service(ca, auth, identity)
                .tls_materials()
                .err()
                .expect("an unusable combination must not resolve")
                .to_string()
        };

        let error = rejected(None, Some(super::ClientAuth::Required), true);
        assert!(error.contains(super::TLS_CLIENT_CA_PATH_FLAG), "{error}");

        let error = rejected(Some(&ca_path), Some(super::ClientAuth::None), true);
        assert!(error.contains("contradicts"), "{error}");

        // Verifying peers over TLS that this service does not serve.
        let error = rejected(Some(&ca_path), None, false);
        assert!(error.contains(super::TLS_CERT_PATH_FLAG), "{error}");

        // A CA on its own means peers must authenticate.
        let required = service(Some(&ca_path), None, true)
            .tls_materials()
            .unwrap()
            .expect("a certificate was supplied");
        assert!(required.client_ca.is_some());
        assert!(!required.client_auth_optional);

        // Optional leaves a peer offering nothing still served, so the
        // identifier it claims stays unchecked.
        let optional = service(Some(&ca_path), Some(super::ClientAuth::Optional), true)
            .tls_materials()
            .unwrap()
            .expect("a certificate was supplied");
        assert!(optional.client_auth_optional);
    }

    /// Taking the cert from one pair and the key from the other used to
    /// resolve to `None`, which served the control plane in plaintext without
    /// saying so.
    #[test]
    fn half_configured_tls_is_rejected() {
        for (cert, key, cert_path, key_path, expected) in [
            (
                Some(CERT),
                None,
                None,
                Some("key.pem"),
                "--service.tls.cert and --service.tls.key-path",
            ),
            (
                None,
                Some(KEY),
                Some("cert.pem"),
                None,
                "--service.tls.key and --service.tls.cert-path",
            ),
            (Some(CERT), None, None, None, "--service.tls.cert"),
            (None, None, None, Some("key.pem"), "--service.tls.key-path"),
        ] {
            let error = service_with_tls(cert, key, cert_path, key_path)
                .tls_identity_pem()
                .expect_err("a half configured pair must not resolve")
                .to_string();

            assert!(error.contains("half configured"), "{error}");
            for flag in expected.split(" and ") {
                assert!(error.contains(flag), "{error} should name {flag}");
            }
        }

        assert!(
            service_with_tls(None, None, None, None)
                .tls_identity_pem()
                .unwrap()
                .is_none(),
            "no TLS flags should leave TLS off"
        );
    }
}
