# Metrics

Quilkin exports [Prometheus](https://prometheus.io/) metrics on the
[admin server](./admin.md) at `/metrics`. QCMP and phoenix metrics are listed on
the [QCMP page](../services/qcmp.md#metrics).

Common labels:

* `event`: `read` for packets from clients, `write` for packets to clients.
* `destination`: the cluster a packet was routed to. Empty when the packet was
  not routed, or the cluster has no locality.

## Traffic

* `quilkin_packets_total{event, destination}` (Counter): packets received
  (`read`) or sent (`write`).
* `quilkin_bytes_total{event, destination}` (Counter): bytes received or sent.
* `quilkin_packets_dropped_total{event, reason, filter, destination}` (Counter):
  dropped packets. `filter` is the filter that dropped the packet, if any.
  `reason` is one of:
  * `no_endpoint_match`: no endpoint, or no endpoint matched the routing token.
  * `filter_drop`: a filter dropped the packet.
  * `filter_error`: a filter failed.
  * `socket_error`: the socket refused the packet.
  * `queue_full`: a send or receive queue was full.
  * `invalid_packet`: the packet could not be parsed, or came from a source
    address that Quilkin does not answer (loopback, multicast, broadcast).
  * `session_limit`: the session limit was reached.
  * `internal`: an internal error.
  * `no_filter_chain`: the filter chain has not been received yet.
* `quilkin_errors_total{event, reason}` (Counter): errors while processing
  packets. For I/O errors, `reason` names the `errno`, e.g. `no_buffer_space`.
* `quilkin_packets_processing_duration_seconds{event}` (Histogram): time to
  process a packet.
* `quilkin_packet_jitter{event}` (Gauge): time between packets arriving at an
  I/O loop, in nanoseconds.

## Endpoints

* `quilkin_cluster_active` (Gauge): number of clusters.
* `quilkin_active_endpoints{quilkin_cluster}` (Gauge): number of endpoints per
  cluster.

## Sessions

* `quilkin_session_active{country_code}` (Gauge): active sessions.
  `country_code` is set when a MaxMind database is configured.
* `quilkin_session_total` (Counter): sessions created.
* `quilkin_session_rejected_total` (Counter): sessions rejected because of
  `--service.udp.sessions.limit`.
* `quilkin_session_duration_secs` (Histogram): length of ended sessions.
* `quilkin_sessions_closed_total{reason}` (Counter): ended sessions. `reason` is
  `idle_timeout`, `endpoint_gone` (the endpoint was removed) or `shutdown`.

## Connection quality

Quilkin measures the interarrival jitter (RFC 3550) of each session's client
packets, and exports aggregates every `--service.udp.metrics.interval` seconds.
Per-ASN metrics need a MaxMind database.

* `quilkin_session_jitter_seconds` (Histogram): per-session jitter. Use
  `histogram_quantile` to see the jitter of e.g. the 99th percentile player.
* `quilkin_sessions_active_by_asn{asn}` (Gauge): active sessions for the
  `--service.udp.metrics.top-asns` largest client ASNs. Others are counted as
  `asn="other"`, and sessions without an ASN as `asn="unknown"`.
* `quilkin_client_sessions_degraded{asn, reason}` (Gauge): sessions with jitter
  at or above `--service.udp.metrics.jitter-threshold-ms` (`reason="jitter"`).
  Only ASNs with degraded sessions are exported.
* `quilkin_client_sessions_degraded_total{reason}` (Counter): times a session
  was observed above the threshold.

One proxy sees few sessions per ASN, so sum across proxies before dividing:

```promql
sum by (asn) (quilkin_client_sessions_degraded{reason="jitter"})
  / sum by (asn) (quilkin_sessions_active_by_asn)
```

## Filters

* `quilkin_filter_read_duration_seconds{filter}` (Histogram): time spent in a
  filter's read (client to endpoint) step.
* `quilkin_filter_write_duration_seconds{filter}` (Histogram): time spent in a
  filter's write (endpoint to client) step.
* `quilkin_filter_int_counter{id, label, help, event}` (Counter): counters
  defined by individual filters. `id` is the filter name and `label` the
  counter name.

## MaxMind

Set `--service.udp.telemetry.ip-database` to a URL or file path of a
[MaxMind](https://www.maxmind.com) GeoIP database to label metrics with the
client's ASN and country. The database is not included with Quilkin and may
need a licence.

## Process

* `quilkin_provider_task_failures_total{task}` (Counter): provider task failures.
* `quilkin_shutdown_initiated` (Gauge): 1 once shutdown has started.
