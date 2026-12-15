# Quilkin Control Message Protocol (QCMP)

| Flag                | Default port | Protocol   |
|---------------------|--------------|------------|
| `--service.qcmp`    | 7600         | UDP        |
| `--service.phoenix` | 7600         | HTTP (TCP) |

QCMP is a UDP protocol for measuring latency to a Quilkin instance. Like ICMP,
it answers any client, so it is safe to expose to game clients. Replies are
rate limited per source address with `--service.qcmp.rate-limit` (default 256
per second).

## Ping

Measure the latency to a QCMP service from the command line:

```shell
quilkin qcmp ping 127.0.0.1:7600
```

## Protocol data unit

The packet format, as a [Kaitai Struct](https://kaitai.io/) definition:

```yaml
meta:
  id: quilkin_packet
  endian: be
seq:
  - id: magic_header
    contents: "QLKN"
  - id: protocol_version
    type: u1
  - id: packet_type
    type: u1
  - id: packet_length
    type: u2
  - id: packet
    size: packet_length
    type:
      switch-on: packet_type
      cases:
        0: ping_packet
        1: ping_reply_packet

types:
  ping_packet:
    doc: |
        Sent by a client. Contains a nonce and the time the client sent the
        packet, as a UTC unix timestamp in nanoseconds.
    seq:
      - id: nonce
        type: u1
      - id: client_sent_timestamp
        type: u8

  ping_reply_packet:
    doc: |
        Sent by Quilkin. Contains the ping's nonce, the client sent time, and
        the server's receive and send times, as UTC unix timestamps in
        nanoseconds.
    seq:
      - id: nonce
        type: u1
      - id: client_sent_timestamp
        type: u8
      - id: server_receive_timestamp
        type: u8
      - id: server_sent_timestamp
        type: u8
```

## Datacenter latency (phoenix)

The phoenix service measures this instance's latency to each known datacenter
with QCMP, and serves the results over HTTP. A client or matchmaker can use it
to find the datacenter closest to a player.

Each datacenter is identified by an [ICAO](https://en.wikipedia.org/wiki/ICAO_airport_code)
airport code, set per instance with `--locality.icao`. Datacenters with the
same code are treated as one location. The list of datacenters comes from the
control plane; without it, the phoenix service does not start.

* `GET /` returns a JSON object of ICAO code to latency in nanoseconds.
* `GET /network-coordinates` returns each datacenter's coordinate, keyed by ICAO
  code: `incoming` for the path towards it, `outgoing` for the path back.

  The `X-Api-Version` header, a `YYYY-MM-DD` date, selects the format. From
  `2026-10-15`, each direction is an array with one element per dimension:

  ```json
  { "ESSA": { "incoming": [1250000.0], "outgoing": [1310000.0] } }
  ```

  Otherwise each direction is that array's Euclidean norm:

  ```json
  { "ESSA": { "incoming": 1250000.0, "outgoing": 1310000.0 } }
  ```

## Metrics

* `quilkin_service_qcmp_active` (Gauge): 1 when the QCMP service is running.
* `quilkin_service_qcmp_packets_total{kind}` (Counter): packets processed.
  `kind` is `valid`, `invalid` or `unsupported`.
* `quilkin_service_qcmp_bytes_total{kind}` (Counter): bytes processed, with the
  same `kind` label.
* `quilkin_service_qcmp_errors_total{reason}` (Counter): errors.
* `quilkin_phoenix_measurement_seconds{icao, direction}` (Histogram): accepted
  latency measurements per datacenter. `direction` is `incoming` (proxy to
  datacenter) or `outgoing` (datacenter to proxy).
* `quilkin_phoenix_measurement_errors_total{icao}` (Counter): measurements that
  gave no usable value, because the peer did not answer or answered with
  impossible timestamps.
* `quilkin_phoenix_measurements_rejected_total{icao, direction, reason}`
  (Counter): the subset of errors where the peer answered but the timestamps
  were impossible. `reason` is `negative` or `too_large`. A rise for a single
  `icao` usually means clock skew on that datacenter, not a network problem.
