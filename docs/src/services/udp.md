# UDP

| Flag            | Default port | Protocol |
|-----------------|--------------|----------|
| `--service.udp` | 7777         | UDP      |

The UDP service proxies game traffic between clients and game servers
(endpoints). Each packet from a client goes through the [filter chain](../filters.md),
which decides which endpoint receives it. Replies from the endpoint are sent
back to the client.

Set the port with `--service.udp.port`. Run `quilkin --help` for the other
`--service.udp.*` options: I/O backend, workers, session limit and buffer sizes.

## Endpoints

An endpoint is a game server address (`IP:port`) that Quilkin forwards packets
to. Endpoints come from [providers](../introduction.md#concepts).

An endpoint can have metadata: key-value pairs that filters can read. The
`quilkin.dev` key is reserved. Its `tokens` list holds the base64 encoded
routing tokens that the [TokenRouter](../filters/token_router.md) filter matches
packets against:

```yaml
clusters:
  - endpoints:
    - address: 127.0.0.1:26000
      metadata:
        quilkin.dev:
          tokens:
            - MXg3aWp5Ng== # base64 for 1x7ijy6
            - OGdqM3YyaQ== # base64 for 8gj3v2i
```

## Sessions

A session is the traffic between one client address and one endpoint. Quilkin
creates a session when the filter chain first routes a packet from a client to
an endpoint, and removes it after 60 seconds with no traffic in either direction.
If the filter chain drops a packet, no session is created.

New sessions are rejected after `--service.udp.sessions.limit` (default 5000)
sessions are active.

## Dropped packets

Quilkin drops, without a reply:

* Packets with a loopback, multicast, broadcast or unspecified source address.
* Empty packets, unless `--service.udp.allow-empty-packets` is set.
* Packets received before the filter chain is known.

The `reason` label of `quilkin_packets_dropped_total` gives the cause, see
[Metrics](../deployment/metrics.md).
