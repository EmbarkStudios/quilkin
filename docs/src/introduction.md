# Overview

Quilkin is a non-transparent UDP proxy for multiplayer dedicated game servers. It
sits in front of game servers and provides routing, access control and metrics
for game traffic, without changes to the game server.

## Concepts

A Quilkin instance is one binary that runs a set of **services** and
**providers**, all selected with command line flags.

* **Services** handle traffic. The [UDP](./services/udp.md) service proxies game
  traffic, and the [QCMP](./services/qcmp.md) service answers latency pings.
* **Providers** supply configuration: the endpoints (game servers) to send
  traffic to, and the filter chain. Configuration comes from command line
  flags, a [file](./providers/filesystem.md), an [HTTP API](./providers/http.md)
  or [Agones](./providers/agones.md).
* **Filters** process each packet in order. A [filter chain](./filters.md)
  can capture a routing token from a packet and use it to pick the endpoint.

Quilkin exits if no service or provider is enabled.

## Usage

Proxy UDP traffic received on port 7777 to one endpoint:

```shell
quilkin --service.udp --provider.static.endpoints 127.0.0.1:8080
```

Every flag can also be set with an environment variable, for example
`QUILKIN_SERVICE_UDP=true`. Run `quilkin --help` for the full list of flags and
their defaults.

## Next steps

* [Install Quilkin](./installation.md).
* Run the [netcat quickstart](./deployment/quickstarts/netcat.md).
* Read the [administration](./deployment/admin.md) and
  [metrics](./deployment/metrics.md) pages before running Quilkin in production.
