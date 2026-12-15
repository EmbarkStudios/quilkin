# Quickstart: Quilkin with netcat

This sends UDP packets through Quilkin to a local echo server.

## Requirements

* A Linux or macOS terminal
* Quilkin, see [Installation](../../installation.md)
* [ncat](https://nmap.org/ncat/) and netcat (`nc`)

## 1. Start a UDP echo server

```shell
ncat -e $(which cat) -k -u -l 8080
```

`ncat` sends every UDP packet it receives to `cat`, which echoes it back.

## 2. Start Quilkin

In a second terminal:

```shell
quilkin --service.udp --provider.static.endpoints 127.0.0.1:8080
```

Quilkin listens for UDP on port 7777 and forwards all traffic to the echo
server at `127.0.0.1:8080`.

## 3. Send a packet

In a third terminal, connect to Quilkin with netcat. Use the machine's network
address, not `127.0.0.1` or `localhost`: Quilkin drops packets with a loopback
source address.

```shell
nc -u <your-ip> 7777
```

Type `test` and press enter. The echo server's reply comes back through Quilkin:

```shell
test
test
```

## Next steps

* Run Quilkin in Kubernetes with the
  [Agones sidecar quickstart](agones-xonotic-sidecar.md).
* Add a [filter chain](../../filters.md) with a [configuration file](../configuration.md).
