# Quickstart: Quilkin with Agones and Xonotic (Sidecar)

This runs Quilkin as a sidecar next to each [Xonotic](https://xonotic.org/) game
server in an [Agones](https://agones.dev/) Fleet. Quilkin receives the game
traffic and forwards it to the game server over localhost.

## Requirements

* `kubectl`
* A Kubernetes cluster with [Agones installed](https://agones.dev/site/docs/installation/)
* The [Xonotic](https://xonotic.org/) client

## 1. Create the Fleet

```shell
kubectl apply -f https://raw.githubusercontent.com/EmbarkStudios/quilkin/{{GITHUB_REF_NAME}}/examples/agones-xonotic-sidecar/sidecar.yaml
```

Each `GameServer` pod runs two containers:

* `xonotic`, listening on port 26000.
* `quilkin`, started with
  `--service.udp --service.udp.port=26001 --provider.static.endpoints=127.0.0.1:26000`.
  Agones exposes port 26001, so all player traffic goes through Quilkin.

Wait until the `GameServers` are `Ready`:

```shell
$ kubectl get gameservers
NAME                          STATE   ADDRESS         PORT   NODE                                    AGE
xonotic-sidecar-htc2x-84mzm   Ready   34.94.107.201   7533   gke-agones-default-pool-0f7d8adc-7w3c   7m25s
xonotic-sidecar-htc2x-sdp4k   Ready   34.94.107.201   7599   gke-agones-default-pool-0f7d8adc-7w3c   7m25s
```

## 2. Play

In the Xonotic client, open "Multiplayer > Address" and connect to the `ADDRESS`
and `PORT` of one of the `GameServers`, in the form `{IP}:{PORT}`.

![xonotic-address.png](xonotic-address-v6.png)

## 3. Look at the metrics

Forward the [admin port](../admin.md) of the game server you connected to:

```shell
kubectl port-forward ${gameserver} 8000
```

Open <http://localhost:8000/metrics> to see the [metrics](../metrics.md) Quilkin
exports.

## 4. Clean up

```shell
kubectl delete -f https://raw.githubusercontent.com/EmbarkStudios/quilkin/{{GITHUB_REF_NAME}}/examples/agones-xonotic-sidecar/sidecar.yaml
```
