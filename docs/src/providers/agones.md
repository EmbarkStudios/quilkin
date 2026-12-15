# Agones Provider

The Agones provider reads configuration from the Kubernetes cluster that Quilkin
runs in. It has two parts, which are usually enabled together:

* `--provider.k8s.agones` watches [Agones](https://agones.dev) `GameServer`
  resources and turns them into endpoints.
* `--provider.k8s` watches a `ConfigMap` for the filter chain.

```sh
quilkin --service.udp --provider.k8s --provider.k8s.agones
```

Quilkin uses the default kubeconfig or in-cluster credentials. Its service
account needs `get`, `list` and `watch` permissions on `gameservers`
(`agones.dev`) and `configmaps`.

## Endpoints

Each `Allocated` `GameServer` becomes an endpoint, using its address and the
first port in its port list. `GameServers` in other states are not endpoints.

Routing tokens are read from the `quilkin.dev/tokens` annotation, as a comma
separated list of base64 strings. Set it at
[allocation time](https://agones.dev/site/docs/reference/gameserverallocation/):

```yaml
annotations:
  # Two tokens, 1x7ijy6 and 8gj3v2i
  quilkin.dev/tokens: MXg3aWp5Ng==,OGdqM3YyaQ==
```

`GameServers` are watched in the `default` namespace. Set others with
`--provider.k8s.agones.namespaces` (comma separated).

## Filter chain

Quilkin watches for a `ConfigMap` with the label `quilkin.dev/configmap: "true"`
in the namespace set by `--provider.k8s.namespace` (default `default`). The
`quilkin.yaml` key holds a [configuration file](../deployment/configuration.md);
only its `filters` are used.

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  name: quilkin-filter-config
  labels:
    quilkin.dev/configmap: "true"
data:
  quilkin.yaml: |
    version: v1alpha1
    filters:
      - name: quilkin.filters.capture.v1alpha1.Capture
        config:
          suffix:
            size: 3
            remove: true
      - name: quilkin.filters.token_router.v1alpha1.TokenRouter
```
