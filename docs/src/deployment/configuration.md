# Configuration File

A configuration file sets the endpoints and the filter chain in YAML. Settings
for services and providers are command line flags, see `quilkin --help`.

Quilkin reads the file given with `-c/--config` (or `QUILKIN_CONFIG`), which
defaults to `quilkin.yaml` in the working directory. If that file does not
exist, it reads `/etc/quilkin/quilkin.yaml`. If neither exists, Quilkin starts
without a file.

The file is read once, at startup. To apply changes while Quilkin runs, use the
[filesystem provider](../providers/filesystem.md).

## Example

```yaml
version: v1alpha1
id: my-proxy
filters:
  - name: quilkin.filters.capture.v1alpha1.Capture
    config:
      suffix:
        size: 3
        remove: true
  - name: quilkin.filters.token_router.v1alpha1.TokenRouter
clusters:
  - endpoints:
    - address: 127.0.0.1:26000
      metadata:
        quilkin.dev:
          tokens:
            - YWJj # base64 for abc
    - address: 127.0.0.1:26001
      metadata:
        quilkin.dev:
          tokens:
            - eHl6 # base64 for xyz
```

## Fields

Unknown fields are an error.

| Field       | Description |
|-------------|-------------|
| `version`   | Always `v1alpha1`. |
| `id`        | Identifier of this instance. Overrides `--service.id`, which defaults to the hostname. |
| `filters`   | The [filter chain](../filters.md): a list of `name` and optional `config`. |
| `clusters`  | A list of clusters. Each has an `endpoints` list. |
| `icao_code` | The ICAO code of this instance's location, see [QCMP](../services/qcmp.md#datacenter-latency-phoenix). |
| `qcmp_port` | The QCMP port to advertise for this instance. |

Each endpoint has an `address` (`IP:port` or `hostname:port`) and optional
`metadata`, see [Endpoints](../services/udp.md#endpoints).
