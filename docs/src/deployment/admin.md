# Administration

## Admin HTTP server

Quilkin serves an HTTP admin API on `[::]:8000`. Set the address with
`--admin.address`, or turn it off with `--admin.enabled=false`. Do not expose
it to the internet.

| Path                   | Description |
|------------------------|-------------|
| `/live`, `/livez`      | Liveness probe. Returns 200 unless Quilkin has panicked. |
| `/ready`, `/readyz`    | Readiness probe. Returns 200 once every enabled provider has loaded its configuration. Without providers, always 200. |
| `/metrics`             | [Prometheus metrics](./metrics.md). |
| `/config`              | The current endpoints and filter chain, as JSON. |
| `/debug/pprof/profile` | CPU profile in pprof format (Linux). Query parameters: `seconds` (default 2) and `frequency` (default 100). Needs a writable `/tmp`. |
| `/debug/pprof/allocs`  | Heap profile in pprof format. |

For Kubernetes probes on a proxy, use a short `periodSeconds` (e.g. 1) and a
high `failureThreshold` (e.g. 60), so a proxy that is waiting for configuration
is not restarted.

## Logging

Quilkin logs at `INFO` level by default. Set the level with the `RUST_LOG`
environment variable, using
[`EnvFilter` syntax](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html),
for example `RUST_LOG=quilkin=debug`. Verbose logging reduces performance.

`--log-format` selects `json`, `plain` or `pretty` output. The default, `auto`,
writes JSON when stdout is not a terminal. `--sys.log.dir` also writes logs to
hourly rotated files in a directory.

## Shutdown

On `SIGTERM` or `SIGINT`, Quilkin waits until the active sessions expire, which takes up to 60 seconds after their last
packet. `--termination-timeout` (e.g. `30s`) sets a maximum wait. In Kubernetes,
set `terminationGracePeriodSeconds` higher than the wait.
