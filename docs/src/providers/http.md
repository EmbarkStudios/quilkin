# HTTP Provider

The HTTP provider serves a REST API to manage endpoints and the
[filter chain](../filters.md) at runtime, for example from a matchmaker or a
test harness.

```sh
quilkin --service.udp --provider.http
```

It listens on `[::]:9000` by default. Set another address with
`--provider.http.address`.

Changes apply immediately and are not saved. After a restart the configuration
is empty.

## Endpoints

| Method   | Path                   | Body             | Description                                  |
|----------|------------------------|------------------|----------------------------------------------|
| `GET`    | `/endpoints`           |                  | List all endpoints                           |
| `POST`   | `/endpoints`           | endpoint         | Add an endpoint, or replace one with the same address |
| `POST`   | `/endpoints/bulk`      | array of endpoints | Add or replace several endpoints           |
| `PUT`    | `/endpoints`           | array of endpoints | Replace all endpoints                      |
| `DELETE` | `/endpoints`           |                  | Remove all endpoints                         |
| `DELETE` | `/endpoints/{address}` |                  | Remove the endpoint at `{address}`           |

An endpoint is a JSON object with an `address` and optional `metadata`. See
[Endpoints](../services/udp.md#endpoints) for the `tokens` field.

```sh
curl -X POST http://localhost:9000/endpoints \
  -H 'Content-Type: application/json' \
  -d '{"address":"203.0.113.1:7777","metadata":{"quilkin.dev":{"tokens":["MXg3aWp5Ng=="]}}}'
```

## Filter chain

| Method   | Path           | Body              | Description                |
|----------|----------------|-------------------|----------------------------|
| `GET`    | `/filterchain` |                   | Get the filter chain       |
| `PUT`    | `/filterchain` | array of filters  | Replace the filter chain   |
| `DELETE` | `/filterchain` |                   | Set an empty filter chain  |

Filters use the same format as the `filters` list of the
[configuration file](../deployment/configuration.md):

```sh
curl -X PUT http://localhost:9000/filterchain \
  -H 'Content-Type: application/json' \
  -d '[{"name":"quilkin.filters.capture.v1alpha1.Capture","config":{"suffix":{"size":3,"remove":true}}},
       {"name":"quilkin.filters.token_router.v1alpha1.TokenRouter"}]'
```
