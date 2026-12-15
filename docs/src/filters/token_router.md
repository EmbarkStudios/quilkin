# TokenRouter

```text
quilkin.filters.token_router.v1alpha1.TokenRouter
```

Sends each packet to the endpoints that have a token equal to a value in
[dynamic metadata](../filters.md#dynamic-metadata). Endpoint tokens are set in
the endpoint's `quilkin.dev.tokens` metadata, see
[Endpoints](../services/udp.md#endpoints).

The packet is dropped if the metadata key is not set, or if no endpoint has a
matching token.

## Configuration

```yaml
filters:
  - name: quilkin.filters.token_router.v1alpha1.TokenRouter
    config:
      metadataKey: myapp.com/token # Optional, default quilkin.dev/capture
```

## Token routing and access control

[Capture](capture.md) followed by TokenRouter routes each packet by a token that
the client appends to it, and drops packets without a valid token. The tokens
come from an external system, such as a matchmaker, and must be random enough
that they can't be guessed.

```yaml
version: v1alpha1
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

A packet that ends in `abc` goes to `127.0.0.1:26000`, with `abc` removed.
