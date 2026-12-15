# Filters

A filter chain is an ordered list of filters. Every packet from a client goes
through the chain, first filter to last. A filter can change the packet, choose
its endpoint, or drop it. When a filter drops a packet, the filters after it do
not see it. Packets from endpoints back to clients go through the chain in
reverse order.

Quilkin has one filter chain, set in the `filters` list of the
[configuration file](./deployment/configuration.md) or by a provider:

```yaml
version: v1alpha1
filters:
  - name: quilkin.filters.capture.v1alpha1.Capture
    config:
      suffix:
        size: 3
        remove: true
  - name: quilkin.filters.token_router.v1alpha1.TokenRouter
```

Each entry has a `name`, which selects the filter, and an optional `config`,
whose format depends on the filter. Run `quilkin generate-config-schema` to
write the JSON schema of every filter's `config`.

## Dynamic metadata

Filters share data about a packet through its dynamic metadata, a set of
key-value pairs that exists while the packet is processed. For example,
[Capture] reads a token from the packet and stores it under a key, and
[TokenRouter] reads that key to choose the endpoint.

By default, both use the key `quilkin.dev/capture`.

## Built-in filters

| Filter        | Description                                                     |
|---------------|-----------------------------------------------------------------|
| [Capture]     | Copy bytes from the packet into dynamic metadata                |
| [Drop]        | Drop every packet                                               |
| [Match]       | Run a different filter depending on a dynamic metadata value    |
| [Pass]        | Pass every packet                                               |
| [TokenRouter] | Send the packet to the endpoints whose token matches a metadata value |

[Capture]: ./filters/capture.md
[Drop]: ./filters/drop.md
[Match]: ./filters/match.md
[Pass]: ./filters/pass.md
[TokenRouter]: ./filters/token_router.md
