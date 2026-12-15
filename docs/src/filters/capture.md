# Capture

```text
quilkin.filters.capture.v1alpha1.Capture
```

Copies bytes from the packet into [dynamic metadata](../filters.md#dynamic-metadata),
usually a routing token for [TokenRouter](token_router.md). If nothing is
captured, the packet is dropped.

## Configuration

```yaml
filters:
  - name: quilkin.filters.capture.v1alpha1.Capture
    config:
      metadataKey: myapp.com/token # Optional, default quilkin.dev/capture
      suffix:
        size: 3
        remove: true
```

Set exactly one strategy:

| Strategy   | Fields                      | Captures                                          |
|------------|-----------------------------|---------------------------------------------------|
| `prefix`   | `size`, `remove` (optional) | `size` bytes at the start of the packet           |
| `suffix`   | `size`, `remove` (optional) | `size` bytes at the end of the packet             |
| `regex`    | `pattern`                   | The matches of a regular expression               |
| `quicDcid` | `size`                      | The destination connection ID of a [QUIC](https://datatracker.ietf.org/doc/html/rfc9000) packet |

With `remove: true`, the captured bytes are removed from the packet before it is
forwarded.

The filter also sets `<metadataKey>/is_present` to `true` or `false`.
