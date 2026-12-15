# Match

```text
quilkin.filters.match.v1alpha1.Match
```

Runs one filter out of several, depending on a value in
[dynamic metadata](../filters.md#dynamic-metadata), like a `switch` statement.

## Configuration

```yaml
filters:
  - name: quilkin.filters.capture.v1alpha1.Capture
    config:
      metadataKey: myapp.com/token
      prefix:
        size: 3
  - name: quilkin.filters.match.v1alpha1.Match
    config:
      on_read:
        metadataKey: myapp.com/token
        branches:
          - value: abc
            name: quilkin.filters.pass.v1alpha1.Pass
        fallthrough:
          name: quilkin.filters.drop.v1alpha1.Drop
```

`on_read` applies to packets from clients and `on_write` to packets from
endpoints. Each takes:

* `metadataKey`: the metadata key to compare.
* `branches`: a list of `value` and the filter (`name`, `config`) to run when
  the metadata equals `value`.
* `fallthrough`: the filter to run when no branch matches. Defaults to
  [Drop](drop.md).

## Metrics

* `quilkin_filter_int_counter{label="packets_matched_total"}`: packets that
  matched a branch.
* `quilkin_filter_int_counter{label="packets_fallthrough_total"}`: packets that
  went to `fallthrough`.
