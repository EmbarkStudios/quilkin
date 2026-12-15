# Filesystem Provider

The filesystem provider watches a [configuration file](../deployment/configuration.md)
and applies its endpoints and filter chain every time the file changes.

```sh
quilkin --service.udp --provider.fs --provider.fs.path quilkin.yaml
```

`--provider.fs.path` defaults to `/etc/quilkin/config.yaml`.

Use this provider when the configuration changes at runtime. The file given
with `-c/--config` is read only once, at startup.

## Static provider

For endpoints that never change, list them on the command line instead:

```sh
quilkin --service.udp --provider.static.endpoints 10.0.0.1:7777,10.0.0.2:7777
```
