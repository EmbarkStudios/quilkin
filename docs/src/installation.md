# Installation

## Container image

```shell
docker pull ghcr.io/embarkstudios/quilkin:<version>
```

Releases are tagged `YYYY.M.PATCH` and `latest`. Builds from `main` are tagged
with the commit's short SHA, such as `41673c8`. See the
[package page](https://github.com/embarkstudios/quilkin/pkgs/container/quilkin)
for the available tags.

## From source

Quilkin is not published to crates.io. Install it from a Git tag:

```shell
cargo install --git https://github.com/EmbarkStudios/quilkin --tag v<version> quilkin
```
