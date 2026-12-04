# Tech Context

## Toolchain

| Item | Value |
|------|-------|
| Edition | 2021 |
| MSRV | 1.88 (`rust-version` in workspace `Cargo.toml`; Query `retry_tx` needs `AsyncFnMut`) |
| CI Rust versions | 1.88 (tests + proto generation), 1.100.0 (fmt + lint + tests + publish + SLO workload builds) |
| Async runtime | Tokio 1.x |
| gRPC | tonic 0.14, prost 0.14, pbjson 0.8 |
| TLS | rustls via tonic features (`tls-ring`, `tls-native-roots`) |

## Local development

```bash
cargo build --workspace
cargo test --workspace          # unit only; integration tests are #[ignore]
cargo fmt
cargo clippy --workspace --all-targets --no-deps --exclude=ydb-grpc -- -D warnings
```

### Integration tests with local YDB

**Recommended** — repo `docker-compose.yaml` (`ydbplatform/local-ydb:latest`):

```bash
docker compose up -d
export YDB_CONNECTION_STRING='grpc://localhost:2136/local'
cargo test --workspace -- --include-ignored
```

CI uses `ydbplatform/local-ydb:nightly` (see `rust-tests.yml`); image tag may differ from local compose.

## CI workflows

| Workflow | Trigger | What it runs |
|----------|---------|--------------|
| `linter.yaml` | push/PR to `master` | Formatting, Clippy, Cargo dependency lints and pinned cargo-machete on Rust 1.100.0; protobuf regeneration on MSRV |
| `rust-tests.yml` | push/PR + nightly cron | `cargo test --workspace --doc`, `cargo test --include-ignored` against `local-ydb:nightly` on MSRV and Rust 1.100.0 |
| `publish-crate.yml` | manual dispatch | version bump + crates.io publish on Rust 1.100.0 |
| `slo.yml` | PR label `SLO` + manual dispatch | SLO tests via `ydb-slo-action` v2; workload Docker images build on Rust 1.100.0 |
| `slo-report.yml` | after `SLO` workflow | Publishes SLO report to PR comment |

## Workspace dependency policy

Shared versions for `prost`, `tonic`, `pbjson` are declared in the root `Cargo.toml` under `[workspace.dependencies]`. Member crates reference them with `workspace = true`.

All workspace members inherit `[workspace.lints]`. Cargo's `unused_workspace_dependencies`
lint is denied. `unused_dependencies` warns locally; the full source check uses
`CARGO_BUILD_WARNINGS=deny` so partial feature builds do not reject valid dependencies.
CI also runs cargo-machete
at the revision pinned in `linter.yaml`, with `--with-metadata`, to cover development
dependencies and conditional source paths. A dependency must be needed in at least
one supported build path; test-only dependencies belong
in `dev-dependencies`. See `CONTRIBUTING.md` for local checks. The workspace source
check enables `ydb/force-exhaustive-all`; `regenerate-sources` remains in the separate
protobuf regeneration job because it rewrites checked-in sources.

MSRV-sensitive Clippy checks are enabled in root `[workspace.lints.clippy]` via `incompatible_msrv = "warn"`. Clippy derives the MSRV from each package's `rust-version`, inherited from root `[workspace.package]`; CI runs Clippy on Rust 1.100.0 and promotes warnings to errors with `-D warnings`.

The protobuf regeneration container (`ydb-grpc/generate-protobuf.Dockerfile`) intentionally uses Rust 1.88.0 to keep generated code buildable on the declared MSRV. SLO workload images intentionally use Rust 1.100.0.

Do not run `cargo update` or bump dependency versions unless the task requires it.

## Features

- `force-exhaustive-all` on `ydb` crate — removes `#[non_exhaustive]` for compile-time enum coverage in downstream crates.

## Publishing

- Manual workflow selects crate (`ydb` / `ydb-grpc` / `ydb-grpc-helpers`) and version part (`patch` / `minor`).
- Script: `.github/scripts/version-up.sh`.
