# Tech Context

## Toolchain

| Item | Value |
|------|-------|
| Edition | 2021 |
| MSRV | 1.88 (`rust-version` in workspace `Cargo.toml`; Query `retry_tx` needs `AsyncFnMut`) |
| CI Rust versions | 1.88 (tests + proto generation), 1.100.0 (fmt + lint + tests + publish + SLO workload builds) |
| Async runtime | Tokio 1.x |
| gRPC | tonic 0.14, prost 0.14, pbjson 0.8 |
| TLS | rustls via tonic features (`tls-ring`, `tls-native-roots`); `reqwest` uses `rustls-no-provider` so `ring` stays the only crypto provider in the tree |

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
| `linter.yaml` | push/PR to `master` | Formatting, Clippy and dependency usage checks on Rust 1.100.0; protobuf regeneration on MSRV |
| `rust-tests.yml` | push/PR + nightly cron | `cargo test --workspace --doc`, `cargo test --include-ignored` against `local-ydb:nightly` on MSRV and Rust 1.100.0 |
| `publish-crate.yml` | manual dispatch | version bump + crates.io publish on Rust 1.100.0 |
| `slo.yml` | PR label `SLO` + manual dispatch | SLO tests via `ydb-slo-action` v2; workload Docker images build on Rust 1.100.0 |
| `slo-report.yml` | after `SLO` workflow | Publishes SLO report to PR comment |
| `dependencies.yml` | push/PR + nightly cron | `cargo deny` on the published graph (bans/licenses/sources) and advisories on the whole workspace, a `cargo tree` check that each build links one crypto provider, plus the `[workspace.dependencies]` inheritance check |

## Workspace dependency policy

Every third-party dependency of every workspace member is declared once, in the root `Cargo.toml` under `[workspace.dependencies]`; members inherit it with `{ workspace = true }` and may only add `features`. A version requirement in a member manifest is a CI failure (`.github/scripts/check_workspace_deps.py`), as is a `[workspace.dependencies]` entry that no member inherits. The script has an exemption table for dependencies that genuinely cannot be shared; it is empty, and an entry in it has to be argued for.

One requirement per crate keeps a crate at one version in the resolved tree. `deny.toml` enforces the result:

```bash
# the graph a user of the published crates compiles: a second version of any
# crate is an error
cargo deny --locked --all-features --exclude-unpublished --exclude-dev \
    check bans licenses sources -D unmatched-skip -D unnecessary-skip
# RustSec advisories over everything built in this repository
cargo deny --locked --all-features check advisories
```

Duplicates that the workspace cannot collapse are listed in `[bans].skip` with the crates that keep them alive. `-D unmatched-skip -D unnecessary-skip` turns an entry that no longer matches, or that now covers a single-version crate, into a failure, so the list has to be pruned when a bump makes it obsolete. Same for `[advisories].ignore`, which has two entries: `RUSTSEC-2024-0388` (`derivative` unmaintained, being replaced) and `RUSTSEC-2023-0071` (`rsa` timing side channel, no patched release; reached only through the default `jwt-rust-crypto` feature, and `jwt-aws-lc-rs` avoids it).

`cargo deny` runs on `--all-features`, which enables both TLS providers and both JWT backends at once, and `untrusted` is skipped because `aws-lc-rs` and `rustls-webpki` each pin a different version. It cannot isolate one feature set in this workspace (other members enable `ydb`'s defaults), so `dependencies.yml` checks with `cargo tree -i` that the default build links `ring` and no `aws-lc-rs`, and that the `rustls-aws-lc-rs` + `jwt-aws-lc-rs` build links no `ring`.

`--exclude-unpublished` drops the `publish = false` SLO workloads from the graph, `--exclude-dev` drops dev-dependencies; both are checked for advisories by the second invocation but are not part of the single-version rule.

When a duplicate can only be avoided by holding a crate back, the hold goes in `Cargo.lock`, never as an upper bound in `[workspace.dependencies]`: a bound there is published in the `ydb` manifest and constrains every application that uses the same crate. The reason for the hold is a comment next to the requirement. Today there is one: `bon` stays at 3.9.x because 3.10 moved to `darling` 0.24 while `derive_builder` 0.20 — the last release — is capped at `darling` 0.20, and 3.9 accepts both. A `cargo update` that raises `bon` brings the `darling` duplicate back and fails the bans check; the way out is to drop `derive_builder` in favour of `bon`, or to take the duplicate back with a `[bans].skip` entry.

MSRV-sensitive Clippy checks are enabled in root `[workspace.lints.clippy]` via `incompatible_msrv = "warn"`. Clippy derives the MSRV from each package's `rust-version`, inherited from root `[workspace.package]`; CI runs Clippy on Rust 1.100.0 and promotes warnings to errors with `-D warnings`.

The protobuf regeneration container (`ydb-grpc/generate-protobuf.Dockerfile`) intentionally uses Rust 1.88.0 to keep generated code buildable on the declared MSRV. SLO workload images intentionally use Rust 1.100.0.

Do not run `cargo update` or bump dependency versions unless the task requires it. When it does, run both `cargo deny` invocations afterwards: a refreshed lock is exactly where a new duplicate or advisory shows up.

## Features

- `force-exhaustive-all` on `ydb` crate — removes `#[non_exhaustive]` for compile-time enum coverage in downstream crates.
- `rustls-ring` (default) / `rustls-aws-lc-rs` — TLS crypto provider for gRPC (`tonic`) and for the HTTP client used by token endpoints (`src/http_client.rs`). Alternatives: enable one, with `default-features = false` for `aws-lc-rs`.
- `service-account-credentials` — `ServiceAccountCredentials` and its `jsonwebtoken` dependency. `jwt-rust-crypto` (default) / `jwt-aws-lc-rs` select its signing backend; `jsonwebtoken` panics when none or both are enabled.
- `reqwest` is on `rustls-no-provider` and panics when a client is built without a provider, so every client in the crate comes from `http_client::blocking_client()`, which passes a `rustls::ClientConfig` built from the selected provider; nothing installs a process-wide default.

## Publishing

- Manual workflow selects crate (`ydb` / `ydb-grpc` / `ydb-grpc-helpers`) and version part (`patch` / `minor`).
- Script: `.github/scripts/version-up.sh`.
