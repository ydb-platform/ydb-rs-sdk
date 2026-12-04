# Notice to external contributors

## Common

YDB is a free and open project and we appreciate to receive contributions from our community.

## Contributing code changes

If you would like to contribute a new feature or a bug fix, please discuss your idea first on the GitHub issue.
If there is no issue for your idea, please open one. It may be that somebody is already working on it,
or that there are some complex obstacles that you should know about before starting the implementation.
Usually there are several ways to fix a problem and it is important to find the right approach before spending time on a PR
that cannot be merged.

## Provide a contribution

Before submitting a pull request, check formatting, lints, tests and dependencies:

```bash
cargo fmt --check
cargo clippy --workspace --all-targets --no-deps --exclude=ydb-grpc -- -D warnings
cargo test --workspace
cargo install cargo-machete --git https://github.com/bnjbvr/cargo-machete.git --rev 0d7b0dba9fa90eff25b0af9b787bd31f1062e10a --locked
cargo machete --with-metadata --skip-target-dir --skip ydb-grpc-helpers
CARGO_BUILD_WARNINGS=deny cargo check --workspace --all-targets --locked --features ydb/force-exhaustive-all
```

Keep a direct dependency only if it is needed by at least one supported build
path, including tests, examples, features, platform-specific code or protobuf
generation. Put test-only dependencies in `dev-dependencies`. The CI Cargo check
rejects unused normal and build dependencies; cargo-machete also checks development
dependencies and scans conditional source code. Static analysis can miss uses
in generated code or macros: investigate reports before removing dependencies,
and document any necessary exception with the actual build path that needs it.

The pinned cargo-machete revision includes the build-dependency fix after 0.10.1;
`--with-metadata` is needed to include development dependencies. The deprecated
standalone `ydb-grpc-helpers` crate is outside the checked workspace. Metadata may
update lockfiles; commit any required workspace lockfile changes before running CI.

Use the CI Rust version for the dependency check. Cargo warnings are denied only
in that check, so building a subset of features does not reject dependencies used
by another feature. Extend the check's feature selection when adding features.

The `regenerate-sources` feature rewrites checked-in protobuf code. Validate it
separately with `make proto` and check that generated files have no diff, as the
`check-grpc-build` CI job does.

To make a contribution you should submit a pull request. There will probably be discussion about the pull request and,
if any changes are needed, we would love to work with you to get your pull request merged.

## Other questions

If you have any questions, please mail us at info@ydb.tech.
