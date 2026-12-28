# Vendored sqlx-sqlite 0.8.6 (SQLite advisory patch)

This directory vendors [sqlx-sqlite](https://crates.io/crates/sqlx-sqlite)
**0.8.6** (MIT OR Apache-2.0) so the workspace can select
`libsqlite3-sys` 0.39 or later.

Published 0.8.6 requires `libsqlite3-sys` `0.30.1`, which cannot resolve to
the patched 0.39 line that bundles SQLite 3.54. That older bundled SQLite is
affected by RUSTSEC-2026-0459 / CVE-2026-119375.

The only intentional difference from the published crate is the
`libsqlite3-sys` version requirement in `Cargo.toml`:

- published: `version = "0.30.1"`
- vendored: `version = ">=0.39.0, <0.41.0"`

sqlx 0.9 is not used: that line declares Rust 1.94, and this repository
pins 1.92.0. Do not float duroxide to pick up a newer sqlx.

License texts from the published crate are in `LICENSE-MIT` and
`LICENSE-APACHE`.
