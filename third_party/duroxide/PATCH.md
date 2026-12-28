# Vendored duroxide 0.1.32 (TLS patch)

This directory vendors [duroxide](https://github.com/microsoft/duroxide) **0.1.32**
(MIT, Copyright Microsoft Corporation) as reviewed in `docs/30-durable-execution.md`.

The crates.io `sqlite` feature of 0.1.32 enables SQLx
`runtime-tokio-native-tls`. That reintroduces `native-tls` / OpenSSL, which this
repository bans for the distroless runtime. SQLite here is a local file and does
not use TLS.

The intentional differences from the published crate are the `sqlx`
dependency line in `Cargo.toml`:

- published: `features = ["runtime-tokio-native-tls", "sqlite", "macros", "migrate", "chrono"]`
- vendored: `default-features = false`, `features = ["runtime-tokio", "sqlite", "macros", "migrate"]`

The `chrono` feature is omitted because this runtime stores timestamps as
integers and the workspace cargo-deny policy rejects the unmaintained
`chrono` crate. SQLite 3.54 is selected through the vendored
`third_party/sqlx-sqlite` patch.

Do not float this version. A later duroxide release needs a new review.

Microsoft copyright and the MIT license text are in `LICENSE`.
