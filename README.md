# `pg-client-tokio`

> [!WARNING]
> **NB: Beta software — use with caution.** This crate is in beta and under active development; public APIs and interfaces may change without further notice prior to `1.0`.

A **`#![forbid(unsafe_code)]`**, driverless, thread-per-core (`!Send`) PostgreSQL client and per-shard connection pool for **`tokio::task::LocalSet`** (and Tokio `LocalRuntime`), powered by [`pg-client-core`](https://github.com/slipstreamhq/pg-client-core).

---

## Why `pg-client-tokio`?

For thread-per-core Tokio services (one `current_thread` runtime + `LocalSet` per core, Actix-web workers, or cross-platform local-executor apps on Linux, macOS, and Windows):

- **Driverless (`!Send`) connection core:** No background `tokio::spawn(connection)` task to babysit or leak, and zero `Arc`/`Mutex`/channel hops between your query future and the socket. Whichever query is being polled drives the socket directly.
- **Implicit same-tick pipeline coalescing:** Queries take `&self` and run concurrently (e.g. via `tokio::join!` or sibling `spawn_local` tasks sharing `Rc<Client>`), coalescing writes queued in the same tick into a single socket write.
- **Bounded response buffering & cancellation safety:** Dropping a query, row stream, statement, portal, or `COPY IN` sink mid-flight never corrupts framing or stalls later queries, and `max_buffered_response_bytes` + `unread_stream_timeout` prevent forgotten streams from deadlocking a connection.
- **Built-in per-shard `Pool` & PgBouncer compatibility:** Lock-free `Vec` checkout, FIFO waiters, bounded `max_connecting`, idle/lifetime expiry, `PoolConfig::on_connect_sql` / `on_connect` session init hooks, `Pool::warm_up`, `Pool::close` / `is_closed`, a single per-shard cleaner task that drains or cancels abandoned connections, and `Config::unnamed_statements(true)` for PgBouncer / RDS Proxy transaction pooling.
- **Built-in TLS & auth:** Optional `rustls` (enabled by default) with PostgreSQL `SSLRequest`, PG 17 `sslnegotiation=direct` (`ALPN: postgresql`), `sslmode=disable|prefer|require|verify-ca|verify-full`, ergonomic `RustlsConnector::builder()` / `with_ca_pem` / `with_client_cert_pem`, SCRAM-SHA-256 and SCRAM-SHA-256-PLUS channel binding, PostgreSQL 18 SASL `OAUTHBEARER` (RFC 7628), libpq `require_auth` downgrade protection, dynamic per-connection `PasswordProvider` / `OAuthTokenProvider`, `Config::from_env()`, optional pure-Rust Kerberos 5 / GSS-API (`gssapi` feature), optional AWS RDS IAM SigV4 & OIDC helpers (`cloud-auth` feature), MD5, cleartext, multi-host failover, `load_balance_hosts`, and `target_session_attrs`.
- **Cross-thread `CancelToken`:** `CancelToken` is `Send + Sync` and can cancel an in-flight query from any Tokio runtime (including multi-threaded tasks outside a `LocalSet`).

> **Runtime requirement:** `Client` and `Pool` are `!Send` and use `tokio::task::spawn_local` for deferred pipeline flushes and pool cleanup, so they must be driven inside a `tokio::task::LocalSet` (or `tokio::runtime::LocalRuntime`).

---

## Quick Start

```rust,no_run
use pg_client_tokio::{Error, NoTls, connect};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let client = connect("host=localhost user=postgres", NoTls).await?;
            let rows = client.query("SELECT $1::TEXT", &[&"hello world"]).await?;
            let value: &str = rows[0].get(0);
            assert_eq!(value, "hello world");
            Ok(())
        })
        .await
}
```

### Per-Shard Pool

```rust,no_run
use pg_client_tokio::{Config, Error, NoTls, Pool, PoolConfig};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Error> {
    let config: Config = "host=localhost user=postgres".parse()?;
    let local = tokio::task::LocalSet::new();
    // Can be built before entering `run_until` via `Pool::new_in_local_set`,
    // or inside `run_until` via `Pool::new`.
    let pool = Pool::new_in_local_set(PoolConfig::new(config).max_size(8), NoTls, &local)?;
    local
        .run_until(async move {
            let client = pool.get().await?;
            let row = client.query_one("SELECT 1::INT4", &[]).await?;
            let n: i32 = row.get(0);
            assert_eq!(n, 1);
            Ok(())
        })
        .await
}
```

---

## Verification

```bash
cargo test --all-features
cargo test --no-default-features
cargo clippy --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --all-features --no-deps
```

---

## License

Dual-licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE) at your option.
