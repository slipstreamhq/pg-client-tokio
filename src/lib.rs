//! A driverless, thread-per-core (`!Send`) PostgreSQL client and per-shard connection
//! pool for [`tokio::task::LocalSet`], powered by [`pg_client_core`].
//!
//! ```no_run
//! use pg_client_tokio::{Error, NoTls, connect};
//!
//! # async fn example() -> Result<(), Error> {
//! // Drive inside a `tokio::task::LocalSet` (or `LocalRuntime`).
//! // There is no background connection task to spawn: the client does its own I/O
//! // as its queries are polled.
//! let client = connect("host=localhost user=postgres", NoTls).await?;
//!
//! let rows = client.query("SELECT $1::TEXT", &[&"hello world"]).await?;
//! let value: &str = rows[0].get(0);
//! assert_eq!(value, "hello world");
//! # Ok(())
//! # }
//! ```
//!
//! Queries take `&self` and may run concurrently, pipelined on one connection in the order
//! they are first polled. [`Pool`] is a per-shard connection pool.
//!
//! # What the compiler prevents
//!
//! A client stays on its shard:
//!
//! ```compile_fail
//! fn check<T: Send>(_: T) {}
//! fn moves(client: pg_client_tokio::Client) {
//!     check(client);
//! }
//! ```
//!
//! A connection cannot go back to the pool while results are still arriving on it:
//!
//! ```compile_fail
//! # use pg_client_tokio::{Pool, types::ToSql};
//! async fn returns_early(pool: &Pool) {
//!     let client = pool.get().await.unwrap();
//!     let params: [&dyn ToSql; 0] = [];
//!     let stream = client.query_raw("SELECT 1", params).await.unwrap();
//!     drop(client);
//!     drop(stream);
//! }
//! ```
//!
//! A transaction cannot commit while results are still arriving in it:
//!
//! ```compile_fail
//! # use pg_client_tokio::{Client, types::ToSql};
//! async fn commits_early(client: &mut Client) {
//!     let tx = client.transaction().await.unwrap();
//!     let params: [&dyn ToSql; 0] = [];
//!     let stream = tx.query_raw("SELECT 1", params).await.unwrap();
//!     tx.commit().await.unwrap();
//!     drop(stream);
//! }
//! ```

#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![cfg_attr(doc, deny(rustdoc::broken_intra_doc_links))]

pub mod runtime;

pub use pg_client_core::auth;
pub use pg_client_core::error;
pub use pg_client_core::row;
pub use pg_client_core::types;

/// Utilities for working with the PostgreSQL binary copy format.
pub mod binary_copy {
    pub use pg_client_core::binary_copy::BinaryCopyOutRow;

    /// A type which serializes rows into the PostgreSQL binary copy format.
    pub type BinaryCopyInWriter<'a> =
        pg_client_core::binary_copy::BinaryCopyInWriter<'a, crate::runtime::TokioLocalRuntime>;

    /// A stream of rows deserialized from the PostgreSQL binary copy format.
    pub type BinaryCopyOutStream<'a> =
        pg_client_core::binary_copy::BinaryCopyOutStream<'a, crate::runtime::TokioLocalRuntime>;
}

/// Connection configuration.
pub mod config {
    pub use crate::Config;
    pub use pg_client_core::config::{
        ChannelBinding, GssEncMode, Host, LoadBalanceHosts, ReplicationMode, SslCertMode, SslMode,
        SslNegotiation, SslProtocolVersion, TargetSessionAttrs,
    };
}

/// A per-shard connection pool.
pub mod pool {
    use crate::runtime::{LocalTaskHandle, TokioLocalRuntime};
    use crate::{Error, Tls};
    use tokio::task::LocalSet;

    pub use pg_client_core::pool::{PoolMetrics, PoolStatus};

    /// Settings for a [`Pool`]. `Send + Clone`, so one value can be handed to
    /// each shard, which then builds its own pool from it.
    pub type PoolConfig = pg_client_core::PoolConfig<TokioLocalRuntime>;

    /// Async per-connection initialization hook for [`PoolConfig::on_connect`].
    pub type OnConnectHook = pg_client_core::OnConnectHook<TokioLocalRuntime>;

    /// A connection checked out of a [`Pool`]. Dropping it returns the connection.
    pub type PooledClient = pg_client_core::PooledClient<TokioLocalRuntime>;

    /// A per-shard pool of connections. Clones share the same connections.
    ///
    /// `max_size` is per shard: the total against the server is shards times `max_size`.
    ///
    /// Session state such as `SET` persists across checkouts, as in most pools. A connection
    /// on which [`Client::notifications`](crate::Client::notifications) was called is closed
    /// when it comes back, so its `LISTEN` subscriptions never reach another borrower.
    #[derive(Clone, Debug)]
    pub struct Pool(pg_client_core::Pool<TokioLocalRuntime>);

    impl Pool {
        /// Creates this shard's pool inside the active [`LocalSet`] (or `LocalRuntime`).
        /// No connection opens until one is needed.
        pub fn new(config: PoolConfig, tls: impl Into<Tls>) -> Result<Pool, Error> {
            pg_client_core::Pool::new(config, tls).map(Pool)
        }

        /// Like [`new`](Self::new), but spawns the pool's background cleaner task onto
        /// `local_set` explicitly so the pool can be constructed before entering
        /// [`LocalSet::run_until`].
        pub fn new_in_local_set(
            config: PoolConfig,
            tls: impl Into<Tls>,
            local_set: &LocalSet,
        ) -> Result<Pool, Error> {
            pg_client_core::Pool::new_with_spawner(TokioLocalRuntime, config, tls, move |work| {
                Ok::<_, std::convert::Infallible>(LocalTaskHandle::new(local_set.spawn_local(work)))
            })
            .map(Pool)
        }

        /// Returns a connection, opening one or waiting in line as needed. Dropping the
        /// returned client gives its connection back.
        pub async fn get(&self) -> Result<PooledClient, Error> {
            self.0.get().await
        }

        /// Pre-opens idle connections up to `count` (capped at `max_size`), running any
        /// configured `on_connect_sql` / `on_connect` hooks on each.
        pub async fn warm_up(&self, count: usize) -> Result<usize, Error> {
            self.0.warm_up(count).await
        }

        /// Closes this pool, rejecting future checkouts, waking queued waiters with
        /// `Error::closed()`, closing idle connections, and cancelling the cleaner task.
        pub fn close(&self) {
            self.0.close();
        }

        /// Reports whether [`close`](Self::close) has been called on this pool.
        pub fn is_closed(&self) -> bool {
            self.0.is_closed()
        }

        /// Returns a point-in-time view of this pool.
        pub fn status(&self) -> PoolStatus {
            self.0.status()
        }

        /// Returns cumulative lifetime metrics for this pool.
        pub fn metrics(&self) -> PoolMetrics {
            self.0.metrics()
        }

        /// Borrows the underlying runtime-generic [`pg_client_core::Pool`].
        #[inline]
        pub fn as_core(&self) -> &pg_client_core::Pool<TokioLocalRuntime> {
            &self.0
        }

        /// Unwraps the underlying runtime-generic [`pg_client_core::Pool`].
        #[inline]
        pub fn into_core(self) -> pg_client_core::Pool<TokioLocalRuntime> {
            self.0
        }
    }

    impl AsRef<pg_client_core::Pool<TokioLocalRuntime>> for Pool {
        #[inline]
        fn as_ref(&self) -> &pg_client_core::Pool<TokioLocalRuntime> {
            &self.0
        }
    }

    impl From<Pool> for pg_client_core::Pool<TokioLocalRuntime> {
        #[inline]
        fn from(pool: Pool) -> Self {
            pool.0
        }
    }

    impl From<pg_client_core::Pool<TokioLocalRuntime>> for Pool {
        #[inline]
        fn from(pool: pg_client_core::Pool<TokioLocalRuntime>) -> Self {
            Self(pool)
        }
    }
}

/// Connects to a PostgreSQL database.
///
/// `config` is a libpq-style connection string, as [`Config`] describes. There is nothing
/// to spawn: the returned client does its own I/O as its queries are polled, and closing
/// is a matter of dropping it. Drive the returned client inside a [`tokio::task::LocalSet`].
pub async fn connect(config: &str, tls: impl Into<Tls>) -> Result<Client, Error> {
    pg_client_core::connect(TokioLocalRuntime, config, tls).await
}

/// The capability to request cancellation of in-progress queries on a connection.
///
/// `Send + Sync`: can be moved to any Tokio task or thread and driven outside a `LocalSet`.
pub type CancelToken = pg_client_core::CancelToken<TokioLocalRuntime>;

/// A connection to a PostgreSQL database.
pub type Client = pg_client_core::Client<TokioLocalRuntime>;

/// Connection configuration.
pub type Config = pg_client_core::Config<TokioLocalRuntime>;

/// A sink for `COPY ... FROM STDIN` data.
pub type CopyInSink<'a, U> = pg_client_core::CopyInSink<'a, U, TokioLocalRuntime>;

/// A stream of `COPY ... TO STDOUT` data.
pub type CopyOutStream<'a> = pg_client_core::CopyOutStream<'a, TokioLocalRuntime>;

/// A stream of asynchronous `LISTEN`/`NOTIFY` notifications from the server.
pub type Notifications<'a> = pg_client_core::Notifications<'a, TokioLocalRuntime>;

/// A stream of rows returned by a query.
pub type RowStream<'a> = pg_client_core::RowStream<'a, TokioLocalRuntime>;

/// A stream of messages returned by a simple query.
pub type SimpleQueryStream<'a> = pg_client_core::SimpleQueryStream<'a, TokioLocalRuntime>;

/// A database transaction.
pub type Transaction<'a> = pg_client_core::Transaction<'a, TokioLocalRuntime>;

/// A builder for database transactions.
pub type TransactionBuilder<'a> = pg_client_core::TransactionBuilder<'a, TokioLocalRuntime>;

pub use crate::pool::{OnConnectHook, Pool, PoolConfig, PoolMetrics, PoolStatus, PooledClient};
pub use crate::runtime::{LocalTaskHandle, TokioLocalRuntime, TokioSleep, TokioStream};
pub use pg_client_core::{
    AuthContext, Column, Error, GenericClient, GssEncMode, IsolationLevel, NoTls, Notification,
    NotificationEvent, OAuthTokenProvider, PasswordProvider, Portal, ReplicationMode, RequireAuth,
    RequireAuthMethod, Row, SimpleColumn, SimpleQueryMessage, SimpleQueryRow, SqlState,
    SslCertMode, SslMode, SslNegotiation, SslProtocolVersion, Statement, Tls, ToStatement,
};
#[cfg(feature = "rustls")]
pub use pg_client_core::{AutoTls, RustlsConnector, RustlsConnectorBuilder};
#[cfg(feature = "cloud-auth")]
pub use pg_client_core::{
    AwsCredentials, DEFAULT_RDS_IAM_EXPIRES_SECS, OAuthToken, build_rds_iam_auth_token,
    build_rds_iam_auth_token_at,
};
#[cfg(feature = "gssapi")]
pub use pg_client_core::{GssapiConfig, GssapiCredentialsSource};
