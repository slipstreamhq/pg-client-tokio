//! Live PostgreSQL integration tests for `pg-client-tokio`.
//!
//! Set `PG_TEST_URL` (e.g. `host=127.0.0.1 port=5432 user=postgres password=postgres dbname=postgres`)
//! to run against a real PostgreSQL server. When `PG_TEST_URL` is unset, tests skip unless
//! `REQUIRE_LIVE_PG=1` is set (used in CI to prevent silent skips).
//!
//! Optionally set `PG_TEST_TLS_URL` (e.g. with `sslmode=verify-full sslrootcert=...`) to also
//! exercise `AutoTls` against a TLS-enabled PostgreSQL server.

use futures_lite::StreamExt;
use pg_client_tokio::error::SqlState;
use pg_client_tokio::{
    Config, NoTls, NotificationEvent, Pool, PoolConfig, SimpleQueryMessage, connect,
};
use std::io::Cursor;
use std::time::{Duration, Instant};
use tokio::task::LocalSet;

fn live_url() -> Option<String> {
    match std::env::var("PG_TEST_URL") {
        Ok(url) if !url.trim().is_empty() => Some(url),
        _ => {
            if std::env::var("REQUIRE_LIVE_PG").as_deref() == Ok("1") {
                panic!("REQUIRE_LIVE_PG=1 is set, but PG_TEST_URL is missing or empty");
            }
            None
        }
    }
}

#[tokio::test]
async fn live_queries_pipelining_and_pgbouncer() {
    let Some(url) = live_url() else {
        return;
    };

    let local = LocalSet::new();
    local
        .run_until(async move {
            let client = connect(&url, NoTls).await.expect("connect to live PG");

            let one: i32 = client
                .query_one_scalar("SELECT $1::int + 1", &[&41i32])
                .await
                .unwrap();
            assert_eq!(one, 42);

            let simple = client
                .simple_query("SELECT 'hi' AS greeting")
                .await
                .unwrap();
            let values: Vec<Option<&str>> = simple
                .iter()
                .filter_map(|m| match m {
                    SimpleQueryMessage::Row(r) => Some(r.get(0)),
                    _ => None,
                })
                .collect();
            assert_eq!(values, vec![Some("hi")]);

            // Implicit pipelining: 16 concurrent queries on one !Send connection.
            let client = std::rc::Rc::new(client);
            let mut handles = Vec::new();
            for i in 0..16i32 {
                let c = std::rc::Rc::clone(&client);
                handles.push(tokio::task::spawn_local(async move {
                    let v: i32 = c
                        .query_one_scalar("SELECT $1::int * 2", &[&i])
                        .await
                        .unwrap();
                    (i, v)
                }));
            }
            for h in handles {
                let (i, v) = h.await.unwrap();
                assert_eq!(v, i * 2);
            }

            // pgbouncer / unnamed_statements leaves pg_prepared_statements empty.
            let mut cfg: Config = url.parse().unwrap();
            cfg.unnamed_statements(true);
            let unnamed = cfg.connect(NoTls).await.unwrap();
            let sum: i32 = unnamed
                .query_one_scalar("SELECT $1::int + $2::int", &[&10i32, &32i32])
                .await
                .unwrap();
            assert_eq!(sum, 42);
            let prepared = unnamed
                .query_typed("SELECT name FROM pg_prepared_statements", &[])
                .await
                .unwrap();
            assert!(
                prepared.is_empty(),
                "unnamed_statements must not register server-side prepared statements"
            );
        })
        .await;
}

#[tokio::test]
async fn live_transactions_savepoints_and_drop_rollback() {
    let Some(url) = live_url() else {
        return;
    };

    let local = LocalSet::new();
    local
        .run_until(async move {
            let mut client = connect(&url, NoTls).await.unwrap();
            client
                .batch_execute("CREATE TEMP TABLE tx_live_test (v int)")
                .await
                .unwrap();

            // Commit persists; inner savepoint rollback discards only inner work.
            {
                let mut tx = client.transaction().await.unwrap();
                tx.execute("INSERT INTO tx_live_test VALUES ($1)", &[&1i32])
                    .await
                    .unwrap();
                {
                    let sp = tx.savepoint("inner_sp").await.unwrap();
                    sp.execute("INSERT INTO tx_live_test VALUES ($1)", &[&999i32])
                        .await
                        .unwrap();
                    sp.rollback().await.unwrap();
                }
                tx.commit().await.unwrap();
            }

            // Dropping a transaction without commit rolls back automatically.
            {
                let tx = client.transaction().await.unwrap();
                tx.execute("INSERT INTO tx_live_test VALUES ($1)", &[&2i32])
                    .await
                    .unwrap();
                drop(tx);
            }

            let rows = client
                .query("SELECT v FROM tx_live_test ORDER BY v", &[])
                .await
                .unwrap();
            let vals: Vec<i32> = rows.iter().map(|r| r.get(0)).collect();
            assert_eq!(vals, vec![1]);
        })
        .await;
}

#[tokio::test]
async fn live_copy_in_and_copy_out() {
    let Some(url) = live_url() else {
        return;
    };

    let local = LocalSet::new();
    local
        .run_until(async move {
            let client = connect(&url, NoTls).await.unwrap();
            client
                .batch_execute("CREATE TEMP TABLE copy_live_test (id int, label text)")
                .await
                .unwrap();

            let mut sink = client
                .copy_in("COPY copy_live_test FROM STDIN")
                .await
                .unwrap();
            sink.send(Cursor::new(&b"1\talpha\n2\tbeta\n"[..]))
                .await
                .unwrap();
            let inserted = sink.finish().await.unwrap();
            assert_eq!(inserted, 2);

            let mut stream = client
                .copy_out("COPY (SELECT id, label FROM copy_live_test ORDER BY id) TO STDOUT")
                .await
                .unwrap();
            let mut out = Vec::new();
            while let Some(chunk) = stream.next().await {
                out.extend_from_slice(&chunk.unwrap());
            }
            assert_eq!(String::from_utf8(out).unwrap(), "1\talpha\n2\tbeta\n");
        })
        .await;
}

#[tokio::test]
async fn live_cancel_token_across_threads() {
    let Some(url) = live_url() else {
        return;
    };

    let local = LocalSet::new();
    local
        .run_until(async move {
            let client = connect(&url, NoTls).await.unwrap();
            let token = client.cancel_token();

            // Send CancelToken across to a multi-threaded Tokio worker task.
            let canceller = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                token.cancel_query().await.unwrap();
            });

            let started = Instant::now();
            let err = client
                .execute("SELECT pg_sleep(10)", &[])
                .await
                .unwrap_err();
            canceller.await.unwrap();

            assert_eq!(err.code(), Some(&SqlState::QUERY_CANCELED), "err={err}");
            assert!(
                started.elapsed() < Duration::from_secs(5),
                "cancel should abort pg_sleep promptly"
            );

            // Connection stays healthy after cancellation.
            let ok: i32 = client.query_one_scalar("SELECT 7", &[]).await.unwrap();
            assert_eq!(ok, 7);
        })
        .await;
}

#[tokio::test]
async fn live_listen_and_notify() {
    let Some(url) = live_url() else {
        return;
    };

    let local = LocalSet::new();
    local
        .run_until(async move {
            let listener = connect(&url, NoTls).await.unwrap();
            let notifier = connect(&url, NoTls).await.unwrap();

            listener
                .batch_execute("LISTEN pg_client_tokio_live_chan")
                .await
                .unwrap();
            let mut stream = listener.notifications();

            notifier
                .batch_execute("NOTIFY pg_client_tokio_live_chan, 'hello_tokio'")
                .await
                .unwrap();

            let event = tokio::time::timeout(Duration::from_secs(5), stream.next())
                .await
                .expect("notification timed out")
                .expect("stream ended")
                .expect("notification error");

            match event {
                NotificationEvent::Notification(n) => {
                    assert_eq!(n.channel(), "pg_client_tokio_live_chan");
                    assert_eq!(n.payload(), "hello_tokio");
                }
                other => panic!("unexpected notification event: {other:?}"),
            }
        })
        .await;
}

#[tokio::test]
async fn live_pool_warm_up_reset_on_return_health_check_and_metrics() {
    let Some(url) = live_url() else {
        return;
    };

    let local = LocalSet::new();
    let cfg: Config = url.parse().unwrap();
    let pool = Pool::new_in_local_set(
        PoolConfig::new(cfg)
            .max_size(2)
            .on_connect_sql("SET application_name = 'tokio_live_pool'")
            .reset_on_return(true)
            .test_before_acquire(true),
        NoTls,
        &local,
    )
    .unwrap();
    local
        .run_until(async move {
            pool.warm_up(2).await.unwrap();
            assert_eq!(pool.status().idle, 2);
            assert_eq!(pool.metrics().connections_opened, 2);

            let pid1: i32 = {
                let c = pool.get().await.unwrap();
                let app: String = c
                    .query_one_scalar("SHOW application_name", &[])
                    .await
                    .unwrap();
                assert_eq!(app, "tokio_live_pool");

                c.batch_execute("CREATE TEMP TABLE tokio_reset_probe (x int)")
                    .await
                    .unwrap();
                let v: i32 = c
                    .query_one_scalar("SELECT $1::int", &[&55i32])
                    .await
                    .unwrap();
                assert_eq!(v, 55);
                c.query_one_scalar("SELECT pg_backend_pid()", &[])
                    .await
                    .unwrap()
            };

            // Wait for background DISCARD ALL cleaner.
            for _ in 0..200 {
                if pool.status().idle == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(pool.status().idle, 2);

            let pid2: i32 = {
                let c = pool.get().await.unwrap();
                let pid: i32 = c
                    .query_one_scalar("SELECT pg_backend_pid()", &[])
                    .await
                    .unwrap();
                assert_eq!(pid, pid1);

                let err = c
                    .query_one("SELECT x FROM tokio_reset_probe", &[])
                    .await
                    .unwrap_err();
                assert_eq!(err.code(), Some(&SqlState::UNDEFINED_TABLE));

                // Re-running the cached query re-prepares cleanly after DISCARD ALL.
                let v: i32 = c
                    .query_one_scalar("SELECT $1::int", &[&77i32])
                    .await
                    .unwrap();
                assert_eq!(v, 77);
                pid
            };

            for _ in 0..200 {
                if pool.status().idle == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }

            let pid_other: i32 = {
                let a = pool.get().await.unwrap();
                let b = pool.get().await.unwrap();
                let pa: i32 = a
                    .query_one_scalar("SELECT pg_backend_pid()", &[])
                    .await
                    .unwrap();
                let pb: i32 = b
                    .query_one_scalar("SELECT pg_backend_pid()", &[])
                    .await
                    .unwrap();
                if pa == pid2 { pb } else { pa }
            };

            for _ in 0..200 {
                if pool.status().idle == 2 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }

            // Kill both idle backends server-side and wait for exit.
            let admin = connect(&url, NoTls).await.unwrap();
            for dead_pid in [pid2, pid_other] {
                admin
                    .execute("SELECT pg_terminate_backend($1)", &[&dead_pid])
                    .await
                    .unwrap();
                for _ in 0..200 {
                    let count: i64 = admin
                        .query_one_scalar(
                            "SELECT count(*) FROM pg_stat_activity WHERE pid = $1",
                            &[&dead_pid],
                        )
                        .await
                        .unwrap();
                    if count == 0 {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }

            // Next checkout transparently discards the dead idle backends and opens a fresh one.
            let fresh = pool.get().await.unwrap();
            let fresh_pid: i32 = fresh
                .query_one_scalar("SELECT pg_backend_pid()", &[])
                .await
                .unwrap();
            assert_ne!(fresh_pid, pid2);
            assert_ne!(fresh_pid, pid_other);
            drop(fresh);

            let m = pool.metrics();
            assert_eq!(m.checkouts, 5, "metrics={m:?}");
            assert_eq!(m.idle_hits, 4, "metrics={m:?}");
            assert_eq!(m.connections_opened, 3, "metrics={m:?}");
            assert!(
                m.idle_evictions + m.health_check_failures >= 2,
                "metrics={m:?}"
            );
            assert!(
                m.dirty_returns >= 5 && m.dirty_recovered >= 4,
                "metrics={m:?}"
            );

            pool.close();
            assert!(pool.is_closed());
            assert!(pool.get().await.is_err());
        })
        .await;
}

#[cfg(feature = "rustls")]
#[tokio::test]
async fn live_auto_tls_verify_full() {
    let Ok(tls_url) = std::env::var("PG_TEST_TLS_URL") else {
        return;
    };
    if tls_url.trim().is_empty() {
        return;
    }

    let local = LocalSet::new();
    local
        .run_until(async move {
            let client = connect(&tls_url, pg_client_tokio::AutoTls)
                .await
                .expect("AutoTls connect to live PG");
            let ssl: bool = client
                .query_one_scalar(
                    "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
                    &[],
                )
                .await
                .unwrap();
            assert!(ssl, "connection must be over TLS");
        })
        .await;
}

#[tokio::test]
async fn live_session_transaction_and_query_timeouts() {
    let Some(url) = live_url() else {
        return;
    };

    let local = LocalSet::new();
    local
        .run_until(async move {
            // 1. Session-level startup timeouts applied in zero extra round trips.
            let mut cfg: Config = url.parse().unwrap();
            cfg.statement_timeout(Duration::from_millis(150))
                .lock_timeout(Duration::from_millis(250))
                .idle_in_transaction_session_timeout(Duration::from_secs(5))
                .idle_session_timeout(Duration::from_secs(30));

            let mut client = cfg.connect(NoTls).await.unwrap();
            let st: String = client
                .query_one_scalar("SHOW statement_timeout", &[])
                .await
                .unwrap();
            let lt: String = client
                .query_one_scalar("SHOW lock_timeout", &[])
                .await
                .unwrap();
            let it: String = client
                .query_one_scalar("SHOW idle_in_transaction_session_timeout", &[])
                .await
                .unwrap();
            let is: String = client
                .query_one_scalar("SHOW idle_session_timeout", &[])
                .await
                .unwrap();
            assert_eq!(st, "150ms");
            assert_eq!(lt, "250ms");
            assert_eq!(it, "5s");
            assert_eq!(is, "30s");

            // Server-side statement_timeout aborts slow SQL with 57014.
            let err = client.execute("SELECT pg_sleep(5)", &[]).await.unwrap_err();
            assert_eq!(err.code(), Some(&SqlState::QUERY_CANCELED), "err={err}");

            // Startup session timeouts survive DISCARD ALL!
            client
                .batch_execute("SET statement_timeout = '9s'")
                .await
                .unwrap();
            client.batch_execute("DISCARD ALL").await.unwrap();
            let st_after: String = client
                .query_one_scalar("SHOW statement_timeout", &[])
                .await
                .unwrap();
            assert_eq!(st_after, "150ms");

            // 2. Per-transaction SET LOCAL timeouts revert automatically after rollback/commit.
            {
                let tx = client
                    .build_transaction()
                    .statement_timeout(Duration::from_millis(90))
                    .lock_timeout(Duration::from_millis(75))
                    .start()
                    .await
                    .unwrap();
                let tx_st: String = tx
                    .query_one("SHOW statement_timeout", &[])
                    .await
                    .unwrap()
                    .get(0);
                let tx_lt: String = tx.query_one("SHOW lock_timeout", &[]).await.unwrap().get(0);
                assert_eq!(tx_st, "90ms");
                assert_eq!(tx_lt, "75ms");

                let tx_err = tx.execute("SELECT pg_sleep(5)", &[]).await.unwrap_err();
                assert_eq!(
                    tx_err.code(),
                    Some(&SqlState::QUERY_CANCELED),
                    "err={tx_err}"
                );
                tx.rollback().await.unwrap();
            }
            let st_reverted: String = client
                .query_one_scalar("SHOW statement_timeout", &[])
                .await
                .unwrap();
            let lt_reverted: String = client
                .query_one_scalar("SHOW lock_timeout", &[])
                .await
                .unwrap();
            assert_eq!(st_reverted, "150ms");
            assert_eq!(lt_reverted, "250ms");

            // 3. Client-side `with_timeout` cancels backend promptly and leaves connection healthy.
            let mut unlimited_cfg: Config = url.parse().unwrap();
            unlimited_cfg.statement_timeout(Duration::ZERO);
            let unlimited = unlimited_cfg.connect(NoTls).await.unwrap();

            let started = Instant::now();
            let err = unlimited
                .with_timeout(
                    Duration::from_millis(120),
                    unlimited.execute("SELECT pg_sleep(10)", &[]),
                )
                .await
                .unwrap_err();
            assert!(err.is_timeout(), "expected timeout error, got {err}");
            assert!(started.elapsed() < Duration::from_secs(2));

            // Next query completes promptly because CancelRequest aborted pg_sleep(10) on PG 18.
            let ok: i32 = unlimited.query_one_scalar("SELECT 42", &[]).await.unwrap();
            assert_eq!(ok, 42);
            assert!(
                started.elapsed() < Duration::from_secs(3),
                "subsequent query should not wait for pg_sleep(10)"
            );
        })
        .await;
}

#[cfg(feature = "gssapi")]
#[tokio::test]
async fn live_mit_kdc_kerberos_interop() {
    let Ok(port_str) = std::env::var("PG_INTEROP_AUTH_PORT") else {
        return;
    };
    if port_str.trim().is_empty() {
        return;
    }
    let port: u16 = port_str.parse().expect("valid PG_INTEROP_AUTH_PORT");
    let kdc_addr = std::env::var("PG_INTEROP_KDC_ADDR").expect("PG_INTEROP_KDC_ADDR");
    let realm = std::env::var("PG_INTEROP_REALM").expect("PG_INTEROP_REALM");
    let krb5_conf = std::path::PathBuf::from(
        std::env::var("PG_INTEROP_KRB5_CONF").expect("PG_INTEROP_KRB5_CONF"),
    );
    let alice_keytab = std::path::PathBuf::from(
        std::env::var("PG_INTEROP_ALICE_KEYTAB").expect("PG_INTEROP_ALICE_KEYTAB"),
    );
    let alice_ccache = std::path::PathBuf::from(
        std::env::var("PG_INTEROP_ALICE_CCACHE").expect("PG_INTEROP_ALICE_CCACHE"),
    );

    let local = LocalSet::new();
    local
        .run_until(async move {
            let principal = format!("alice@{realm}");

            let mut keytab_cfg: Config = format!(
                "host=localhost hostaddr=127.0.0.1 port={port} dbname=postgres user=alice sslmode=disable require_auth=gss krbsrvname=postgres"
            )
            .parse()
            .unwrap();
            keytab_cfg.gssapi(
                pg_client_tokio::GssapiConfig::keytab(&principal, &alice_keytab)
                    .with_realm(&realm)
                    .with_kdc(&kdc_addr)
                    .with_krb5_conf(&krb5_conf),
            );
            let client = keytab_cfg
                .connect(NoTls)
                .await
                .expect("tokio live Kerberos keytab connect");
            let sys_user: Option<String> = client
                .query_one_scalar("SELECT SYSTEM_USER", &[])
                .await
                .unwrap();
            assert_eq!(sys_user.as_deref(), Some(format!("gss:{principal}").as_str()));

            let mut ccache_cfg: Config = format!(
                "host=localhost hostaddr=127.0.0.1 port={port} dbname=postgres user=alice sslmode=disable require_auth=gss"
            )
            .parse()
            .unwrap();
            ccache_cfg.gssapi(
                pg_client_tokio::GssapiConfig::ccache(Some(alice_ccache))
                    .with_realm(&realm)
                    .with_kdc(&kdc_addr)
                    .with_krb5_conf(&krb5_conf),
            );
            let ccache_client = ccache_cfg
                .connect(NoTls)
                .await
                .expect("tokio live Kerberos ccache connect");
            let v: i32 = ccache_client.query_one_scalar("SELECT 1", &[]).await.unwrap();
            assert_eq!(v, 1);
        })
        .await;
}

#[tokio::test]
async fn live_pg18_oauthbearer_interop() {
    let Ok(port_str) = std::env::var("PG_INTEROP_AUTH_PORT") else {
        return;
    };
    if port_str.trim().is_empty() {
        return;
    }
    let port: u16 = port_str.parse().expect("valid PG_INTEROP_AUTH_PORT");

    let local = LocalSet::new();
    local
        .run_until(async move {
            let mut ok_cfg: Config = format!(
                "host=localhost hostaddr=127.0.0.1 port={port} dbname=postgres user=oauth_user sslmode=disable require_auth=oauth"
            )
            .parse()
            .unwrap();
            ok_cfg.oauth_token_provider(|_| Ok("valid-oauth-token-alice".to_string()));
            let client = ok_cfg
                .connect(NoTls)
                .await
                .expect("tokio live PG 18 OAUTHBEARER connect");
            let sys_user: Option<String> = client
                .query_one_scalar("SELECT SYSTEM_USER", &[])
                .await
                .unwrap();
            assert_eq!(sys_user.as_deref(), Some("oauth:oauth_user"));

            let mut bad_cfg: Config = format!(
                "host=localhost hostaddr=127.0.0.1 port={port} dbname=postgres user=oauth_user sslmode=disable require_auth=oauth"
            )
            .parse()
            .unwrap();
            bad_cfg.oauth_token_provider(|_| Ok("expired-token".to_string()));
            let err = bad_cfg.connect(NoTls).await.unwrap_err();
            assert!(err.as_db_error().is_some(), "err={err}");
        })
        .await;
}
