//! End-to-end loopback tests for `pg-client-tokio` over `tokio::task::LocalSet`.

use pg_client_core::PgRuntime;
use pg_client_tokio::{
    CancelToken, Config, Error, NoTls, Pool, PoolConfig, SimpleQueryMessage, TokioLocalRuntime,
    connect,
};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::LocalSet;

// ---- Minimal PostgreSQL v3 wire helpers ----

fn framed(tag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + body.len());
    out.push(tag);
    out.extend_from_slice(&((body.len() + 4) as i32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

fn auth_ok() -> Vec<u8> {
    framed(b'R', &0i32.to_be_bytes())
}

fn backend_key_data(pid: i32, secret: i32) -> Vec<u8> {
    let mut body = Vec::with_capacity(8);
    body.extend_from_slice(&pid.to_be_bytes());
    body.extend_from_slice(&secret.to_be_bytes());
    framed(b'K', &body)
}

fn parameter_status(name: &str, value: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(name.as_bytes());
    body.push(0);
    body.extend_from_slice(value.as_bytes());
    body.push(0);
    framed(b'S', &body)
}

fn ready_for_query(status: u8) -> Vec<u8> {
    framed(b'Z', &[status])
}

fn row_description_single_text(col_name: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&1i16.to_be_bytes()); // 1 column
    body.extend_from_slice(col_name.as_bytes());
    body.push(0);
    body.extend_from_slice(&0i32.to_be_bytes()); // table oid
    body.extend_from_slice(&0i16.to_be_bytes()); // column attr
    body.extend_from_slice(&25i32.to_be_bytes()); // TEXT oid
    body.extend_from_slice(&(-1i16).to_be_bytes()); // type size
    body.extend_from_slice(&(-1i32).to_be_bytes()); // type modifier
    body.extend_from_slice(&0i16.to_be_bytes()); // text format
    framed(b'T', &body)
}

fn data_row_single_text(val: &str) -> Vec<u8> {
    let mut body = Vec::new();
    body.extend_from_slice(&1i16.to_be_bytes());
    body.extend_from_slice(&(val.len() as i32).to_be_bytes());
    body.extend_from_slice(val.as_bytes());
    framed(b'D', &body)
}

fn command_complete(tag: &str) -> Vec<u8> {
    let mut body = tag.as_bytes().to_vec();
    body.push(0);
    framed(b'C', &body)
}

/// Serves PostgreSQL v3 startup (trust auth) and echoes any `SimpleQuery` SQL text back
/// as a single-column text row. Returns `Some((pid, secret))` if the peer sent a
/// `CancelRequest` instead of a startup packet.
async fn serve_pg_conn<S>(mut stream: S, pid: i32, secret: i32) -> Option<(i32, i32)>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let mut len_buf = [0u8; 4];
    if stream.read_exact(&mut len_buf).await.is_err() {
        return None;
    }
    let len = i32::from_be_bytes(len_buf) as usize;
    let mut rest = vec![0u8; len.saturating_sub(4)];
    stream.read_exact(&mut rest).await.ok()?;

    // CancelRequest: len=16, code=80877102 (0x04d2162e)
    if rest.len() >= 12 && i32::from_be_bytes(rest[0..4].try_into().unwrap()) == 80_877_102 {
        let cancel_pid = i32::from_be_bytes(rest[4..8].try_into().unwrap());
        let cancel_secret = i32::from_be_bytes(rest[8..12].try_into().unwrap());
        return Some((cancel_pid, cancel_secret));
    }

    // Complete startup with Trust auth.
    let mut hello = Vec::new();
    hello.extend_from_slice(&auth_ok());
    hello.extend_from_slice(&parameter_status("server_version", "18.0"));
    hello.extend_from_slice(&parameter_status("client_encoding", "UTF8"));
    hello.extend_from_slice(&backend_key_data(pid, secret));
    hello.extend_from_slice(&ready_for_query(b'I'));
    stream.write_all(&hello).await.ok()?;
    stream.flush().await.ok()?;

    // Serve SimpleQuery (`Q`) messages until EOF or Terminate (`X`).
    let mut tag = [0u8; 1];
    loop {
        if stream.read_exact(&mut tag).await.is_err() {
            return None;
        }
        if stream.read_exact(&mut len_buf).await.is_err() {
            return None;
        }
        let msg_len = i32::from_be_bytes(len_buf) as usize;
        let mut payload = vec![0u8; msg_len.saturating_sub(4)];
        if stream.read_exact(&mut payload).await.is_err() {
            return None;
        }
        match tag[0] {
            b'Q' => {
                let sql = std::str::from_utf8(payload.strip_suffix(&[0]).unwrap_or(&payload))
                    .unwrap_or("")
                    .to_owned();
                let mut reply = Vec::new();
                reply.extend_from_slice(&row_description_single_text("echo"));
                reply.extend_from_slice(&data_row_single_text(&sql));
                reply.extend_from_slice(&command_complete("SELECT 1"));
                reply.extend_from_slice(&ready_for_query(b'I'));
                if stream.write_all(&reply).await.is_err() || stream.flush().await.is_err() {
                    return None;
                }
            }
            b'X' => return None,
            _ => return None,
        }
    }
}

#[test]
fn config_pool_config_cancel_token_and_error_are_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Config>();
    assert_send_sync::<PoolConfig>();
    assert_send_sync::<CancelToken>();
    assert_send_sync::<Error>();
}

#[test]
fn spawn_local_detached_outside_local_set_does_not_panic() {
    TokioLocalRuntime.spawn_local_detached(async {});
}

#[tokio::test(flavor = "current_thread")]
async fn resolve_ip_literal_and_localhost() {
    let v4 = TokioLocalRuntime.resolve("127.0.0.1", 5432).await.unwrap();
    assert_eq!(v4, vec!["127.0.0.1:5432".parse().unwrap()]);

    let v6 = TokioLocalRuntime.resolve("::1", 5432).await.unwrap();
    assert_eq!(v6, vec!["[::1]:5432".parse().unwrap()]);

    let local = TokioLocalRuntime.resolve("localhost", 5432).await.unwrap();
    assert!(!local.is_empty());
    assert!(local.iter().all(|a| a.port() == 5432));
}

#[tokio::test(flavor = "current_thread")]
async fn tcp_connect_and_simple_query_in_local_set() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        serve_pg_conn(stream, 42, 99).await;
    });

    let local = LocalSet::new();
    local
        .run_until(async move {
            let conn_str = format!("host=127.0.0.1 port={port} user=postgres sslmode=disable");
            let client = connect(&conn_str, NoTls).await.unwrap();

            let msgs = client.simple_query("SELECT 'hello'").await.unwrap();
            let row = msgs
                .iter()
                .find_map(|m| match m {
                    SimpleQueryMessage::Row(r) => Some(r.get(0).unwrap().to_owned()),
                    _ => None,
                })
                .unwrap();
            assert_eq!(row, "SELECT 'hello'");
            drop(client);
        })
        .await;

    server.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn same_tick_pipelined_queries_complete_in_fifo_order() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        serve_pg_conn(stream, 7, 13).await;
    });

    let local = LocalSet::new();
    local
        .run_until(async move {
            let conn_str = format!("host=127.0.0.1 port={port} user=postgres sslmode=disable");
            let client = connect(&conn_str, NoTls).await.unwrap();

            // Polled in the same tick via `tokio::join!`: pipelined over one connection
            // with deferred coalesced flushing via `TokioLocalRuntime::defer`.
            let (r1, r2, r3) = tokio::join!(
                client.simple_query("SELECT 1"),
                client.simple_query("SELECT 2"),
                client.simple_query("SELECT 3"),
            );

            let extract = |msgs: Vec<SimpleQueryMessage>| {
                msgs.into_iter()
                    .find_map(|m| match m {
                        SimpleQueryMessage::Row(r) => Some(r.get(0).unwrap().to_owned()),
                        _ => None,
                    })
                    .unwrap()
            };
            assert_eq!(extract(r1.unwrap()), "SELECT 1");
            assert_eq!(extract(r2.unwrap()), "SELECT 2");
            assert_eq!(extract(r3.unwrap()), "SELECT 3");
            drop(client);
        })
        .await;

    server.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn pool_reuses_connection_and_drop_cancels_cleaner() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepted = Arc::new(AtomicUsize::new(0));
    let accepted_srv = accepted.clone();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        accepted_srv.fetch_add(1, Ordering::SeqCst);
        serve_pg_conn(stream, 100, 200).await;
    });

    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(port)
        .user("postgres")
        .ssl_mode(pg_client_tokio::SslMode::Disable);

    let local = LocalSet::new();
    let pool = Pool::new_in_local_set(PoolConfig::new(cfg).max_size(1), NoTls, &local).unwrap();

    local
        .run_until(async move {
            {
                let c1 = pool.get().await.unwrap();
                let _ = c1.simple_query("SELECT 1").await.unwrap();
            }
            assert_eq!(pool.status().idle, 1);
            {
                let c2 = pool.get().await.unwrap();
                let _ = c2.simple_query("SELECT 2").await.unwrap();
            }
            assert_eq!(pool.status().size, 1);
            assert_eq!(pool.status().idle, 1);
            drop(pool);
        })
        .await;

    // `local.await` completes immediately ONLY if dropping `Pool` aborted its cleaner task.
    tokio::time::timeout(Duration::from_secs(2), local)
        .await
        .expect("pool cleaner task should be cancelled when pool is dropped");

    server.await.unwrap();
    assert_eq!(accepted.load(Ordering::SeqCst), 1);
}

#[tokio::test(flavor = "current_thread")]
async fn cancel_token_sends_cancel_request_from_another_thread_without_local_set() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = tokio::sync::oneshot::channel();

    let server = tokio::spawn(async move {
        let (s1, _) = listener.accept().await.unwrap();
        let conn_task = tokio::spawn(async move { serve_pg_conn(s1, 1234, 5678).await });

        let (s2, _) = listener.accept().await.unwrap();
        let cancel = serve_pg_conn(s2, 0, 0).await;
        let _ = tx.send(cancel);
        let _ = conn_task.await;
    });

    let local = LocalSet::new();
    local
        .run_until(async move {
            let conn_str = format!("host=127.0.0.1 port={port} user=postgres sslmode=disable");
            let client = connect(&conn_str, NoTls).await.unwrap();
            let token = client.cancel_token();

            // Cancel from a completely separate OS thread and multi-threaded runtime
            // with NO `LocalSet`.
            let handle = std::thread::spawn(move || {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(1)
                    .enable_all()
                    .build()
                    .unwrap();
                rt.block_on(async move { token.cancel_query().await })
            });

            handle.join().unwrap().unwrap();
            let received = rx.await.unwrap();
            assert_eq!(received, Some((1234, 5678)));
            drop(client);
        })
        .await;

    server.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn connect_timeout_uses_tokio_timer() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    // Accept the socket and never reply so startup times out.
    let _server = tokio::spawn(async move {
        let (_stream, _) = listener.accept().await.unwrap();
        tokio::time::sleep(Duration::from_secs(10)).await;
    });

    let local = LocalSet::new();
    local
        .run_until(async move {
            let mut cfg = Config::new();
            cfg.host("127.0.0.1")
                .port(port)
                .user("postgres")
                .ssl_mode(pg_client_tokio::SslMode::Disable)
                .connect_timeout(Duration::from_millis(80));

            let started = Instant::now();
            let err = cfg.connect(NoTls).await.unwrap_err();
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "connect timeout took too long: {:?} ({err})",
                started.elapsed()
            );
        })
        .await;
}

#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn unix_domain_socket_connect_and_query() {
    let dir = std::env::temp_dir().join(format!("pg-client-tokio-test-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let sock_path = dir.join(".s.PGSQL.5432");
    let listener = tokio::net::UnixListener::bind(&sock_path).unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        serve_pg_conn(stream, 55, 66).await;
    });

    let dir_for_client = dir.clone();
    let local = LocalSet::new();
    local
        .run_until(async move {
            let mut cfg = Config::new();
            cfg.host_path(&dir_for_client)
                .port(5432)
                .user("postgres")
                .ssl_mode(pg_client_tokio::SslMode::Disable);
            let client = cfg.connect(NoTls).await.unwrap();
            let msgs = client.simple_query("SELECT 'unix'").await.unwrap();
            let row = msgs
                .iter()
                .find_map(|m| match m {
                    SimpleQueryMessage::Row(r) => Some(r.get(0).unwrap().to_owned()),
                    _ => None,
                })
                .unwrap();
            assert_eq!(row, "SELECT 'unix'");
            drop(client);
        })
        .await;

    server.await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "current_thread")]
async fn require_auth_and_oauthbearer_work_over_tcp_in_local_set() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        // Conn 1: offers trust auth (AuthenticationOk) — client with require_auth=oauth rejects it.
        let (s1, _) = listener.accept().await.unwrap();
        let _ = serve_pg_conn(s1, 1, 2).await;

        // Conn 2: offers SASL OAUTHBEARER, verifies RFC 7628 bearer token, then serves query.
        let (mut s2, _) = listener.accept().await.unwrap();
        let mut len_buf = [0u8; 4];
        s2.read_exact(&mut len_buf).await.unwrap();
        let len = i32::from_be_bytes(len_buf) as usize;
        let mut startup = vec![0u8; len.saturating_sub(4)];
        s2.read_exact(&mut startup).await.unwrap();

        let mut sasl_body = 10i32.to_be_bytes().to_vec();
        sasl_body.extend_from_slice(b"OAUTHBEARER\0\0");
        s2.write_all(&framed(b'R', &sasl_body)).await.unwrap();
        s2.flush().await.unwrap();

        let mut tag = [0u8; 1];
        s2.read_exact(&mut tag).await.unwrap();
        assert_eq!(tag[0], b'p');
        s2.read_exact(&mut len_buf).await.unwrap();
        let msg_len = i32::from_be_bytes(len_buf) as usize;
        let mut resp = vec![0u8; msg_len.saturating_sub(4)];
        s2.read_exact(&mut resp).await.unwrap();
        assert!(
            resp.windows(b"auth=Bearer tok-local-42".len())
                .any(|w| w == b"auth=Bearer tok-local-42")
        );

        let mut hello = Vec::new();
        hello.extend_from_slice(&auth_ok());
        hello.extend_from_slice(&backend_key_data(10, 20));
        hello.extend_from_slice(&ready_for_query(b'I'));
        s2.write_all(&hello).await.unwrap();
        s2.flush().await.unwrap();

        // Wait for clean close.
        let mut drain = [0u8; 16];
        let _ = s2.read(&mut drain).await;
    });

    let local = LocalSet::new();
    local
        .run_until(async move {
            let mut cfg: Config = format!(
                "host=127.0.0.1 port={port} user=oidc_user sslmode=disable require_auth=oauth"
            )
            .parse()
            .unwrap();
            cfg.oauth_token_provider(|_| Ok(String::from("tok-local-42")));

            // Conn 1 rejected because trust auth violates `require_auth=oauth`.
            assert!(cfg.connect(NoTls).await.is_err());

            // Conn 2 succeeds with PG 18 OAUTHBEARER.
            let client = cfg.connect(NoTls).await.unwrap();
            drop(client);
        })
        .await;

    server.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn pool_on_connect_warm_up_and_close_wakes_waiters() {
    use std::sync::Mutex;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let seen_queries = Arc::new(Mutex::new(Vec::<String>::new()));
    let seen_srv = seen_queries.clone();

    let server = tokio::spawn(async move {
        let mut tasks = Vec::new();
        for idx in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let seen = seen_srv.clone();
            tasks.push(tokio::spawn(async move {
                let mut len_buf = [0u8; 4];
                stream.read_exact(&mut len_buf).await.unwrap();
                let len = i32::from_be_bytes(len_buf) as usize;
                let mut startup = vec![0u8; len.saturating_sub(4)];
                stream.read_exact(&mut startup).await.unwrap();

                let mut hello = Vec::new();
                hello.extend_from_slice(&auth_ok());
                hello.extend_from_slice(&backend_key_data(200 + idx, 300 + idx));
                hello.extend_from_slice(&ready_for_query(b'I'));
                stream.write_all(&hello).await.unwrap();
                stream.flush().await.unwrap();

                let mut tag = [0u8; 1];
                loop {
                    if stream.read_exact(&mut tag).await.is_err() {
                        break;
                    }
                    if stream.read_exact(&mut len_buf).await.is_err() {
                        break;
                    }
                    let msg_len = i32::from_be_bytes(len_buf) as usize;
                    let mut payload = vec![0u8; msg_len.saturating_sub(4)];
                    if stream.read_exact(&mut payload).await.is_err() {
                        break;
                    }
                    match tag[0] {
                        b'Q' => {
                            let sql =
                                std::str::from_utf8(payload.strip_suffix(&[0]).unwrap_or(&payload))
                                    .unwrap_or("")
                                    .to_owned();
                            seen.lock().unwrap().push(sql);
                            let mut reply = Vec::new();
                            reply.extend_from_slice(&command_complete("SET"));
                            reply.extend_from_slice(&ready_for_query(b'I'));
                            if stream.write_all(&reply).await.is_err()
                                || stream.flush().await.is_err()
                            {
                                break;
                            }
                        }
                        b'X' => break,
                        _ => break,
                    }
                }
            }));
        }
        for t in tasks {
            let _ = t.await;
        }
    });

    let mut cfg = Config::new();
    cfg.host("127.0.0.1")
        .port(port)
        .user("postgres")
        .ssl_mode(pg_client_tokio::SslMode::Disable);

    let hook_runs = Arc::new(AtomicUsize::new(0));
    let hook_runs_cb = hook_runs.clone();
    let pool_cfg = PoolConfig::new(cfg)
        .max_size(2)
        .on_connect_sql("SET search_path = app")
        .on_connect(move |client| {
            let runs = hook_runs_cb.clone();
            Box::pin(async move {
                runs.fetch_add(1, Ordering::SeqCst);
                client.batch_execute("SET statement_timeout = '5s'").await
            })
        });

    let local = LocalSet::new();
    let pool = Pool::new_in_local_set(pool_cfg, NoTls, &local).unwrap();

    local
        .run_until(async move {
            assert!(!pool.is_closed());
            let warmed = pool.warm_up(2).await.unwrap();
            assert_eq!(warmed, 2);
            assert_eq!(pool.status().size, 2);
            assert_eq!(pool.status().idle, 2);
            assert_eq!(hook_runs.load(Ordering::SeqCst), 2);

            // Check out both connections so a third `get()` parks in the waiter queue.
            let c1 = pool.get().await.unwrap();
            let c2 = pool.get().await.unwrap();
            let pool_waiter = pool.clone();
            let waiter = tokio::task::spawn_local(async move { pool_waiter.get().await });
            tokio::task::yield_now().await;
            assert_eq!(pool.status().waiting, 1);

            // Closing the pool immediately wakes queued waiters with `Error::closed()`.
            pool.close();
            assert!(pool.is_closed());
            let waiter_err = waiter.await.unwrap().unwrap_err();
            assert!(
                waiter_err.is_closed(),
                "expected closed error, got {waiter_err}"
            );
            assert!(pool.get().await.unwrap_err().is_closed());
            assert!(pool.warm_up(1).await.unwrap_err().is_closed());

            // Dropping checked-out clients closes them cleanly instead of returning to idle.
            drop(c1);
            drop(c2);
            assert_eq!(pool.status().size, 0);
            assert_eq!(pool.status().idle, 0);
        })
        .await;

    tokio::time::timeout(Duration::from_secs(2), local)
        .await
        .expect("LocalSet should exit cleanly after pool.close()");
    server.await.unwrap();

    let queries = seen_queries.lock().unwrap();
    assert_eq!(
        queries
            .iter()
            .filter(|q| q.as_str() == "SET search_path = app")
            .count(),
        2
    );
    assert_eq!(
        queries
            .iter()
            .filter(|q| q.as_str() == "SET statement_timeout = '5s'")
            .count(),
        2
    );
}

#[tokio::test(flavor = "current_thread")]
async fn unnamed_statements_mode_uses_empty_statement_name_in_single_round_trip() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = tokio::sync::oneshot::channel();

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await.unwrap();
        let len = i32::from_be_bytes(len_buf) as usize;
        let mut startup = vec![0u8; len.saturating_sub(4)];
        stream.read_exact(&mut startup).await.unwrap();

        let mut hello = Vec::new();
        hello.extend_from_slice(&auth_ok());
        hello.extend_from_slice(&backend_key_data(1, 2));
        hello.extend_from_slice(&ready_for_query(b'I'));
        stream.write_all(&hello).await.unwrap();
        stream.flush().await.unwrap();

        // Read Parse, Bind, Describe, Execute, Sync from single extended batch.
        let mut parsed_stmt_name = None;
        let mut tag = [0u8; 1];
        loop {
            stream.read_exact(&mut tag).await.unwrap();
            stream.read_exact(&mut len_buf).await.unwrap();
            let msg_len = i32::from_be_bytes(len_buf) as usize;
            let mut payload = vec![0u8; msg_len.saturating_sub(4)];
            stream.read_exact(&mut payload).await.unwrap();
            if tag[0] == b'P' {
                let nul = payload.iter().position(|&b| b == 0).unwrap();
                parsed_stmt_name = Some(String::from_utf8_lossy(&payload[..nul]).into_owned());
            }
            if tag[0] == b'S' {
                break;
            }
        }
        let _ = tx.send(parsed_stmt_name);

        let mut reply = Vec::new();
        reply.extend_from_slice(&framed(b'1', &[])); // ParseComplete
        reply.extend_from_slice(&framed(b'2', &[])); // BindComplete
        reply.extend_from_slice(&row_description_single_text("v"));
        reply.extend_from_slice(&data_row_single_text("pgbouncer-ok"));
        reply.extend_from_slice(&command_complete("SELECT 1"));
        reply.extend_from_slice(&ready_for_query(b'I'));
        stream.write_all(&reply).await.unwrap();
        stream.flush().await.unwrap();

        let mut drain = [0u8; 16];
        let _ = stream.read(&mut drain).await;
    });

    let local = LocalSet::new();
    local
        .run_until(async move {
            let mut cfg = Config::new();
            cfg.host("127.0.0.1")
                .port(port)
                .user("postgres")
                .ssl_mode(pg_client_tokio::SslMode::Disable)
                .unnamed_statements(true);
            let client = cfg.connect(NoTls).await.unwrap();
            let row = client
                .query_one("SELECT 'pgbouncer-ok'", &[])
                .await
                .unwrap();
            let val: &str = row.get(0);
            assert_eq!(val, "pgbouncer-ok");
            drop(client);
        })
        .await;

    server.await.unwrap();
    // Statement name in the Parse message MUST be empty ("") — never a named `s0`.
    assert_eq!(rx.await.unwrap().as_deref(), Some(""));
}

#[tokio::test(flavor = "current_thread")]
async fn prefer_standby_picks_standby_on_pass1_and_falls_back_to_primary_on_pass2() {
    async fn spawn_node(
        listener: TcpListener,
        in_hot_standby: &'static str,
        role: &'static str,
        max_accepts: usize,
    ) {
        for _ in 0..max_accepts {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let mut len_buf = [0u8; 4];
            if stream.read_exact(&mut len_buf).await.is_err() {
                continue;
            }
            let len = i32::from_be_bytes(len_buf) as usize;
            let mut startup = vec![0u8; len.saturating_sub(4)];
            if stream.read_exact(&mut startup).await.is_err() {
                continue;
            }
            let mut hello = Vec::new();
            hello.extend_from_slice(&auth_ok());
            hello.extend_from_slice(&parameter_status("in_hot_standby", in_hot_standby));
            hello.extend_from_slice(&parameter_status("server_role", role));
            hello.extend_from_slice(&backend_key_data(1, 2));
            hello.extend_from_slice(&ready_for_query(b'I'));
            let _ = stream.write_all(&hello).await;
            let _ = stream.flush().await;
            let mut drain = [0u8; 16];
            let _ = stream.read(&mut drain).await;
        }
    }

    // Scenario 1: host1 is primary, host2 is standby -> prefer-standby picks host2 on pass 1.
    let l_primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p_primary = l_primary.local_addr().unwrap().port();
    let l_standby = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p_standby = l_standby.local_addr().unwrap().port();

    let s1 = tokio::spawn(spawn_node(l_primary, "off", "primary-node", 1));
    let s2 = tokio::spawn(spawn_node(l_standby, "on", "standby-node", 1));

    let local = LocalSet::new();
    local
        .run_until(async move {
            let url = format!(
                "postgresql://postgres@127.0.0.1:{p_primary},127.0.0.1:{p_standby}/app?sslmode=disable&target_session_attrs=prefer-standby"
            );
            let client = connect(&url, NoTls).await.unwrap();
            assert_eq!(client.parameter("server_role").as_deref(), Some("standby-node"));
            drop(client);
        })
        .await;
    s1.await.unwrap();
    s2.await.unwrap();

    // Scenario 2: only primary available -> pass 1 rejects primary, pass 2 falls back and connects.
    let l_only_primary = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let p_only_primary = l_only_primary.local_addr().unwrap().port();
    let s3 = tokio::spawn(spawn_node(l_only_primary, "off", "only-primary", 2));

    let local2 = LocalSet::new();
    local2
        .run_until(async move {
            let kv = format!(
                "host=127.0.0.1 port={p_only_primary} user=postgres sslmode=disable target_session_attrs=prefer-standby"
            );
            let client = connect(&kv, NoTls).await.unwrap();
            assert_eq!(client.parameter("server_role").as_deref(), Some("only-primary"));
            drop(client);
        })
        .await;
    s3.await.unwrap();
}

#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn servicefile_and_pgpass_connect_end_to_end_in_local_set() {
    use std::os::unix::fs::PermissionsExt;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = tokio::sync::oneshot::channel();

    let dir = std::env::temp_dir().join(format!(
        "pg_client_tokio_service_pgpass_{}",
        std::process::id()
    ));
    let _ = std::fs::create_dir_all(&dir);
    let passfile = dir.join(".pgpass");
    std::fs::write(
        &passfile,
        format!("127.0.0.1:{port}:svc_db:svc_user:pgpass-pw\n"),
    )
    .unwrap();
    std::fs::set_permissions(&passfile, std::fs::Permissions::from_mode(0o600)).unwrap();

    let servicefile = dir.join("pg_service.conf");
    std::fs::write(
        &servicefile,
        format!(
            "[prod]\nhost=127.0.0.1\nport={port}\ndbname=svc_db\nuser=svc_user\npassfile={}\nfallback_application_name=svc-app\nsslmode=disable\n",
            passfile.display()
        ),
    )
    .unwrap();

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await.unwrap();
        let len = i32::from_be_bytes(len_buf) as usize;
        let mut startup = vec![0u8; len.saturating_sub(4)];
        stream.read_exact(&mut startup).await.unwrap();
        let startup_str = String::from_utf8_lossy(&startup).into_owned();

        // Request cleartext password so client must load it from .pgpass.
        stream
            .write_all(&framed(b'R', &3i32.to_be_bytes()))
            .await
            .unwrap();
        stream.flush().await.unwrap();

        let mut tag = [0u8; 1];
        stream.read_exact(&mut tag).await.unwrap();
        assert_eq!(tag[0], b'p');
        stream.read_exact(&mut len_buf).await.unwrap();
        let pw_len = i32::from_be_bytes(len_buf) as usize;
        let mut pw_payload = vec![0u8; pw_len.saturating_sub(4)];
        stream.read_exact(&mut pw_payload).await.unwrap();
        let pw = String::from_utf8_lossy(&pw_payload)
            .trim_end_matches('\0')
            .to_owned();
        let _ = tx.send((startup_str, pw));

        let mut hello = Vec::new();
        hello.extend_from_slice(&auth_ok());
        hello.extend_from_slice(&backend_key_data(1, 2));
        hello.extend_from_slice(&ready_for_query(b'I'));
        stream.write_all(&hello).await.unwrap();
        stream.flush().await.unwrap();
        let mut drain = [0u8; 16];
        let _ = stream.read(&mut drain).await;
    });

    let local = LocalSet::new();
    let conn_str = format!(
        "postgresql://?service=prod&servicefile={}",
        servicefile.display()
    );
    local
        .run_until(async move {
            let client = connect(&conn_str, NoTls).await.unwrap();
            drop(client);
        })
        .await;

    server.await.unwrap();
    let (startup_str, pw) = rx.await.unwrap();
    assert!(startup_str.contains("application_name\0svc-app\0"));
    assert_eq!(pw, "pgpass-pw");

    let _ = std::fs::remove_file(&passfile);
    let _ = std::fs::remove_file(&servicefile);
    let _ = std::fs::remove_dir(&dir);
}

#[tokio::test(flavor = "current_thread")]
async fn pool_test_before_acquire_discards_dead_idle_and_records_metrics() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    let server = tokio::spawn(async move {
        // Connection 1: completes startup, then drops the socket as soon as `Sync` arrives
        // (simulating a half-open dead connection caught by `test_before_acquire`).
        let (mut s1, _) = listener.accept().await.unwrap();
        let mut len_buf = [0u8; 4];
        s1.read_exact(&mut len_buf).await.unwrap();
        let len = i32::from_be_bytes(len_buf) as usize;
        let mut startup = vec![0u8; len.saturating_sub(4)];
        s1.read_exact(&mut startup).await.unwrap();
        let mut hello = Vec::new();
        hello.extend_from_slice(&auth_ok());
        hello.extend_from_slice(&backend_key_data(1, 1));
        hello.extend_from_slice(&ready_for_query(b'I'));
        s1.write_all(&hello).await.unwrap();
        s1.flush().await.unwrap();

        let mut tag = [0u8; 1];
        s1.read_exact(&mut tag).await.unwrap();
        assert_eq!(tag[0], b'S'); // Sync from check_connection()
        s1.read_exact(&mut len_buf).await.unwrap();
        drop(s1); // Abruptly close socket so check_connection() fails!

        // Connection 2: healthy replacement connection; answers Sync with ReadyForQuery('I').
        let (mut s2, _) = listener.accept().await.unwrap();
        s2.read_exact(&mut len_buf).await.unwrap();
        let len = i32::from_be_bytes(len_buf) as usize;
        let mut startup = vec![0u8; len.saturating_sub(4)];
        s2.read_exact(&mut startup).await.unwrap();
        let mut hello = Vec::new();
        hello.extend_from_slice(&auth_ok());
        hello.extend_from_slice(&backend_key_data(2, 2));
        hello.extend_from_slice(&ready_for_query(b'I'));
        s2.write_all(&hello).await.unwrap();
        s2.flush().await.unwrap();

        // Next checkout runs `check_connection()` (Sync) -> reply ReadyForQuery('I').
        s2.read_exact(&mut tag).await.unwrap();
        assert_eq!(tag[0], b'S');
        s2.read_exact(&mut len_buf).await.unwrap();
        s2.write_all(&ready_for_query(b'I')).await.unwrap();
        s2.flush().await.unwrap();

        let mut drain = [0u8; 16];
        let _ = s2.read(&mut drain).await;
    });

    let local = LocalSet::new();
    local
        .run_until(async move {
            let cfg: Config = format!("host=127.0.0.1 port={port} user=postgres sslmode=disable")
                .parse()
                .unwrap();
            let pool = Pool::new(
                PoolConfig::new(cfg).max_size(2).test_before_acquire(true),
                NoTls,
            )
            .unwrap();

            // Warm up Connection 1 into idle list.
            assert_eq!(pool.warm_up(1).await.unwrap(), 1);
            assert_eq!(pool.metrics().connections_opened, 1);

            // First checkout tests Connection 1 -> fails -> transparently opens Connection 2.
            let c = pool.get().await.unwrap();
            let m = pool.metrics();
            assert_eq!(m.health_check_failures, 1);
            assert_eq!(m.connections_opened, 2);
            assert_eq!(m.checkouts, 1);
            assert_eq!(m.idle_hits, 0);
            drop(c);

            // Second checkout tests Connection 2 -> succeeds as idle hit!
            let c2 = pool.get().await.unwrap();
            let m2 = pool.metrics();
            assert_eq!(m2.health_check_failures, 1);
            assert_eq!(m2.connections_opened, 2);
            assert_eq!(m2.checkouts, 2);
            assert_eq!(m2.idle_hits, 1);
            drop(c2);
            pool.close();
            // Yield once so detached close() sends Terminate before LocalSet drops.
            tokio::task::yield_now().await;
        })
        .await;
    drop(local);

    server.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn pool_reset_on_return_runs_discard_all_and_discards_failing_resets() {
    // Part 1: healthy `reset_on_return(true)` sends `DISCARD ALL` and recovers connection to idle.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (tx, rx) = tokio::sync::oneshot::channel();

    let server = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut len_buf = [0u8; 4];
        stream.read_exact(&mut len_buf).await.unwrap();
        let len = i32::from_be_bytes(len_buf) as usize;
        let mut startup = vec![0u8; len.saturating_sub(4)];
        stream.read_exact(&mut startup).await.unwrap();
        let mut hello = Vec::new();
        hello.extend_from_slice(&auth_ok());
        hello.extend_from_slice(&backend_key_data(1, 1));
        hello.extend_from_slice(&ready_for_query(b'I'));
        stream.write_all(&hello).await.unwrap();
        stream.flush().await.unwrap();

        // Expect SimpleQuery("DISCARD ALL") from background cleaner on return.
        let mut tag = [0u8; 1];
        stream.read_exact(&mut tag).await.unwrap();
        assert_eq!(tag[0], b'Q');
        stream.read_exact(&mut len_buf).await.unwrap();
        let qlen = i32::from_be_bytes(len_buf) as usize;
        let mut qpayload = vec![0u8; qlen.saturating_sub(4)];
        stream.read_exact(&mut qpayload).await.unwrap();
        let sql = String::from_utf8_lossy(&qpayload)
            .trim_end_matches('\0')
            .to_owned();
        let _ = tx.send(sql);

        let mut resp = Vec::new();
        resp.extend_from_slice(&command_complete("DISCARD ALL"));
        resp.extend_from_slice(&ready_for_query(b'I'));
        stream.write_all(&resp).await.unwrap();
        stream.flush().await.unwrap();

        // Second return will send another DISCARD ALL or Terminate on close; drain cleanly.
        let mut drain = [0u8; 64];
        let _ = stream.read(&mut drain).await;
    });

    let local = LocalSet::new();
    local
        .run_until(async move {
            let cfg: Config = format!("host=127.0.0.1 port={port} user=postgres sslmode=disable")
                .parse()
                .unwrap();
            let pool = Pool::new(
                PoolConfig::new(cfg).max_size(1).reset_on_return(true),
                NoTls,
            )
            .unwrap();

            let c1 = pool.get().await.unwrap();
            drop(c1);

            // Second checkout waits for cleaner to finish DISCARD ALL, then reuses the same connection.
            let c2 = pool.get().await.unwrap();
            let m = pool.metrics();
            assert_eq!(m.connections_opened, 1);
            assert_eq!(m.dirty_returns, 1);
            assert_eq!(m.dirty_recovered, 1);
            assert_eq!(m.dirty_discarded, 0);
            assert_eq!(m.idle_hits, 1);
            drop(c2);
            pool.close();
            // Yield once so detached close() sends Terminate before LocalSet drops.
            tokio::task::yield_now().await;
        })
        .await;
    drop(local);

    server.await.unwrap();
    assert_eq!(rx.await.unwrap(), "DISCARD ALL");

    // Part 2: `reset_on_return_sql` returning a Postgres ErrorResponse discards the connection.
    let listener2 = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port2 = listener2.local_addr().unwrap().port();
    let server2 = tokio::spawn(async move {
        // Conn 1: answers reset query with ErrorResponse + ReadyForQuery('I') -> must be discarded!
        let (mut s1, _) = listener2.accept().await.unwrap();
        let mut len_buf = [0u8; 4];
        s1.read_exact(&mut len_buf).await.unwrap();
        let len = i32::from_be_bytes(len_buf) as usize;
        let mut startup = vec![0u8; len.saturating_sub(4)];
        s1.read_exact(&mut startup).await.unwrap();
        let mut hello = Vec::new();
        hello.extend_from_slice(&auth_ok());
        hello.extend_from_slice(&backend_key_data(1, 1));
        hello.extend_from_slice(&ready_for_query(b'I'));
        s1.write_all(&hello).await.unwrap();
        s1.flush().await.unwrap();

        let mut tag = [0u8; 1];
        s1.read_exact(&mut tag).await.unwrap();
        assert_eq!(tag[0], b'Q');
        s1.read_exact(&mut len_buf).await.unwrap();
        let qlen = i32::from_be_bytes(len_buf) as usize;
        let mut qpayload = vec![0u8; qlen.saturating_sub(4)];
        s1.read_exact(&mut qpayload).await.unwrap();

        let mut err_body = Vec::new();
        for (field, val) in [
            (b'S', "ERROR"),
            (b'V', "ERROR"),
            (b'C', "42601"),
            (b'M', "reset failed"),
        ] {
            err_body.push(field);
            err_body.extend_from_slice(val.as_bytes());
            err_body.push(0);
        }
        err_body.push(0);
        let mut resp = Vec::new();
        resp.extend_from_slice(&framed(b'E', &err_body));
        resp.extend_from_slice(&ready_for_query(b'I'));
        s1.write_all(&resp).await.unwrap();
        s1.flush().await.unwrap();

        // Conn 2: fresh connection opened because Conn 1 was discarded after reset error.
        let (mut s2, _) = listener2.accept().await.unwrap();
        s2.read_exact(&mut len_buf).await.unwrap();
        let len = i32::from_be_bytes(len_buf) as usize;
        let mut startup = vec![0u8; len.saturating_sub(4)];
        s2.read_exact(&mut startup).await.unwrap();
        let mut hello2 = Vec::new();
        hello2.extend_from_slice(&auth_ok());
        hello2.extend_from_slice(&backend_key_data(2, 2));
        hello2.extend_from_slice(&ready_for_query(b'I'));
        s2.write_all(&hello2).await.unwrap();
        s2.flush().await.unwrap();

        let mut drain = [0u8; 64];
        let _ = s2.read(&mut drain).await;
    });

    let local2 = LocalSet::new();
    local2
        .run_until(async move {
            let cfg: Config = format!("host=127.0.0.1 port={port2} user=postgres sslmode=disable")
                .parse()
                .unwrap();
            let pool = Pool::new(
                PoolConfig::new(cfg)
                    .max_size(1)
                    .reset_on_return_sql("RESET BROKEN"),
                NoTls,
            )
            .unwrap();

            let c1 = pool.get().await.unwrap();
            drop(c1);

            let c2 = pool.get().await.unwrap();
            let m = pool.metrics();
            assert_eq!(m.dirty_returns, 1);
            assert_eq!(m.dirty_recovered, 0);
            assert_eq!(m.dirty_discarded, 1);
            assert_eq!(m.connections_opened, 2);
            drop(c2);
            pool.close();
        })
        .await;

    server2.await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn client_with_timeout_sends_best_effort_cancel_request() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();

    let server = tokio::spawn(async move {
        // Conn 1: complete startup, read the SimpleQuery, then stall until cancel arrives.
        let (mut s1, _) = listener.accept().await.unwrap();
        let mut len_buf = [0u8; 4];
        s1.read_exact(&mut len_buf).await.unwrap();
        let len = i32::from_be_bytes(len_buf) as usize;
        let mut startup = vec![0u8; len.saturating_sub(4)];
        s1.read_exact(&mut startup).await.unwrap();

        let mut hello = Vec::new();
        hello.extend_from_slice(&auth_ok());
        hello.extend_from_slice(&backend_key_data(777, 999));
        hello.extend_from_slice(&ready_for_query(b'I'));
        s1.write_all(&hello).await.unwrap();
        s1.flush().await.unwrap();

        // Read the stalling SimpleQuery (`Q`).
        let mut tag = [0u8; 1];
        s1.read_exact(&mut tag).await.unwrap();
        assert_eq!(tag[0], b'Q');
        s1.read_exact(&mut len_buf).await.unwrap();
        let qlen = i32::from_be_bytes(len_buf) as usize;
        let mut qbody = vec![0u8; qlen.saturating_sub(4)];
        s1.read_exact(&mut qbody).await.unwrap();

        // Conn 2: expect the automatic CancelRequest(777, 999) fired by `with_timeout`.
        let (s2, _) = listener.accept().await.unwrap();
        let canceled = serve_pg_conn(s2, 0, 0).await;
        let _ = cancel_tx.send(canceled);
    });

    let local = LocalSet::new();
    local
        .run_until(async move {
            let client = connect(
                &format!("host=127.0.0.1 port={port} user=postgres sslmode=disable"),
                NoTls,
            )
            .await
            .unwrap();

            let err = client
                .with_timeout(
                    Duration::from_millis(60),
                    client.simple_query("SELECT pg_sleep(60)"),
                )
                .await
                .unwrap_err();
            assert!(err.is_timeout(), "expected timeout error, got {err}");

            // Drive the detached cancel task inside LocalSet until the server receives it.
            let canceled = tokio::time::timeout(Duration::from_secs(2), cancel_rx)
                .await
                .expect("cancel request timed out")
                .unwrap();
            assert_eq!(canceled, Some((777, 999)));
            drop(client);
        })
        .await;
    drop(local);

    server.await.unwrap();
}
