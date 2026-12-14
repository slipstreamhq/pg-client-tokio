//! Tokio [`LocalSet`](tokio::task::LocalSet) implementation of [`pg_client_core::PgRuntime`].

use futures_io::{AsyncRead, AsyncWrite};
use pg_client_core::{KeepaliveConfig, NoBufferedStream, PgRuntime};
use socket2::{SockRef, TcpKeepalive};
use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::Path;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead as TokioAsyncRead, AsyncWrite as TokioAsyncWrite, ReadBuf};
use tokio::net::TcpStream;

/// Zero-sized [`PgRuntime`] backed by Tokio's single-threaded
/// [`LocalSet`](tokio::task::LocalSet) scheduler (`tokio::task::spawn_local`),
/// Tokio sockets, and Tokio timers.
///
/// Because this type is `Send + Sync`, [`CancelToken`](crate::CancelToken) is
/// automatically `Send + Sync` and can run `cancel_query` on any Tokio runtime.
#[derive(Debug, Clone, Copy, Default)]
pub struct TokioLocalRuntime;

/// Adapter bridging a Tokio [`AsyncRead`](TokioAsyncRead) / [`AsyncWrite`](TokioAsyncWrite)
/// stream to [`futures_io::AsyncRead`] / [`futures_io::AsyncWrite`].
#[derive(Debug)]
pub struct TokioStream<S>(S);

impl<S> TokioStream<S> {
    /// Wraps a Tokio stream.
    pub fn new(inner: S) -> Self {
        Self(inner)
    }

    /// Returns a shared reference to the underlying Tokio stream.
    pub fn get_ref(&self) -> &S {
        &self.0
    }

    /// Returns a mutable reference to the underlying Tokio stream.
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.0
    }

    /// Unwraps the underlying Tokio stream.
    pub fn into_inner(self) -> S {
        self.0
    }
}

impl<S: TokioAsyncRead + Unpin> AsyncRead for TokioStream<S> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let mut read_buf = ReadBuf::new(buf);
        match Pin::new(&mut self.get_mut().0).poll_read(cx, &mut read_buf) {
            Poll::Ready(Ok(())) => Poll::Ready(Ok(read_buf.filled().len())),
            Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S: TokioAsyncWrite + Unpin> AsyncWrite for TokioStream<S> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
    }
}

/// Timer future wrapping [`tokio::time::Sleep`] so it is `Unpin + 'static`.
pub struct TokioSleep(Pin<Box<tokio::time::Sleep>>);

impl Future for TokioSleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.get_mut().0.as_mut().poll(cx)
    }
}

/// Drop-cancelling handle for a local Tokio background task.
///
/// Dropping this handle calls [`JoinHandle::abort`](tokio::task::JoinHandle::abort)
/// so dropping a [`Pool`](crate::Pool) never leaks its background cleaner task.
pub struct LocalTaskHandle(tokio::task::JoinHandle<()>);

impl LocalTaskHandle {
    pub(crate) fn new(handle: tokio::task::JoinHandle<()>) -> Self {
        Self(handle)
    }
}

impl Drop for LocalTaskHandle {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl PgRuntime for TokioLocalRuntime {
    type TcpStream = TokioStream<TcpStream>;
    #[cfg(unix)]
    type UnixStream = TokioStream<tokio::net::UnixStream>;
    #[cfg(not(unix))]
    type UnixStream = pg_client_core::UnsupportedUnix;
    type BufferedTcpStream = NoBufferedStream;
    type BufferedUnixStream = NoBufferedStream;
    type Sleep = TokioSleep;
    type TaskHandle = LocalTaskHandle;

    async fn connect_tcp(
        &self,
        addr: SocketAddr,
        tcp_user_timeout: Option<Duration>,
        keepalive: Option<&KeepaliveConfig>,
    ) -> io::Result<Self::TcpStream> {
        let stream = TcpStream::connect(addr).await?;
        configure_tcp(&stream, tcp_user_timeout, keepalive)?;
        Ok(TokioStream(stream))
    }

    #[cfg(unix)]
    async fn connect_unix(&self, path: &Path) -> io::Result<Self::UnixStream> {
        let stream = tokio::net::UnixStream::connect(path).await?;
        Ok(TokioStream(stream))
    }

    #[cfg(not(unix))]
    async fn connect_unix(&self, _path: &Path) -> io::Result<Self::UnixStream> {
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "Unix domain sockets are not supported on this platform",
        ))
    }

    async fn resolve(&self, host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }

        let addrs: Vec<SocketAddr> = tokio::net::lookup_host((host, port)).await?.collect();
        if addrs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "could not resolve any addresses",
            ));
        }
        Ok(addrs)
    }

    fn sleep(&self, duration: Duration) -> Self::Sleep {
        TokioSleep(Box::pin(tokio::time::sleep(duration)))
    }

    fn defer(&self, work: Box<dyn FnOnce()>) {
        // `tokio::task::spawn_local` schedules onto the active `LocalSet` queue
        // without running inline, so sibling queries polled in the same tick
        // coalesce into one write before this flusher executes.
        drop(tokio::task::spawn_local(async move { work() }));
    }

    fn spawn_local<F>(&self, future: F) -> Self::TaskHandle
    where
        F: Future<Output = ()> + 'static,
    {
        LocalTaskHandle::new(tokio::task::spawn_local(future))
    }

    fn spawn_local_detached<F>(&self, future: F)
    where
        F: Future<Output = ()> + 'static,
    {
        // Best-effort detached work (e.g. sending `Terminate` when a listened
        // `PooledClient` is dropped). Catching unwind avoids a double-panic abort
        // if a client is dropped after its `LocalSet` has exited or during unwind.
        let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            drop(tokio::task::spawn_local(future));
        }));
    }
}

fn configure_tcp(
    stream: &TcpStream,
    tcp_user_timeout: Option<Duration>,
    keepalive: Option<&KeepaliveConfig>,
) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let socket = SockRef::from(stream);

    #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
    if let Some(timeout) = tcp_user_timeout {
        socket.set_tcp_user_timeout(Some(timeout))?;
    }
    #[cfg(not(any(target_os = "android", target_os = "fuchsia", target_os = "linux")))]
    let _ = tcp_user_timeout;

    if let Some(keepalive) = keepalive {
        socket.set_tcp_keepalive(&to_tcp_keepalive(keepalive))?;
    }
    Ok(())
}

fn to_tcp_keepalive(keepalive_config: &KeepaliveConfig) -> TcpKeepalive {
    let mut tcp_keepalive = TcpKeepalive::new().with_time(keepalive_config.idle);

    #[cfg(not(any(
        target_os = "aix",
        target_os = "redox",
        target_os = "solaris",
        target_os = "openbsd"
    )))]
    if let Some(interval) = keepalive_config.interval {
        tcp_keepalive = tcp_keepalive.with_interval(interval);
    }

    #[cfg(not(any(
        target_os = "aix",
        target_os = "redox",
        target_os = "solaris",
        target_os = "windows",
        target_os = "openbsd"
    )))]
    if let Some(retries) = keepalive_config.retries {
        tcp_keepalive = tcp_keepalive.with_retries(retries);
    }

    tcp_keepalive
}
