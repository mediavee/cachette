use std::convert::Infallible;
use std::io::{self, IoSlice};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::Router;
use cachette_store::{CacheStore, StoreError};
use hyper::server::conn::http1;
use hyper::service::{Service, service_fn};
use hyper_util::rt::{TokioIo, TokioTimer};
use hyper_util::server::graceful::{GracefulShutdown, Watcher};
use hyper_util::service::TowerToHyperService;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::select;
use tokio::sync::{Semaphore, oneshot, watch};
use tokio::task::{self, JoinHandle, JoinSet};
use tokio::time::{self, Instant, Sleep};
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::{self, crypto::ring as tls_ring};
use tracing::{debug, warn};

use crate::auth::Auth;
use crate::config::{ServerConfig, TlsConfig};
use crate::coord::Coordinator;
use crate::metrics::Metrics;
use crate::oidc::Oidc;
use crate::routes::{App, Deadline, router};

const MIN_HTTP1_BUFFER: usize = 8 * 1024;
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(30);

/// Startup or listener failure.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ServerError {
    #[error("invalid server configuration: {0}")]
    Config(&'static str),
    #[error("network I/O failed: {0}")]
    Io(#[from] io::Error),
    #[error("cache store: {0}")]
    Store(#[from] StoreError),
    #[error("cannot read TLS material: {0}")]
    Pem(#[from] rustls_pki_types::pem::Error),
    #[error("invalid TLS credentials: {0}")]
    Tls(#[from] rustls::Error),
    #[error("server task failed: {0}")]
    Task(#[from] task::JoinError),
    #[error("could not initialize secure randomness")]
    Random,
}

/// Entry point used by the CLI to start the HTTP cache.
#[derive(Debug)]
pub struct ServerHandle;

/// Bound listener and its shutdown signal.
#[derive(Debug)]
pub struct RunningServer {
    addr: SocketAddr,
    shutdown: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<(), ServerError>>,
}

impl ServerHandle {
    /// Binds the listener, reconciles the cache and starts accepting connections.
    pub async fn start(config: ServerConfig) -> Result<RunningServer, ServerError> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&config.max_connections)
            || !(1..=Semaphore::MAX_PERMITS).contains(&config.max_concurrent_transfers)
            || config.http1_max_buf_size < MIN_HTTP1_BUFFER
            || config.request_timeout.is_zero()
            || Instant::now().checked_add(config.request_timeout).is_none()
        {
            return Err(ServerError::Config(
                "invalid HTTP connection, transfer or timeout limit",
            ));
        }
        let auth = Auth::new(config.tokens)?;
        let oidc = config.oidc.map(Oidc::new).transpose()?;
        let tls = match config.tls {
            Some(tls) => Some(task::spawn_blocking(move || load_tls(&tls)).await??),
            None => None,
        };
        let listener = TcpListener::bind(config.listen_addr).await?;
        let addr = listener.local_addr()?;
        let store = CacheStore::open(config.store).await?;
        let app = Arc::new(App {
            auth,
            oidc,
            store,
            coord: Coordinator::new(),
            metrics: Metrics::new(),
            transfers: Arc::new(Semaphore::new(config.max_concurrent_transfers)),
            request_timeout: config.request_timeout,
        });
        let (shutdown, signal) = oneshot::channel();
        let task = task::spawn(serve(
            listener,
            app,
            tls,
            config.max_connections,
            config.http1_max_buf_size,
            signal,
        ));
        Ok(RunningServer {
            addr,
            shutdown: Some(shutdown),
            task,
        })
    }
}

impl RunningServer {
    /// Actual bound address, including the assigned port when configured with port zero.
    pub const fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stops accepting, drains active HTTP requests and joins the listener.
    pub async fn shutdown(mut self) -> Result<(), ServerError> {
        if let Some(signal) = self.shutdown.take() {
            let _ = signal.send(());
        }
        self.task.await?
    }

    /// Waits until the listener exits, for example after an unrecoverable accept failure.
    pub async fn wait(mut self) -> Result<(), ServerError> {
        let keep_open = self.shutdown.take();
        let result = self.task.await?;
        drop(keep_open);
        result
    }
}

#[expect(
    deprecated,
    reason = "use the workspace TLS provider explicitly even if dependencies enable another provider"
)]
fn load_tls(config: &TlsConfig) -> Result<TlsAcceptor, ServerError> {
    let certificates =
        CertificateDer::pem_file_iter(&config.cert_path)?.collect::<Result<_, _>>()?;
    let key = PrivateKeyDer::from_pem_file(&config.key_path)?;
    let mut tls =
        rustls::ServerConfig::builder_with_provider(Arc::new(tls_ring::default_provider()))
            .with_safe_default_protocol_versions()?
            .with_no_client_auth()
            .with_single_cert(certificates, key)?;
    tls.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(tls)))
}

async fn serve(
    listener: TcpListener,
    app: Arc<App>,
    tls: Option<TlsAcceptor>,
    max_connections: usize,
    max_buf_size: usize,
    mut shutdown: oneshot::Receiver<()>,
) -> Result<(), ServerError> {
    let routes = router(Arc::clone(&app));
    let graceful = GracefulShutdown::new();
    let connections = Arc::new(Semaphore::new(max_connections));
    let mut tasks = JoinSet::new();
    let result = loop {
        let permit = select! {
            _ = &mut shutdown => break Ok(()),
            Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                if let Err(error) = result { warn!(%error, "HTTP connection task failed"); }
                continue;
            }
            permit = Arc::clone(&connections).acquire_owned() => {
                permit.map_err(|_| ServerError::Config("connection limit closed"))?
            }
        };
        let stream = select! {
            _ = &mut shutdown => break Ok(()),
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => stream,
                Err(error) => break Err(error.into()),
            }
        };
        let routes = routes.clone();
        let tls = tls.clone();
        let app = Arc::clone(&app);
        let watcher = graceful.watcher();
        tasks.spawn(async move {
            let _permit = permit;
            app.metrics.connections.increment(1.0);
            serve_connection(
                stream,
                routes,
                tls,
                watcher,
                max_buf_size,
                app.request_timeout,
            )
            .await;
            app.metrics.connections.decrement(1.0);
        });
    };
    drop(listener);
    if time::timeout(SHUTDOWN_TIMEOUT, graceful.shutdown())
        .await
        .is_err()
    {
        tasks.abort_all();
    }
    while tasks.join_next().await.is_some() {}
    result
}

async fn serve_connection(
    stream: TcpStream,
    routes: Router,
    tls: Option<TlsAcceptor>,
    watcher: Watcher,
    max_buf_size: usize,
    timeout: Duration,
) {
    if let Err(error) = stream.set_nodelay(true) {
        debug!(%error, "TCP_NODELAY failed");
    }
    let result = if let Some(tls) = tls {
        match time::timeout(timeout, tls.accept(stream)).await {
            Ok(Ok(stream)) => serve_http(stream, routes, watcher, max_buf_size, timeout).await,
            Ok(Err(error)) => {
                debug!(%error, "TLS handshake failed");
                return;
            }
            Err(_) => return,
        }
    } else {
        serve_http(stream, routes, watcher, max_buf_size, timeout).await
    };
    if let Err(error) = result {
        debug!(%error, "HTTP connection closed");
    }
}

async fn serve_http<T: AsyncRead + AsyncWrite + Unpin + 'static>(
    stream: T,
    routes: Router,
    watcher: Watcher,
    max_buf_size: usize,
    timeout: Duration,
) -> Result<(), hyper::Error> {
    let (deadline, current_deadline) = watch::channel(None);
    let stream = WriteDeadline {
        stream,
        deadline: current_deadline,
        timer: Box::pin(time::sleep(Duration::ZERO)),
    };
    let routes = TowerToHyperService::new(routes);
    let service = service_fn(move |request| {
        let response = routes.call(request);
        let deadline = deadline.clone();
        async move {
            let response = response.await?;
            deadline.send_replace(response.extensions().get::<Deadline>().map(|value| value.0));
            Ok::<_, Infallible>(response)
        }
    });
    let connection = http1::Builder::new()
        .max_buf_size(max_buf_size)
        .timer(TokioTimer::new())
        .header_read_timeout(timeout)
        .serve_connection(TokioIo::new(stream), service);
    watcher.watch(connection).await
}

struct WriteDeadline<T> {
    stream: T,
    deadline: watch::Receiver<Option<Instant>>,
    timer: Pin<Box<Sleep>>,
}

impl<T> WriteDeadline<T> {
    fn check_write<U>(
        &mut self,
        cx: &mut Context<'_>,
        result: Poll<io::Result<U>>,
    ) -> Poll<io::Result<U>> {
        // Hyper may stop polling the body while its socket is full.
        if result.is_pending()
            && let Some(deadline) = *self.deadline.borrow()
        {
            if self.timer.deadline() != deadline {
                self.timer.as_mut().reset(deadline);
            }
            if self.timer.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "response write timed out",
                )));
            }
        }
        result
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for WriteDeadline<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for WriteDeadline<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.check_write(cx, result)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.check_write(cx, result)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_flush(cx);
        self.check_write(cx, result)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let result = Pin::new(&mut self.stream).poll_shutdown(cx);
        self.check_write(cx, result)
    }
}
