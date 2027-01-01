mod auth;
mod notifications;
mod protocol;
mod repository;

use anyhow::{Result, ensure};
use auth::Registry;
use axum::{
    Router,
    extract::{
        Path, State, WebSocketUpgrade,
        ws::{Message, WebSocket},
    },
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use deadpool_postgres::{Manager, Pool, Runtime};
use notifications::Notifications;
use postgres_native_tls::MakeTlsConnector;
use protocol::{MAX_FRAME, Reject, Request};
use repository::Repository;
use std::{
    env,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Duration,
};
use tokio::{
    net::TcpListener,
    sync::Semaphore,
    time::{Instant, timeout},
};
use tokio_postgres::config::{Host, SslMode, TargetSessionAttrs};

const MAX_SESSIONS: usize = 128;
const IO_TIMEOUT: Duration = Duration::from_secs(10);

struct Service {
    repo: Repository,
    devices: Registry,
    sessions: Arc<Semaphore>,
    notifications: Arc<Notifications>,
    events: AtomicU64,
    denied: AtomicU64,
    elapsed_us: AtomicU64,
    exchanges: AtomicU64,
    failures: AtomicU64,
}

async fn send(socket: &mut WebSocket, body: String) -> Result<()> {
    timeout(IO_TIMEOUT, socket.send(Message::Text(body.into()))).await??;
    Ok(())
}

impl Service {
    async fn process(&self, device: &auth::Device, body: &str) -> Result<String> {
        let req: Request = serde_json::from_str(body).map_err(|_| Reject::Invalid)?;
        let cursor = req.validate()?;
        let scope = device
            .scope(req.collections.as_deref())
            .ok_or(Reject::Read)?;
        let identity = device.identity(&scope);
        ensure!(
            !req.scope.as_ref().is_some_and(|prior| prior != &identity),
            Reject::Scope
        );
        let denied: Vec<_> = req
            .writes
            .iter()
            .filter(|m| {
                !device.permits(&m.collection, m.id)
                    || !scope.iter().any(|s| s == "*" || s == &m.collection)
            })
            .map(|m| m.mutation)
            .collect();
        if !denied.is_empty() {
            self.denied.fetch_add(denied.len() as u64, Relaxed);
            return Ok(serde_json::json!({"error":"write_forbidden","denied":denied}).to_string());
        }
        let selection = if scope.iter().any(|s| s == "*") {
            None
        } else {
            Some(scope)
        };
        let (response, changed) = timeout(
            IO_TIMEOUT,
            self.repo.exchange(device, req, cursor, selection, identity),
        )
        .await??;
        self.events.fetch_add(response.events.len() as u64, Relaxed);
        if changed && !self.notifications.ready.load(Relaxed) {
            self.notifications.changes.send_replace(());
        }
        self.exchanges.fetch_add(1, Relaxed);
        Ok(serde_json::to_string(&response)?)
    }

    async fn session(&self, device: &auth::Device, mut socket: WebSocket) -> Result<()> {
        let mut changes = self.notifications.changes.subscribe();
        let mut idle = Instant::now() + Duration::from_secs(45);
        let mut next = Instant::now();
        let mut hinted = false;
        loop {
            let frame = tokio::select! {
                _ = tokio::time::sleep_until(idle) => return Ok(()),
                _ = changes.changed(), if !hinted => {
                    send(&mut socket,"null".into()).await?;
                    hinted=true;
                    continue;
                }
                frame=socket.recv()=>frame,
            };
            let Some(frame) = frame else { return Ok(()) };
            match frame? {
                Message::Text(body) => {
                    idle = Instant::now() + Duration::from_secs(45);
                    tokio::time::sleep_until(next).await;
                    next = Instant::now() + Duration::from_millis(5);
                    hinted = false;
                    changes.borrow_and_update();
                    let started = Instant::now();
                    let result = self.process(device, &body).await;
                    let micros = started.elapsed().as_micros();
                    self.elapsed_us
                        .fetch_add(micros.min(u128::from(u64::MAX)) as u64, Relaxed);
                    if micros >= 250000 || result.is_err() {
                        eprintln!(
                            "{}",
                            serde_json::json!({"event":"exchange","elapsed_us":micros,"ok":result.is_ok(),"bytes":body.len()})
                        );
                    }
                    match result {
                        Ok(reply) => send(&mut socket, reply).await?,
                        Err(error) => {
                            self.failures.fetch_add(1, Relaxed);
                            if let Some(reason) = error.downcast_ref::<Reject>() {
                                send(
                                    &mut socket,
                                    serde_json::json!({"error":reason.code()}).to_string(),
                                )
                                .await?;
                                return Ok(());
                            }
                            return Err(error);
                        }
                    }
                }
                Message::Close(_) => return Ok(()),
                Message::Binary(_) => return Err(Reject::Invalid.into()),
                _ => {}
            }
        }
    }
}

async fn connect(
    State(service): State<Arc<Service>>,
    Path(app): Path<String>,
    headers: HeaderMap,
    ws: WebSocketUpgrade,
) -> Response {
    let auth = headers
        .get("authorization")
        .map(|h| h.as_bytes())
        .unwrap_or_default();
    let Some(device) = service
        .devices
        .authenticate(auth)
        .filter(|_| app == service.repo.app)
        .cloned()
    else {
        return StatusCode::UNAUTHORIZED.into_response();
    };
    let Ok(permit) = service.sessions.clone().try_acquire_owned() else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    ws.max_message_size(MAX_FRAME)
        .max_frame_size(MAX_FRAME)
        .on_upgrade(move |socket| async move {
            let _permit = permit;
            if let Err(error) = service.session(&device, socket).await {
                eprintln!("session ended device={} error={error}", device.name)
            }
        })
}

async fn ready(State(service): State<Arc<Service>>) -> StatusCode {
    let probe = async {
        let row = service
            .repo
            .pool
            .get()
            .await?
            .query_one(
                "SELECT NOT pg_is_in_recovery() AND current_setting('transaction_read_only')='off'",
                &[],
            )
            .await?;
        ensure!(row.try_get::<_, bool>(0)?, "database is read-only");
        Ok::<_, anyhow::Error>(())
    };
    if matches!(timeout(Duration::from_secs(2), probe).await, Ok(Ok(()))) {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn metrics(State(s): State<Arc<Service>>) -> String {
    format!(
        "drift_sessions {}\ndrift_exchanges_total {}\ndrift_exchange_errors_total {}\ndrift_events_sent_total {}\ndrift_forbidden_writes_total {}\ndrift_exchange_duration_microseconds_total {}\ndrift_notification_connected {}\ndrift_pool_waiting {}\n",
        MAX_SESSIONS - s.sessions.available_permits(),
        s.exchanges.load(Relaxed),
        s.failures.load(Relaxed),
        s.events.load(Relaxed),
        s.denied.load(Relaxed),
        s.elapsed_us.load(Relaxed),
        u8::from(s.notifications.ready.load(Relaxed)),
        s.repo.pool.status().waiting
    )
}

async fn database() -> Result<(Pool, tokio_postgres::Config, MakeTlsConnector)> {
    let mut config: tokio_postgres::Config = env::var("DATABASE_URL")?.parse()?;
    let options = format!(
        "{} -c statement_timeout=9000 -c idle_in_transaction_session_timeout=15000",
        config.get_options().unwrap_or_default()
    );
    config.options(options);
    config
        .target_session_attrs(TargetSessionAttrs::ReadWrite)
        .connect_timeout(Duration::from_secs(4))
        .application_name("drift");
    let local = config.get_hostaddrs().iter().all(|ip| ip.is_loopback())
        && config.get_hosts().iter().all(|h| match h {
            Host::Tcp(host) => matches!(host.as_str(), "localhost" | "127.0.0.1" | "::1"),
            #[cfg(unix)]
            Host::Unix(_) => true,
        });
    if !local || env::var_os("DRIFT_PG_CA").is_some() {
        config.ssl_mode(SslMode::Require);
    }
    let mut tls = native_tls::TlsConnector::builder();
    if let Some(path) = env::var_os("DRIFT_PG_CA") {
        tls.add_root_certificate(native_tls::Certificate::from_pem(&std::fs::read(path)?)?);
    }
    let tls = MakeTlsConnector::new(tls.build()?);
    let pool = Pool::builder(Manager::new(config.clone(), tls.clone()))
        .runtime(Runtime::Tokio1)
        .max_size(16)
        .wait_timeout(Some(Duration::from_secs(4)))
        .create_timeout(Some(Duration::from_secs(5)))
        .recycle_timeout(Some(Duration::from_secs(2)))
        .build()?;
    if env::var("DRIFT_MIGRATE").as_deref() == Ok("0") {
        let conn = pool.get().await?;
        conn.simple_query("SELECT device,fingerprint FROM drift_events LIMIT 0")
            .await?;
        let row = conn
            .query_one("SELECT version FROM drift_schema WHERE singleton", &[])
            .await?;
        ensure!(row.try_get::<_, i32>(0)? == 1, "unsupported Drift schema");
        return Ok((pool, config, tls));
    }
    let mut conn = pool.get().await?;
    let tx = conn.transaction().await?;
    tx.batch_execute("SET LOCAL lock_timeout='10s'; SELECT pg_advisory_xact_lock(1372012455);")
        .await?;
    tx.batch_execute(include_str!("schema.sql")).await?;
    tx.commit().await?;
    Ok((pool, config, tls))
}

async fn shutdown() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = match signal(SignalKind::terminate()) {
            Ok(signal) => signal,
            Err(error) => {
                eprintln!("SIGTERM registration failed: {error}");
                return;
            }
        };
        tokio::select! {_=tokio::signal::ctrl_c()=>{},_=term.recv()=>{}}
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
}

#[tokio::main]
async fn main() -> Result<()> {
    let app = env::var("DRIFT_APP")?;
    ensure!(
        auth::valid_name(&app.replace('-', "_")),
        "invalid DRIFT_APP"
    );
    let bind: std::net::SocketAddr = env::var("DRIFT_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8080".into())
        .parse()?;
    ensure!(
        bind.ip().is_loopback() || env::var_os("DRIFT_DEVICES").is_some(),
        "non-loopback listeners require DRIFT_DEVICES"
    );
    let devices = Registry::load()?;
    let (pool, config, tls) = database().await?;
    let notifications = Notifications::start(config, tls, app.clone());
    let max_history_bytes = env::var("DRIFT_MAX_HISTORY_BYTES")
        .ok()
        .map(|value| value.parse::<i64>())
        .transpose()?;
    ensure!(
        max_history_bytes.is_none_or(|value| value > 0),
        "invalid history quota"
    );
    let service = Arc::new(Service {
        repo: Repository {
            pool,
            app,
            max_history_bytes,
        },
        devices,
        sessions: Arc::new(Semaphore::new(MAX_SESSIONS)),
        notifications,
        events: AtomicU64::new(0),
        denied: AtomicU64::new(0),
        elapsed_us: AtomicU64::new(0),
        exchanges: AtomicU64::new(0),
        failures: AtomicU64::new(0),
    });
    let router = Router::new()
        .route("/v3/{app}", get(connect))
        .route("/livez", get(|| async { StatusCode::OK }))
        .route("/readyz", get(ready))
        .route("/metrics", get(metrics))
        .with_state(service);
    let listener = TcpListener::bind(bind).await?;
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown())
        .await?;
    Ok(())
}
