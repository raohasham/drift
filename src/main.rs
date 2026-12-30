use anyhow::{Result, ensure};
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
use deadpool_postgres::{Manager, Pool};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{env, sync::Arc, time::Duration};
use subtle::ConstantTimeEq;
use tokio::{net::TcpListener, sync::watch, time::timeout};
use uuid::Uuid;

struct Service {
    pool: Pool,
    app: String,
    auth: String,
    changes: watch::Sender<()>,
}

#[derive(Deserialize)]
struct Request {
    cursor: String,
    write: Option<Mutation>,
}

#[derive(Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Mutation {
    mutation: Uuid,
    collection: String,
    id: Uuid,
    base: Option<Uuid>,
    data: Option<serde_json::Map<String, Value>>,
}

impl Service {
    async fn commit(&self, m: Mutation) -> Result<()> {
        let payload = serde_json::to_string(&m)?;
        ensure!(
            payload.len() <= 65536
                && (1..=64).contains(&m.collection.len())
                && m.collection
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_')
        );
        let mut conn = self.pool.get().await?;
        let tx = conn.transaction().await?;
        tx.query_one(
            "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
            &[&self.app],
        )
        .await?;
        if let Some(row) = tx
            .query_opt(
                "SELECT payload FROM drift_events WHERE app=$1 AND mutation=$2",
                &[&self.app, &m.mutation],
            )
            .await?
        {
            ensure!(serde_json::from_str::<Mutation>(row.get(0))? == m);
            return Ok(());
        }
        let head = tx
            .query_opt(
                "SELECT mutation FROM drift_events
             WHERE app=$1 AND collection=$2 AND record=$3 AND accepted
             ORDER BY seq DESC LIMIT 1",
                &[&self.app, &m.collection, &m.id],
            )
            .await?
            .map(|row| row.get::<_, Uuid>(0));
        let accepted = head == m.base;
        tx.execute(
            "INSERT INTO drift_events(app,mutation,collection,record,accepted,payload)
             VALUES($1,$2,$3,$4,$5,$6)",
            &[
                &self.app,
                &m.mutation,
                &m.collection,
                &m.id,
                &accepted,
                &payload,
            ],
        )
        .await?;
        tx.commit().await?;
        self.changes.send_replace(());
        Ok(())
    }
    async fn page(&self, cursor: i64) -> Result<Vec<Value>> {
        let rows = self
            .pool
            .get()
            .await?
            .query(
                "SELECT seq,accepted,payload FROM drift_events
             WHERE app=$1 AND seq>$2 ORDER BY seq LIMIT 16",
                &[&self.app, &cursor],
            )
            .await?;
        rows.iter()
            .map(|row| {
                let write: Value = serde_json::from_str(row.get(2))?;
                Ok(json!({
                    "seq": row.get::<_,i64>(0).to_string(),
                    "accepted": row.get::<_,bool>(1),
                    "write": write
                }))
            })
            .collect()
    }

    async fn session(&self, mut socket: WebSocket) -> Result<()> {
        let mut changes = self.changes.subscribe();
        loop {
            let frame = tokio::select! {
                result = timeout(Duration::from_secs(45), socket.recv()) => result?,
                _ = changes.changed() => {
                    let hint = Message::Text("null".into());
                    timeout(Duration::from_secs(10), socket.send(hint)).await??;
                    continue;
                }
            };
            let Some(frame) = frame else { return Ok(()) };
            match frame? {
                Message::Text(body) => {
                    let req: Request = serde_json::from_str(&body)?;
                    let cursor = req.cursor.parse::<i64>()?;
                    ensure!(cursor >= 0);
                    if let Some(write) = req.write {
                        self.commit(write).await?;
                    }
                    let page = self.page(cursor).await?;
                    timeout(
                        Duration::from_secs(10),
                        socket.send(Message::Text(serde_json::to_string(&page)?.into())),
                    )
                    .await??;
                }
                Message::Close(_) => return Ok(()),
                Message::Binary(_) => anyhow::bail!("binary frame"),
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
    if app != service.app || !bool::from(service.auth.as_bytes().ct_eq(auth)) {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    ws.max_message_size(131072)
        .max_frame_size(131072)
        .on_upgrade(move |socket| async move {
            if let Err(error) = service.session(socket).await {
                eprintln!("Session ended: {error}");
            }
        })
}

#[tokio::main]
async fn main() -> Result<()> {
    let token = env::var("DRIFT_TOKEN")?;
    ensure!(token.len() >= 32 && token.bytes().all(|b| b.is_ascii_graphic()));
    let app = env::var("DRIFT_APP")?;
    ensure!(
        !app.is_empty()
            && app.len() <= 64
            && app
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"_-".contains(&b))
    );
    let pool = Pool::builder(Manager::new(
        env::var("DATABASE_URL")?.parse()?,
        tokio_postgres::NoTls,
    ))
    .max_size(16)
    .build()?;
    pool.get()
        .await?
        .batch_execute(include_str!("schema.sql"))
        .await?;
    let service = Arc::new(Service {
        pool,
        app,
        auth: format!("Bearer {token}"),
        changes: watch::channel(()).0,
    });
    let router = Router::new()
        .route("/v1/{app}", get(connect))
        .with_state(service);
    let listener =
        TcpListener::bind(env::var("DRIFT_BIND").unwrap_or_else(|_| "127.0.0.1:8080".into()))
            .await?;
    axum::serve(listener, router).await?;
    Ok(())
}
