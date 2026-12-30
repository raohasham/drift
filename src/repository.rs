use crate::protocol::{Event, Mutation, PAGE, Reject, Request, Response};
use anyhow::{Result, ensure};
use deadpool_postgres::{Pool, Transaction};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use uuid::Uuid;

pub struct Repository {
    pub pool: Pool,
    pub app: String,
}

struct Lookup {
    seq: Option<i64>,
    digest: Option<Vec<u8>>,
    head: Option<Uuid>,
}

#[derive(Default)]
struct Batch {
    ids: Vec<Uuid>,
    collections: Vec<String>,
    records: Vec<Uuid>,
    accepted: Vec<bool>,
    bodies: Vec<String>,
}

impl Repository {
    async fn append(
        &self,
        tx: &Transaction<'_>,
        device: &str,
        writes: &[Mutation],
    ) -> Result<(i64, bool)> {
        tx.query_one(
            "SELECT pg_advisory_xact_lock(hashtextextended($1,0))",
            &[&self.app],
        )
        .await?;
        let ids: Vec<_> = writes.iter().map(|m| m.mutation).collect();
        let collections: Vec<_> = writes.iter().map(|m| &m.collection).collect();
        let records: Vec<_> = writes.iter().map(|m| m.id).collect();
        let rows = tx
            .query(
                include_str!("lookup.sql"),
                &[&self.app, &ids, &collections, &records],
            )
            .await?;
        let mut lookup = HashMap::new();
        for row in rows {
            lookup.insert(
                row.get::<_, Uuid>(0),
                Lookup {
                    seq: row.get(1),
                    digest: row.get(2),
                    head: row.get(3),
                },
            );
        }
        let mut through = 0;
        let mut heads = HashMap::new();
        let mut batch = Batch::default();
        for m in writes {
            let body = serde_json::to_string(m)?;
            let current = lookup.get(&m.mutation).ok_or(Reject::Invalid)?;
            if let Some(seq) = current.seq {
                if current.digest.as_deref() != Some(Sha256::digest(&body).as_slice()) {
                    return Err(Reject::Collision.into());
                }
                through = through.max(seq);
                continue;
            }
            let head = heads.entry((&m.collection, m.id)).or_insert(current.head);
            let accepted = *head == m.base && (head.is_some() || m.data.is_some());
            if accepted {
                *head = Some(m.mutation)
            }
            batch.ids.push(m.mutation);
            batch.collections.push(m.collection.clone());
            batch.records.push(m.id);
            batch.accepted.push(accepted);
            batch.bodies.push(body);
        }
        if batch.ids.is_empty() {
            return Ok((through, false));
        }
        let inserted = tx
            .query(
                include_str!("append.sql"),
                &[
                    &self.app,
                    &device,
                    &batch.ids,
                    &batch.collections,
                    &batch.records,
                    &batch.accepted,
                    &batch.bodies,
                ],
            )
            .await?;
        for row in inserted {
            through = through.max(row.get(0))
        }
        Ok((through, true))
    }

    pub async fn exchange(
        &self,
        device: &str,
        req: Request,
        cursor: i64,
    ) -> Result<(Response, bool)> {
        let mut conn = self.pool.get().await?;
        if cursor > 0 {
            let anchor = conn
                .query_opt(
                    "SELECT mutation FROM drift_events WHERE app=$1 AND seq=$2",
                    &[&self.app, &cursor],
                )
                .await?;
            let found = anchor.map(|r| r.get::<_, Uuid>(0));
            if found.is_none() || (req.anchor.is_some() && req.anchor != found) {
                return Err(Reject::History.into());
            }
        }
        let mut through = None;
        let mut changed = false;
        if !req.writes.is_empty() {
            let tx = conn.transaction().await?;
            let (seq, inserted) = self.append(&tx, device, &req.writes).await?;
            ensure!(seq > cursor, Reject::History);
            tx.commit().await?;
            through = Some(seq.to_string());
            changed = inserted;
        }
        let rows = conn
            .query(
                "SELECT seq,mutation,accepted,payload FROM drift_events
             WHERE app=$1 AND seq>$2 ORDER BY seq LIMIT $3",
                &[&self.app, &cursor, &(PAGE + 1)],
            )
            .await?;
        let more = rows.len() > PAGE as usize;
        let mut events = Vec::with_capacity(rows.len());
        for row in rows.into_iter().take(PAGE as usize) {
            let accepted = row.get(2);
            let payload: &str = row.get(3);
            let write = if accepted && !payload.is_empty() {
                Some(serde_json::from_str(payload)?)
            } else {
                None
            };
            events.push(Event {
                seq: row.get::<_, i64>(0).to_string(),
                mutation: row.get(1),
                accepted,
                write,
            });
        }
        Ok((
            Response {
                events,
                through,
                more,
            },
            changed,
        ))
    }
}
