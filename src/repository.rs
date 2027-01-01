use crate::auth::Device;
use crate::protocol::{Event, Mutation, PAGE, Reject, Request, Response};
use anyhow::{Result, ensure};
use deadpool_postgres::{Pool, Transaction};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use uuid::Uuid;

pub struct Repository {
    pub pool: Pool,
    pub app: String,
    pub max_history_bytes: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Head {
    Vacant,
    Active(Uuid),
    Deleted,
}

impl Head {
    fn apply(&mut self, base: Option<Uuid>, mutation: Uuid, delete: bool) -> bool {
        let allowed = match *self {
            Self::Vacant => base.is_none() && !delete,
            Self::Active(current) => base == Some(current),
            Self::Deleted => false,
        };
        if allowed {
            *self = if delete {
                Self::Deleted
            } else {
                Self::Active(mutation)
            };
        }
        allowed
    }
}

#[derive(serde::Deserialize)]
struct StoredHead {
    #[serde(deserialize_with = "serde::Deserialize::deserialize")]
    data: Option<serde::de::IgnoredAny>,
}

struct Lookup {
    seq: Option<i64>,
    digest: Option<Vec<u8>>,
    head: Head,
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
                row.try_get::<_, Uuid>(0)?,
                Lookup {
                    seq: row.try_get(1)?,
                    digest: row.try_get(2)?,
                    head: match (row.try_get(3)?, row.try_get::<_, Option<&str>>(4)?) {
                        (None, None) => Head::Vacant,
                        (Some(id), Some(payload)) => {
                            if serde_json::from_str::<StoredHead>(payload)?.data.is_none() {
                                Head::Deleted
                            } else {
                                Head::Active(id)
                            }
                        }
                        _ => anyhow::bail!("inconsistent record head"),
                    },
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
            let accepted = head.apply(m.base, m.mutation, m.data.is_none());
            batch.ids.push(m.mutation);
            batch.collections.push(m.collection.clone());
            batch.records.push(m.id);
            batch.accepted.push(accepted);
            batch.bodies.push(body);
        }
        if batch.ids.is_empty() {
            return Ok((through, false));
        }
        if let Some(limit) = self.max_history_bytes {
            let bytes: i64 = tx
                .query_one("SELECT pg_total_relation_size('drift_events')", &[])
                .await?
                .try_get(0)?;
            ensure!(bytes < limit, Reject::Full);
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
            through = through.max(row.try_get(0)?)
        }
        tx.query_one("SELECT pg_notify('drift_changes',$1)", &[&self.app])
            .await?;
        Ok((through, true))
    }

    pub async fn exchange(
        &self,
        device: &Device,
        req: Request,
        cursor: i64,
        selection: Option<Vec<String>>,
        scope: String,
    ) -> Result<(Response, bool)> {
        let mut conn = self.pool.get().await?;
        if cursor > 0 {
            let anchor = conn
                .query_opt(
                    "SELECT mutation FROM drift_events WHERE app=$1 AND seq=$2 AND ($3::text[] IS NULL OR collection=ANY($3)) AND ($4::uuid[] IS NULL OR record=ANY($4))",
                    &[&self.app, &cursor,&selection,&device.records],
                )
                .await?;
            let found = anchor.map(|r| r.try_get::<_, Uuid>(0)).transpose()?;
            if found.is_none() || (req.anchor.is_some() && req.anchor != found) {
                return Err(Reject::History.into());
            }
        }
        let snapshot = if let Some(fence) = req.snapshot {
            ensure!(req.writes.is_empty(), Reject::Invalid);
            let end = fence.parse::<i64>().map_err(|_| Reject::Invalid)?;
            ensure!(end >= cursor, Reject::Invalid);
            if end == 0 {
                let query = if selection.is_some() {
                    include_str!("fence.sql")
                } else {
                    "SELECT COALESCE(max(seq),0) FROM drift_events WHERE app=$1 AND accepted AND ($2::text[] IS NULL OR collection=ANY($2)) AND ($3::uuid[] IS NULL OR record=ANY($3))"
                };
                let row = conn
                    .query_one(query, &[&self.app, &selection, &device.records])
                    .await?;
                Some(row.try_get::<_, i64>(0)?)
            } else {
                Some(end)
            }
        } else {
            None
        };
        let mut through = None;
        let mut changed = false;
        if !req.writes.is_empty() {
            let tx = conn.transaction().await?;
            let (seq, inserted) = self.append(&tx, &device.name, &req.writes).await?;
            ensure!(seq > cursor, Reject::History);
            tx.commit().await?;
            through = Some(seq.to_string());
            changed = inserted;
        }
        let rows = if selection.is_some() || snapshot.is_some() {
            let query = if selection.is_some() {
                include_str!("scoped.sql")
            } else {
                include_str!("snapshot.sql")
            };
            conn.query(
                query,
                &[
                    &self.app,
                    &cursor,
                    &snapshot,
                    &selection,
                    &(PAGE + 1),
                    &device.records,
                ],
            )
            .await?
        } else {
            conn.query(
                "SELECT seq,mutation,accepted,payload FROM drift_events
                 WHERE app=$1 AND seq>$2 AND ($3::text[] IS NULL OR collection=ANY($3))
                 AND ($5::uuid[] IS NULL OR record=ANY($5)) ORDER BY seq LIMIT $4",
                &[&self.app, &cursor, &selection, &(PAGE + 1), &device.records],
            )
            .await?
        };
        let limit = usize::try_from(PAGE)?;
        let more = rows.len() > limit;
        let mut events = Vec::with_capacity(rows.len());
        for row in rows.into_iter().take(limit) {
            let accepted = row.try_get(2)?;
            let payload: &str = row.try_get(3)?;
            let write = if accepted && !payload.is_empty() {
                Some(serde_json::from_str(payload)?)
            } else {
                None
            };
            events.push(Event {
                seq: row.try_get::<_, i64>(0)?.to_string(),
                mutation: row.try_get(1)?,
                accepted,
                write,
            });
        }
        Ok((
            Response {
                events,
                scope,
                snapshot: snapshot.map(|s| s.to_string()),
                through,
                more,
            },
            changed,
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::Head;
    use uuid::Uuid;

    #[test]
    fn a_conflict_does_not_advance_the_record() {
        let first = Uuid::from_u128(1);
        let stale = Uuid::from_u128(2);
        let next = Uuid::from_u128(3);
        let mut head = Head::Vacant;
        assert!(!head.apply(None, stale, true));
        assert!(head.apply(None, first, false));
        assert!(!head.apply(None, stale, false));
        assert!(!head.apply(Some(stale), next, false));
        assert_eq!(head, Head::Active(first));
        assert!(head.apply(Some(first), next, true));
        assert!(!head.apply(Some(next), stale, false));
        assert!(!head.apply(None, stale, false));
        assert_eq!(head, Head::Deleted);
    }
}
