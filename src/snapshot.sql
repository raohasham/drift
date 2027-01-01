SELECT event.seq, event.mutation, event.accepted, event.payload
FROM drift_events event
WHERE event.app = $1 AND event.seq > $2 AND event.seq <= $3
  AND event.accepted
  AND ($4::text[] IS NULL OR event.collection = ANY($4))
  AND ($6::uuid[] IS NULL OR event.record = ANY($6))
  AND NOT EXISTS (
    SELECT 1 FROM drift_events newer
    WHERE newer.app = event.app AND newer.collection = event.collection
      AND newer.record = event.record AND newer.accepted
      AND newer.seq > event.seq AND newer.seq <= $3
  )
ORDER BY event.seq
LIMIT $5
