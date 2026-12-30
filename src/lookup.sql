SELECT batch.mutation, receipt.seq,
       COALESCE(receipt.fingerprint, sha256(convert_to(receipt.payload, 'UTF8'))),
       head.mutation, head.deleted
FROM unnest($2::uuid[], $3::text[], $4::uuid[]) AS batch(mutation, collection, record)
LEFT JOIN drift_events receipt ON receipt.app = $1 AND receipt.mutation = batch.mutation
LEFT JOIN LATERAL (
    SELECT mutation, json_typeof(payload::json -> 'data') = 'null' AS deleted
    FROM drift_events
    WHERE app = $1 AND collection = batch.collection AND record = batch.record AND accepted
    ORDER BY seq DESC LIMIT 1
) head ON true
