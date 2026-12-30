INSERT INTO drift_events(app, device, mutation, collection, record, accepted, payload, fingerprint)
SELECT $1, $2, mutation, collection, record, accepted,
       CASE WHEN accepted THEN body ELSE '' END,
       sha256(convert_to(body, 'UTF8'))
FROM unnest($3::uuid[], $4::text[], $5::uuid[], $6::boolean[], $7::text[])
    WITH ORDINALITY AS batch(mutation, collection, record, accepted, body, position)
ORDER BY position
RETURNING seq
