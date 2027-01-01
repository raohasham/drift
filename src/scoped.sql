SELECT event.seq, event.mutation, event.accepted, event.payload
FROM (
    SELECT page.seq
    FROM unnest($4::text[]) AS scope(name)
    CROSS JOIN LATERAL (
        SELECT candidate.seq
        FROM drift_events candidate
        WHERE candidate.app = $1 AND candidate.collection = scope.name
          AND candidate.seq > $2
          AND ($6::uuid[] IS NULL OR candidate.record = ANY($6))
          AND ($3::bigint IS NULL OR (candidate.accepted AND candidate.seq <= $3))
          AND NOT EXISTS (
              SELECT 1 FROM drift_events newer
              WHERE newer.app = candidate.app AND newer.collection = candidate.collection
                AND newer.record = candidate.record AND newer.accepted
                AND newer.seq > candidate.seq AND newer.seq <= $3
          )
        ORDER BY candidate.seq
        LIMIT $5
    ) page
    ORDER BY page.seq
    LIMIT $5
) selected
JOIN drift_events event USING (seq)
ORDER BY event.seq
