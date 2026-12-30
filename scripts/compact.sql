WITH obsolete AS (
    SELECT old.seq
    FROM drift_events old
    WHERE old.payload <> '' AND old.app = :'app'
      AND (NOT old.accepted OR EXISTS (
          SELECT 1 FROM drift_events newer
          WHERE newer.app = old.app AND newer.collection = old.collection
            AND newer.record = old.record AND newer.accepted AND newer.seq > old.seq
      ))
    ORDER BY old.seq
    LIMIT 5000
    FOR UPDATE OF old SKIP LOCKED
)
UPDATE drift_events AS event
SET fingerprint = sha256(convert_to(event.payload, 'UTF8')), payload = ''
FROM obsolete WHERE event.seq = obsolete.seq;
