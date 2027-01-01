SELECT COALESCE(max(latest.seq),0)
FROM unnest($2::text[]) AS scope(name)
CROSS JOIN LATERAL (
    SELECT seq FROM drift_events
    WHERE app = $1 AND collection = scope.name AND accepted
      AND ($3::uuid[] IS NULL OR record = ANY($3))
    ORDER BY seq DESC LIMIT 1
) latest
