CREATE TABLE river_periodic_job (
    id text PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now(),
    next_run_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT river_periodic_job_id_length
        CHECK (char_length(id) > 0 AND char_length(id) < 512)
);

-- name: PeriodicJobGetAll :many
SELECT *
FROM /* TEMPLATE: schema */river_periodic_job
ORDER BY id;

-- name: PeriodicJobKeepAliveAndReap :many
WITH touched AS (
    UPDATE /* TEMPLATE: schema */river_periodic_job
    SET updated_at = sqlc.arg('updated_at')::timestamptz
    WHERE id = ANY(sqlc.arg('ids')::text[])
    RETURNING *
), reaped AS (
    DELETE FROM /* TEMPLATE: schema */river_periodic_job
    WHERE river_periodic_job.updated_at < sqlc.arg('stale_updated_at_horizon')::timestamptz
        AND NOT (id = ANY(sqlc.arg('ids')::text[]))
    RETURNING *
)
SELECT * FROM touched
UNION ALL
SELECT * FROM reaped
ORDER BY id;

-- name: PeriodicJobUpsertMany :many
WITH input AS (
    SELECT
        unnest(@ids::text[]) AS id,
        unnest(@next_run_at::timestamptz[]) AS next_run_at,
        unnest(@updated_at::timestamptz[]) AS updated_at
)
INSERT INTO /* TEMPLATE: schema */river_periodic_job AS existing (
    id,
    next_run_at,
    updated_at
)
SELECT input.id, input.next_run_at, input.updated_at
FROM input
ON CONFLICT (id) DO UPDATE
SET
    next_run_at = GREATEST(existing.next_run_at, EXCLUDED.next_run_at),
    updated_at = GREATEST(existing.updated_at, EXCLUDED.updated_at)
RETURNING *;
