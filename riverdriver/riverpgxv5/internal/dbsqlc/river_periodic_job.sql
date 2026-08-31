CREATE TABLE river_periodic_job (
    id text PRIMARY KEY NOT NULL,
    args jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    cron_expression text,
    cron_timezone text NOT NULL DEFAULT 'UTC',
    kind text NOT NULL,
    max_attempts smallint NOT NULL DEFAULT 25,
    next_run_at timestamptz NOT NULL,
    paused_at timestamptz,
    priority smallint NOT NULL DEFAULT 1,
    queue text NOT NULL DEFAULT 'default',
    tags text[] NOT NULL DEFAULT '{}',
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT id_length CHECK (length(id) > 0 AND length(id) < 512),
    CONSTRAINT kind_length CHECK (length(kind) > 0 AND length(kind) < 128),
    CONSTRAINT max_attempts_positive CHECK (max_attempts > 0),
    CONSTRAINT priority_in_range CHECK (priority >= 1 AND priority <= 4),
    CONSTRAINT queue_length CHECK (length(queue) > 0 AND length(queue) < 128)
);

-- name: PeriodicJobCommitDue :one
WITH update_params AS (
    SELECT
        unnest(@update_ids::text[]) AS id,
        unnest(@next_run_ats::timestamptz[]) AS next_run_at
),
updated AS (
    UPDATE /* TEMPLATE: schema */river_periodic_job AS job
    SET next_run_at = value.next_run_at,
        updated_at = @updated_at::timestamptz
    FROM update_params AS value
    WHERE job.id = value.id
    RETURNING job.id
),
deleted AS (
    DELETE FROM /* TEMPLATE: schema */river_periodic_job
    WHERE id = ANY(@delete_ids::text[])
    RETURNING id
),
paused AS (
    UPDATE /* TEMPLATE: schema */river_periodic_job
    SET paused_at = coalesce(paused_at, @updated_at::timestamptz),
        updated_at = @updated_at::timestamptz
    WHERE id = ANY(@pause_ids::text[])
    RETURNING id
)
SELECT
    (SELECT count(*) FROM deleted)::int AS num_deleted,
    (SELECT count(*) FROM paused)::int AS num_paused,
    (SELECT count(*) FROM updated)::int AS num_updated;

-- name: PeriodicJobDelete :one
DELETE FROM /* TEMPLATE: schema */river_periodic_job
WHERE id = @id::text
    AND pg_notify(
        concat(coalesce(sqlc.narg('schema')::text, current_schema()), '.', @notification_topic::text),
        ''
    )::text = ''
RETURNING *;

-- name: PeriodicJobGetByID :one
SELECT *
FROM /* TEMPLATE: schema */river_periodic_job
WHERE id = @id::text;

-- name: PeriodicJobGetDue :many
SELECT *
FROM /* TEMPLATE: schema */river_periodic_job
WHERE paused_at IS NULL
    AND next_run_at <= @now::timestamptz
ORDER BY next_run_at, id
LIMIT @max::int
FOR UPDATE SKIP LOCKED;

-- name: PeriodicJobList :many
SELECT *
FROM /* TEMPLATE: schema */river_periodic_job
ORDER BY id
LIMIT NULLIF(@max::int, 0);

-- name: PeriodicJobUpsert :one
WITH notified AS MATERIALIZED (
    SELECT pg_notify(
        concat(coalesce(sqlc.narg('schema')::text, current_schema()), '.', @notification_topic::text),
        ''
    )
)
INSERT INTO /* TEMPLATE: schema */river_periodic_job (
	args,
	created_at,
	cron_expression,
	cron_timezone,
	id,
	kind,
	max_attempts,
	next_run_at,
	paused_at,
	priority,
	queue,
	tags,
	updated_at
) SELECT
	@args::jsonb,
	@now::timestamptz,
	sqlc.narg('cron_expression')::text,
	@cron_timezone::text,
	@id::text,
	@kind::text,
	@max_attempts::smallint,
	@next_run_at::timestamptz,
	CASE WHEN @paused::boolean THEN @now::timestamptz ELSE NULL END,
	@priority::smallint,
	@queue::text,
	@tags::text[],
	@now::timestamptz
FROM notified
ON CONFLICT (id) DO UPDATE SET
	args = EXCLUDED.args,
	cron_expression = EXCLUDED.cron_expression,
	cron_timezone = EXCLUDED.cron_timezone,
	kind = EXCLUDED.kind,
	max_attempts = EXCLUDED.max_attempts,
	next_run_at = EXCLUDED.next_run_at,
	paused_at = CASE WHEN EXCLUDED.paused_at IS NOT NULL THEN coalesce(river_periodic_job.paused_at, EXCLUDED.paused_at) ELSE NULL END,
	priority = EXCLUDED.priority,
	queue = EXCLUDED.queue,
	tags = EXCLUDED.tags,
	updated_at = EXCLUDED.updated_at
RETURNING *;
