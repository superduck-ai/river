CREATE TABLE /* TEMPLATE: schema */river_periodic_job (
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

CREATE INDEX river_periodic_job_next_run_at_idx ON /* TEMPLATE: schema */river_periodic_job (next_run_at, id) WHERE paused_at IS NULL;
