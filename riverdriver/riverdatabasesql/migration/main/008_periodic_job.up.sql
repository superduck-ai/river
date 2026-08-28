CREATE TABLE IF NOT EXISTS /* TEMPLATE: schema */river_periodic_job (
    id text PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now(),
    next_run_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT river_periodic_job_id_length
        CHECK (char_length(id) > 0 AND char_length(id) < 512)
);

CREATE INDEX IF NOT EXISTS river_periodic_job_next_run_at_idx
    ON /* TEMPLATE: schema */river_periodic_job(next_run_at, id);

CREATE INDEX IF NOT EXISTS river_periodic_job_updated_at_idx
    ON /* TEMPLATE: schema */river_periodic_job(updated_at, id);
