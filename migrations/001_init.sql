-- migrations/001_init.sql

-- ─── Tenants ────────────────────────────────────────────────────────────────
CREATE TABLE tenants (
    id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    name        TEXT NOT NULL UNIQUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ─── Incidents ──────────────────────────────────────────────────────────────
CREATE TABLE incidents (
    id              UUID NOT NULL DEFAULT gen_random_uuid(),
    tenant_id       UUID NOT NULL REFERENCES tenants(id),
    affected_node   TEXT NOT NULL,
    blast_radius    TEXT[] NOT NULL DEFAULT '{}',
    playbook_name   TEXT NOT NULL,
    severity        TEXT NOT NULL CHECK (severity IN ('low','medium','high','critical')),
    status          TEXT NOT NULL DEFAULT 'OPEN' CHECK (status IN ('OPEN','RESOLVED','FAILED')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at     TIMESTAMPTZ,
    PRIMARY KEY (id, created_at)              -- compound PK needed for partitioning
) PARTITION BY RANGE (created_at);

CREATE TABLE incidents_2025_q3 PARTITION OF incidents
    FOR VALUES FROM ('2025-07-01') TO ('2025-10-01');
CREATE TABLE incidents_2025_q4 PARTITION OF incidents
    FOR VALUES FROM ('2025-10-01') TO ('2026-01-01');
CREATE TABLE incidents_2026_q1 PARTITION OF incidents
    FOR VALUES FROM ('2026-01-01') TO ('2026-04-01');

-- ─── Tasks ──────────────────────────────────────────────────────────────────
CREATE TABLE tasks (
    id            UUID NOT NULL DEFAULT gen_random_uuid(),
    incident_id   UUID NOT NULL,
    tenant_id     UUID NOT NULL REFERENCES tenants(id),
    name          TEXT NOT NULL,
    status        TEXT NOT NULL DEFAULT 'PENDING'
                    CHECK (status IN ('PENDING','READY','RUNNING','DONE','FAILED')),
    depends_on    UUID[] NOT NULL DEFAULT '{}',   -- IDs of prerequisite tasks
    payload       JSONB NOT NULL DEFAULT '{}',
    retry_count   INT NOT NULL DEFAULT 0,
    max_retries   INT NOT NULL DEFAULT 3,
    worker_id     TEXT,
    scheduled_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ,
    error_msg     TEXT,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE TABLE tasks_2025_q3 PARTITION OF tasks
    FOR VALUES FROM ('2025-07-01') TO ('2025-10-01');
CREATE TABLE tasks_2025_q4 PARTITION OF tasks
    FOR VALUES FROM ('2025-10-01') TO ('2026-01-01');
CREATE TABLE tasks_2026_q1 PARTITION OF tasks
    FOR VALUES FROM ('2026-01-01') TO ('2026-04-01');

-- Partial index: only READY tasks, only current quarter — tiny, fast
CREATE INDEX idx_tasks_ready ON tasks (scheduled_at ASC, tenant_id)
    WHERE status = 'READY';

-- ─── Audit log (append-only, never UPDATE) ───────────────────────────────────
CREATE TABLE audit_log (
    id           BIGSERIAL,
    tenant_id    UUID NOT NULL,
    incident_id  UUID NOT NULL,
    task_id      UUID,
    event_type   TEXT NOT NULL,    -- TASK_READY | TASK_STARTED | TASK_DONE | TASK_FAILED | INCIDENT_RESOLVED
    details      JSONB NOT NULL DEFAULT '{}',
    worker_id    TEXT,
    occurred_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY  (id, occurred_at)
) PARTITION BY RANGE (occurred_at);

CREATE TABLE audit_log_2025_q3 PARTITION OF audit_log
    FOR VALUES FROM ('2025-07-01') TO ('2025-10-01');
CREATE TABLE audit_log_2025_q4 PARTITION OF audit_log
    FOR VALUES FROM ('2025-10-01') TO ('2026-01-01');
CREATE TABLE audit_log_2026_q1 PARTITION OF audit_log
    FOR VALUES FROM ('2026-01-01') TO ('2026-04-01');

-- ─── Row-Level Security ──────────────────────────────────────────────────────
ALTER TABLE tasks      ENABLE ROW LEVEL SECURITY;
ALTER TABLE incidents  ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_log  ENABLE ROW LEVEL SECURITY;

-- One policy per table: session variable drives the filter
CREATE POLICY tenant_isolation_tasks ON tasks
    USING (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE POLICY tenant_isolation_incidents ON incidents
    USING (tenant_id = current_setting('app.tenant_id')::uuid);

CREATE POLICY tenant_isolation_audit ON audit_log
    USING (tenant_id = current_setting('app.tenant_id')::uuid);

-- The control plane role bypasses RLS (superuser equivalent for internal ops)
CREATE ROLE darte_controlplane LOGIN PASSWORD 'changeme';
ALTER TABLE tasks      FORCE ROW LEVEL SECURITY;
ALTER TABLE incidents  FORCE ROW LEVEL SECURITY;
-- Grant bypass to control plane role only
ALTER TABLE tasks     OWNER TO darte_controlplane;

-- Worker role: subject to RLS, cannot bypass
CREATE ROLE darte_worker LOGIN PASSWORD 'changeme';
GRANT SELECT, UPDATE ON tasks TO darte_worker;
GRANT INSERT ON audit_log TO darte_worker;

-- ─── NOTIFY trigger: fires when a task becomes READY ─────────────────────────
CREATE OR REPLACE FUNCTION notify_task_ready() RETURNS TRIGGER AS $$
BEGIN
    IF NEW.status = 'READY' AND (OLD.status IS NULL OR OLD.status != 'READY') THEN
        PERFORM pg_notify('tasks_ready', NEW.tenant_id::text || ':' || NEW.id::text);
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_task_ready
    AFTER INSERT OR UPDATE OF status ON tasks
    FOR EACH ROW EXECUTE FUNCTION notify_task_ready();

-- ─── pg_cron: auto-create next quarter's partitions ──────────────────────────
-- Requires pg_cron extension: CREATE EXTENSION pg_cron;
SELECT cron.schedule('create-partitions', '0 0 1 */3 *', $$
    DO $$
    DECLARE
        next_start DATE := date_trunc('quarter', NOW() + INTERVAL '3 months');
        next_end   DATE := next_start + INTERVAL '3 months';
        suffix     TEXT := to_char(next_start, 'YYYY_"q"Q');
    BEGIN
        EXECUTE format('CREATE TABLE IF NOT EXISTS tasks_%s PARTITION OF tasks FOR VALUES FROM (%L) TO (%L)', suffix, next_start, next_end);
        EXECUTE format('CREATE TABLE IF NOT EXISTS incidents_%s PARTITION OF incidents FOR VALUES FROM (%L) TO (%L)', suffix, next_start, next_end);
        EXECUTE format('CREATE TABLE IF NOT EXISTS audit_log_%s PARTITION OF audit_log FOR VALUES FROM (%L) TO (%L)', suffix, next_start, next_end);
    END $$;
$$);
