CREATE TABLE IF NOT EXISTS users (
    id bigserial PRIMARY KEY,
    username text NOT NULL UNIQUE,
    password_hash text NOT NULL,
    role text NOT NULL DEFAULT 'operator',
    created_at timestamptz NOT NULL DEFAULT now()
);

-- 一组构建 = 一条 builds 记录 + 多条 build_logs。expires_at 是整组的到期时间，
-- 取组内日志最早到期时间；清理时按它排序并整组删除。
CREATE TABLE IF NOT EXISTS builds (
    id bigserial PRIMARY KEY,
    name text NOT NULL UNIQUE,
    project text NOT NULL,
    branch text,
    status text NOT NULL DEFAULT 'succeeded',
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS builds_expires_idx ON builds (expires_at, id);

CREATE TABLE IF NOT EXISTS build_logs (
    id bigserial PRIMARY KEY,
    build_id bigint NOT NULL REFERENCES builds(id) ON DELETE CASCADE,
    seq integer NOT NULL,
    content text NOT NULL,
    bytes integer NOT NULL DEFAULT 0,
    expires_at timestamptz NOT NULL,
    UNIQUE (build_id, seq)
);

CREATE INDEX IF NOT EXISTS build_logs_build_idx ON build_logs (build_id);

-- 保全事务：一条记录即一次保全事务，open -> committed 或 open -> rolled_back。
CREATE TABLE IF NOT EXISTS guard_events (
    id bigserial PRIMARY KEY,
    build_id bigint NOT NULL REFERENCES builds(id) ON DELETE CASCADE,
    state text NOT NULL CHECK (state IN ('open', 'committed', 'rolled_back')),
    reason text,
    actor text NOT NULL,
    opened_at timestamptz NOT NULL DEFAULT now(),
    resolved_at timestamptz,
    resolved_by text
);

CREATE UNIQUE INDEX IF NOT EXISTS guard_events_one_open
    ON guard_events (build_id) WHERE state = 'open';
CREATE INDEX IF NOT EXISTS guard_events_build_idx ON guard_events (build_id, state);

CREATE TABLE IF NOT EXISTS cleanup_runs (
    id bigserial PRIMARY KEY,
    actor text NOT NULL,
    batch_limit integer NOT NULL,
    status text NOT NULL DEFAULT 'running'
        CHECK (status IN ('running', 'finished', 'interrupted')),
    deleted_builds integer NOT NULL DEFAULT 0,
    deleted_logs bigint NOT NULL DEFAULT 0,
    skipped_locked integer NOT NULL DEFAULT 0,
    skipped_preserved integer NOT NULL DEFAULT 0,
    failed_builds integer NOT NULL DEFAULT 0,
    remaining_eligible integer NOT NULL DEFAULT 0,
    error text,
    started_at timestamptz NOT NULL DEFAULT now(),
    finished_at timestamptz
);

-- 兼容旧数据卷：已有表只补列，不改列类型。status 为空的旧记录按结束时间补。
ALTER TABLE cleanup_runs ADD COLUMN IF NOT EXISTS status text NOT NULL DEFAULT 'running';
ALTER TABLE cleanup_runs ADD COLUMN IF NOT EXISTS failed_builds integer NOT NULL DEFAULT 0;
ALTER TABLE cleanup_runs ADD COLUMN IF NOT EXISTS error text;
UPDATE cleanup_runs SET status = 'finished' WHERE finished_at IS NOT NULL AND status = 'running';

-- 清理批次实际删除/跳过/失败的构建快照；每组的明细在删除事务提交时同步写入，
-- 进程崩溃也不会出现"已删构建但批次显示 0 组"。
CREATE TABLE IF NOT EXISTS cleanup_run_items (
    id bigserial PRIMARY KEY,
    run_id bigint NOT NULL REFERENCES cleanup_runs(id) ON DELETE CASCADE,
    build_id bigint NOT NULL,
    build_name text NOT NULL,
    project text,
    log_count integer NOT NULL DEFAULT 0,
    expires_at timestamptz NOT NULL,
    outcome text NOT NULL DEFAULT 'deleted',
    error text
);

ALTER TABLE cleanup_run_items ADD COLUMN IF NOT EXISTS error text;

CREATE INDEX IF NOT EXISTS cleanup_run_items_run_idx ON cleanup_run_items (run_id);

-- 旧数据的合计以明细为准回填，保证同一页的合计与明细一致（幂等）。
UPDATE cleanup_runs r SET
    deleted_builds = c.deleted,
    deleted_logs = c.deleted_logs,
    skipped_locked = c.locked,
    skipped_preserved = c.preserved,
    failed_builds = c.failed
FROM (
    SELECT run_id,
           count(*) FILTER (WHERE outcome = 'deleted') AS deleted,
           COALESCE(sum(log_count) FILTER (WHERE outcome = 'deleted'), 0) AS deleted_logs,
           count(*) FILTER (WHERE outcome = 'locked') AS locked,
           count(*) FILTER (WHERE outcome = 'preserved') AS preserved,
           count(*) FILTER (WHERE outcome = 'failed') AS failed
      FROM cleanup_run_items GROUP BY run_id
) c
WHERE c.run_id = r.id
  AND (r.deleted_builds <> c.deleted
    OR r.deleted_logs <> c.deleted_logs
    OR r.skipped_locked <> c.locked
    OR r.skipped_preserved <> c.preserved
    OR r.failed_builds <> c.failed);

