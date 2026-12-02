-- Per-key concurrency limits enforced at claim time across every worker on a queue.
--
-- A task may carry a concurrency_key, and optionally a concurrency_limit. The queue can also carry
-- a limit per concurrency_key in pgtask.concurrency_limits. At claim time, the effective limit for
-- a task with a key is the smaller of the queue limit and the task's own limit (or whichever is
-- set). At most that many tasks with the same (queue_name, concurrency_key) are in state = 'running'
-- (leased) at once. Waiting, pending, and terminal tasks do not hold a slot.
--
-- A counter row in pgtask.concurrency_keys tracks the running count for each active
-- (queue_name, concurrency_key) pair. Locking that counter row in claim() serializes concurrent
-- claims for the same key across workers without blocking other keys or unkeyed tasks.

ALTER TABLE pgtask.tasks
    ADD COLUMN concurrency_key text CHECK (
        concurrency_key IS NULL
        OR (concurrency_key <> '' AND octet_length(concurrency_key) <= 255)
    ),
    ADD COLUMN concurrency_limit integer CHECK (
        concurrency_limit IS NULL OR concurrency_limit > 0
    ),
    ADD CONSTRAINT tasks_concurrency_limit_requires_key_check CHECK (
        concurrency_limit IS NULL OR concurrency_key IS NOT NULL
    );

CREATE INDEX IF NOT EXISTS tasks_running_concurrency_key_idx
    ON pgtask.tasks (queue_name, concurrency_key)
    WHERE state = 'running' AND concurrency_key IS NOT NULL;

CREATE TABLE pgtask.concurrency_limits (
    queue_name text NOT NULL REFERENCES pgtask.queues (name) ON DELETE CASCADE,
    concurrency_key text NOT NULL CHECK (
        concurrency_key <> '' AND octet_length(concurrency_key) <= 255
    ),
    max_concurrent integer NOT NULL CHECK (max_concurrent > 0),
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    PRIMARY KEY (queue_name, concurrency_key)
);

-- Lock table for serializing concurrent claims on the same (queue_name, concurrency_key).
-- Only claim() locks and updates rows here, always in sorted concurrency_key order, so it cannot
-- deadlock with task completion, failure, suspension, or recovery.
CREATE TABLE pgtask.concurrency_slots (
    queue_name text NOT NULL REFERENCES pgtask.queues (name) ON DELETE CASCADE,
    concurrency_key text NOT NULL CHECK (
        concurrency_key <> '' AND octet_length(concurrency_key) <= 255
    ),
    PRIMARY KEY (queue_name, concurrency_key)
);

CREATE VIEW pgtask.concurrency_limit_view WITH (security_barrier = true) AS
SELECT * FROM pgtask.concurrency_limits;

-- Notify the queue's ready shard when a keyed task leaves the running state so workers wake up to
-- claim tasks waiting on that concurrency key.
CREATE FUNCTION pgtask.notify_concurrency_slot_released()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
BEGIN
    IF OLD.state = 'running'
        AND OLD.concurrency_key IS NOT NULL
        AND (TG_OP = 'DELETE' OR NEW.state <> 'running')
    THEN
        PERFORM pg_notify(pgtask.ready_channel(OLD.queue_name), OLD.queue_name);
    END IF;
    RETURN COALESCE(NEW, OLD);
END;
$$;

CREATE TRIGGER tasks_notify_concurrency_slot_released
AFTER UPDATE OF state OR DELETE ON pgtask.tasks
FOR EACH ROW
EXECUTE FUNCTION pgtask.notify_concurrency_slot_released();

-- Queue-level per-key concurrency limit management.
CREATE FUNCTION pgtask.put_concurrency_limit(
    p_queue_name text,
    p_concurrency_key text,
    p_max_concurrent integer
)
RETURNS SETOF pgtask.concurrency_limits
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
BEGIN
    IF p_queue_name IS NULL OR p_queue_name = '' OR octet_length(p_queue_name) > 128
        OR p_queue_name !~ '^[A-Za-z0-9._:-]+$'
    THEN
        RAISE EXCEPTION 'invalid queue name' USING ERRCODE = '22023';
    END IF;
    IF p_concurrency_key IS NULL OR p_concurrency_key = '' OR octet_length(p_concurrency_key) > 255 THEN
        RAISE EXCEPTION 'invalid concurrency key' USING ERRCODE = '22023';
    END IF;
    IF p_max_concurrent IS NULL OR p_max_concurrent <= 0 THEN
        RAISE EXCEPTION 'max_concurrent must be positive' USING ERRCODE = '22023';
    END IF;

    INSERT INTO pgtask.queues (name)
    VALUES (p_queue_name)
    ON CONFLICT DO NOTHING;

    RETURN QUERY
    INSERT INTO pgtask.concurrency_limits (queue_name, concurrency_key, max_concurrent)
    VALUES (p_queue_name, p_concurrency_key, p_max_concurrent)
    ON CONFLICT (queue_name, concurrency_key) DO UPDATE
    SET max_concurrent = EXCLUDED.max_concurrent,
        updated_at = statement_timestamp()
    RETURNING concurrency_limits.*;

    PERFORM pg_notify(pgtask.ready_channel(p_queue_name), p_queue_name);
END;
$$;

CREATE FUNCTION pgtask.delete_concurrency_limit(
    p_queue_name text,
    p_concurrency_key text
)
RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
DECLARE
    deleted boolean;
BEGIN
    WITH removed AS (
        DELETE FROM pgtask.concurrency_limits
        WHERE queue_name = p_queue_name AND concurrency_key = p_concurrency_key
        RETURNING concurrency_key
    )
    SELECT EXISTS(SELECT 1 FROM removed) INTO deleted;

    IF deleted THEN
        PERFORM pg_notify(pgtask.ready_channel(p_queue_name), p_queue_name);
    END IF;
    RETURN deleted;
END;
$$;

-- Enqueue with optional concurrency_key and concurrency_limit. The 9-argument overload stays intact
-- for storage protocol 1 compatibility.
CREATE FUNCTION pgtask.enqueue(
    p_task_name text,
    p_payload jsonb,
    p_queue_name text,
    p_handler_version integer,
    p_run_at timestamptz,
    p_priority smallint,
    p_max_attempts integer,
    p_idempotency_key text,
    p_headers jsonb,
    p_concurrency_key text,
    p_concurrency_limit integer DEFAULT NULL
)
RETURNS TABLE(task_id uuid, created boolean)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
DECLARE
    candidate_id uuid := gen_random_uuid();
    reserved_id uuid;
BEGIN
    IF p_task_name IS NULL OR p_task_name = '' OR octet_length(p_task_name) > 255
        OR p_task_name !~ '^[A-Za-z0-9._:-]+$'
    THEN
        RAISE EXCEPTION 'invalid task name' USING ERRCODE = '22023';
    END IF;
    IF p_queue_name IS NULL OR p_queue_name = '' OR octet_length(p_queue_name) > 128
        OR p_queue_name !~ '^[A-Za-z0-9._:-]+$'
    THEN
        RAISE EXCEPTION 'invalid queue name' USING ERRCODE = '22023';
    END IF;
    IF p_handler_version IS NULL OR p_handler_version <= 0 THEN
        RAISE EXCEPTION 'handler version must be positive' USING ERRCODE = '22023';
    END IF;
    IF p_max_attempts IS NULL OR p_max_attempts <= 0 THEN
        RAISE EXCEPTION 'max attempts must be positive' USING ERRCODE = '22023';
    END IF;
    IF p_payload IS NULL THEN
        RAISE EXCEPTION 'payload must not be null' USING ERRCODE = '22023';
    END IF;
    IF p_headers IS NULL OR jsonb_typeof(p_headers) <> 'object' THEN
        RAISE EXCEPTION 'headers must be a JSON object' USING ERRCODE = '22023';
    END IF;
    IF p_concurrency_key IS NOT NULL AND (p_concurrency_key = '' OR octet_length(p_concurrency_key) > 255) THEN
        RAISE EXCEPTION 'invalid concurrency key' USING ERRCODE = '22023';
    END IF;
    IF p_concurrency_limit IS NOT NULL AND p_concurrency_limit <= 0 THEN
        RAISE EXCEPTION 'concurrency limit must be positive' USING ERRCODE = '22023';
    END IF;
    IF p_concurrency_limit IS NOT NULL AND p_concurrency_key IS NULL THEN
        RAISE EXCEPTION 'concurrency limit requires a concurrency key' USING ERRCODE = '22023';
    END IF;

    INSERT INTO pgtask.queues (name)
    VALUES (p_queue_name)
    ON CONFLICT DO NOTHING;

    IF p_idempotency_key IS NOT NULL THEN
        INSERT INTO pgtask.idempotency_keys (queue_name, idempotency_key, task_id)
        VALUES (p_queue_name, p_idempotency_key, candidate_id)
        ON CONFLICT (queue_name, idempotency_key) DO UPDATE
        SET task_id = EXCLUDED.task_id,
            created_at = statement_timestamp(),
            expires_at = NULL
        WHERE idempotency_keys.expires_at IS NOT NULL
            AND idempotency_keys.expires_at <= statement_timestamp()
        RETURNING idempotency_keys.task_id INTO reserved_id;

        IF reserved_id IS NULL THEN
            SELECT idempotency_keys.task_id
            INTO reserved_id
            FROM pgtask.idempotency_keys
            WHERE idempotency_keys.queue_name = p_queue_name
                AND idempotency_keys.idempotency_key = p_idempotency_key;
            RETURN QUERY SELECT reserved_id, false;
            RETURN;
        END IF;
    ELSE
        reserved_id := candidate_id;
    END IF;

    INSERT INTO pgtask.tasks (
        id,
        queue_name,
        task_name,
        handler_version,
        payload,
        headers,
        priority,
        run_at,
        max_attempts,
        idempotency_key,
        concurrency_key,
        concurrency_limit
    )
    VALUES (
        reserved_id,
        p_queue_name,
        p_task_name,
        p_handler_version,
        p_payload,
        p_headers,
        p_priority,
        COALESCE(p_run_at, statement_timestamp()),
        p_max_attempts,
        p_idempotency_key,
        p_concurrency_key,
        p_concurrency_limit
    );

    RETURN QUERY SELECT reserved_id, true;
END;
$$;

-- Forward enqueue_many to the 11-argument enqueue so batch items can carry concurrency_key and
-- concurrency_limit while remaining backward compatible when those fields are omitted.
CREATE OR REPLACE FUNCTION pgtask.enqueue_many(p_tasks jsonb)
RETURNS TABLE(request_index bigint, task_id uuid, created boolean)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
BEGIN
    IF p_tasks IS NULL OR jsonb_typeof(p_tasks) <> 'array' THEN
        RAISE EXCEPTION 'tasks must be a JSON array' USING ERRCODE = '22023';
    END IF;

    RETURN QUERY
    SELECT items.ordinality - 1, enqueued.task_id, enqueued.created
    FROM jsonb_array_elements(p_tasks) WITH ORDINALITY AS items(task, ordinality)
    CROSS JOIN LATERAL pgtask.enqueue(
        p_task_name => items.task->>'task_name',
        p_payload => items.task->'payload',
        p_queue_name => COALESCE(items.task->>'queue_name', 'default'),
        p_handler_version => COALESCE((items.task->>'handler_version')::integer, 1),
        p_run_at => (items.task->>'run_at')::timestamptz,
        p_priority => COALESCE((items.task->>'priority')::smallint, 0::smallint),
        p_max_attempts => COALESCE((items.task->>'max_attempts')::integer, 5),
        p_idempotency_key => items.task->>'idempotency_key',
        p_headers => COALESCE(items.task->'headers', '{}'::jsonb),
        p_concurrency_key => items.task->>'concurrency_key',
        p_concurrency_limit => (items.task->>'concurrency_limit')::integer
    ) AS enqueued
    ORDER BY items.ordinality;
END;
$$;

-- Spawn overload supporting concurrency_key and concurrency_limit. The 13-argument overload stays
-- intact for storage protocol 1 compatibility.
CREATE FUNCTION pgtask.spawn_task(
    p_parent_task_id uuid,
    p_parent_attempt integer,
    p_parent_lease_token uuid,
    p_step_name text,
    p_occurrence integer,
    p_task_name text,
    p_payload jsonb,
    p_queue_name text,
    p_handler_version integer,
    p_run_at timestamptz,
    p_priority smallint,
    p_max_attempts integer,
    p_headers jsonb,
    p_concurrency_key text,
    p_concurrency_limit integer DEFAULT NULL
)
RETURNS TABLE(task_id uuid, created boolean)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
DECLARE
    parent_handler_version integer;
    checkpoint_value jsonb;
    child_task_id uuid;
    child_created boolean;
    existing_parent uuid;
BEGIN
    SELECT tasks.handler_version
    INTO parent_handler_version
    FROM pgtask.tasks
    WHERE tasks.id = p_parent_task_id
        AND tasks.state = 'running'
        AND tasks.attempt = p_parent_attempt
        AND tasks.lease_token = p_parent_lease_token
    FOR UPDATE;

    IF NOT FOUND THEN
        RETURN;
    END IF;

    SELECT checkpoints.value
    INTO checkpoint_value
    FROM pgtask.checkpoints
    WHERE checkpoints.task_id = p_parent_task_id
        AND checkpoints.handler_version = parent_handler_version
        AND checkpoints.step_name = p_step_name
        AND checkpoints.occurrence = p_occurrence;

    IF FOUND THEN
        child_task_id = (checkpoint_value->>'task_id')::uuid;
        UPDATE pgtask.tasks
        SET parent_task_id = p_parent_task_id
        WHERE id = child_task_id AND parent_task_id IS NULL;
        SELECT parent_task_id INTO existing_parent FROM pgtask.tasks WHERE id = child_task_id;
        IF existing_parent IS DISTINCT FROM p_parent_task_id THEN
            RAISE EXCEPTION 'spawn checkpoint does not reference a child of this task' USING ERRCODE = '23514';
        END IF;
        RETURN QUERY SELECT child_task_id, false;
        RETURN;
    END IF;

    SELECT enqueued.task_id, enqueued.created
    INTO child_task_id, child_created
    FROM pgtask.enqueue(
        p_task_name => p_task_name,
        p_payload => p_payload,
        p_queue_name => p_queue_name,
        p_handler_version => p_handler_version,
        p_run_at => p_run_at,
        p_priority => p_priority,
        p_max_attempts => p_max_attempts,
        p_idempotency_key => format(
            'pgtask:spawn:%s:%s:%s:%s',
            p_parent_task_id,
            parent_handler_version,
            p_step_name,
            p_occurrence
        ),
        p_headers => p_headers,
        p_concurrency_key => p_concurrency_key,
        p_concurrency_limit => p_concurrency_limit
    ) AS enqueued;

    IF EXISTS (
        WITH RECURSIVE ancestors AS (
            SELECT tasks.id, tasks.parent_task_id
            FROM pgtask.tasks
            WHERE tasks.id = p_parent_task_id
            UNION ALL
            SELECT tasks.id, tasks.parent_task_id
            FROM pgtask.tasks
            JOIN ancestors ON tasks.id = ancestors.parent_task_id
        )
        SELECT 1 FROM ancestors WHERE ancestors.id = child_task_id
    ) THEN
        RAISE EXCEPTION 'spawning this task would create an ownership cycle' USING ERRCODE = '23514';
    END IF;

    UPDATE pgtask.tasks
    SET parent_task_id = p_parent_task_id
    WHERE id = child_task_id AND parent_task_id IS NULL;
    SELECT parent_task_id INTO existing_parent FROM pgtask.tasks WHERE id = child_task_id;
    IF existing_parent IS DISTINCT FROM p_parent_task_id THEN
        RAISE EXCEPTION 'spawned task already belongs to another parent' USING ERRCODE = '23514';
    END IF;

    INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
    VALUES (
        p_parent_task_id,
        parent_handler_version,
        p_step_name,
        p_occurrence,
        jsonb_build_object('task_id', child_task_id)
    );
    RETURN QUERY SELECT child_task_id, child_created;
END;
$$;

-- Enforce per-key concurrency limits at claim time.
--
-- For queues with pending keyed tasks, claim() inserts any missing counter rows into
-- pgtask.concurrency_slots and locks all slot rows for keys with due pending tasks in
-- deterministic concurrency_key order. That serializes concurrent workers claiming the same key
-- without deadlocking across multiple keys. Unkeyed queues take the single-statement fast path and
-- never touch concurrency_slots.
CREATE OR REPLACE FUNCTION pgtask.claim(
    p_queue_name text,
    p_worker_id uuid,
    p_task_names text[],
    p_handler_versions integer[],
    p_limit integer,
    p_lease_milliseconds bigint
)
RETURNS SETOF pgtask.tasks
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
DECLARE
    v_starvation_timeout_seconds bigint;
    v_claimed_ids uuid[] := ARRAY[]::uuid[];
    v_claimed_orders integer[] := ARRAY[]::integer[];
    v_claimed_retry_kinds text[] := ARRAY[]::text[];
    v_claimed_retry_base bigint[] := ARRAY[]::bigint[];
    v_claimed_retry_factors integer[] := ARRAY[]::integer[];
    v_claimed_retry_max bigint[] := ARRAY[]::bigint[];
    v_candidate record;
    v_effective_limit integer;
    v_running integer;
    v_remaining integer;
    v_has_starved boolean := false;
    v_starved_id uuid;
    v_locked_keys text[] := ARRAY[]::text[];
    v_key_counts jsonb := '{}'::jsonb;
    v_key_pos integer;
BEGIN
    IF p_limit IS NULL OR p_limit <= 0 THEN
        RETURN;
    END IF;

    SELECT queues.starvation_timeout_seconds
    INTO v_starvation_timeout_seconds
    FROM pgtask.queues
    WHERE queues.name = p_queue_name AND queues.paused_at IS NULL;

    IF NOT FOUND THEN
        RETURN;
    END IF;

    -- Fast path: if there are no pending keyed tasks for this queue, run the single-statement SQL
    -- claim without touching concurrency_slots at all.
    IF NOT EXISTS (
        SELECT 1
        FROM pgtask.tasks
        WHERE tasks.queue_name = p_queue_name
            AND tasks.state = 'pending'
            AND tasks.concurrency_key IS NOT NULL
    ) THEN
        RETURN QUERY
        WITH starved AS MATERIALIZED (
            SELECT
                tasks.id,
                handler_policies.retry_kind,
                handler_policies.retry_base_delay_milliseconds,
                handler_policies.retry_factor,
                handler_policies.retry_max_delay_milliseconds,
                0 AS claim_order
            FROM pgtask.tasks
            LEFT JOIN pgtask.handler_policies
                ON handler_policies.queue_name = tasks.queue_name
                AND handler_policies.task_name = tasks.task_name
                AND handler_policies.handler_version = tasks.handler_version
            WHERE tasks.queue_name = p_queue_name
                AND tasks.state = 'pending'
                AND tasks.run_at <= statement_timestamp()
                    - (v_starvation_timeout_seconds * interval '1 second')
                AND COALESCE(tasks.failed_attempts, (
                    SELECT count(*)::integer FROM pgtask.attempts AS history
                    WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost')
                )) < tasks.max_attempts
                AND EXISTS (
                    SELECT 1
                    FROM unnest(p_task_names, p_handler_versions) AS handlers(task_name, handler_version)
                    WHERE handlers.task_name = tasks.task_name
                        AND handlers.handler_version = tasks.handler_version
                )
            ORDER BY tasks.run_at, tasks.id
            FOR NO KEY UPDATE OF tasks SKIP LOCKED
            LIMIT 1
        ),
        priority_candidates AS MATERIALIZED (
            SELECT
                tasks.id,
                handler_policies.retry_kind,
                handler_policies.retry_base_delay_milliseconds,
                handler_policies.retry_factor,
                handler_policies.retry_max_delay_milliseconds,
                1 AS claim_order
            FROM pgtask.tasks
            LEFT JOIN pgtask.handler_policies
                ON handler_policies.queue_name = tasks.queue_name
                AND handler_policies.task_name = tasks.task_name
                AND handler_policies.handler_version = tasks.handler_version
            WHERE tasks.queue_name = p_queue_name
                AND tasks.state = 'pending'
                AND tasks.run_at <= statement_timestamp()
                AND COALESCE(tasks.failed_attempts, (
                    SELECT count(*)::integer FROM pgtask.attempts AS history
                    WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost')
                )) < tasks.max_attempts
                AND NOT EXISTS (SELECT 1 FROM starved WHERE starved.id = tasks.id)
                AND EXISTS (
                    SELECT 1
                    FROM unnest(p_task_names, p_handler_versions) AS handlers(task_name, handler_version)
                    WHERE handlers.task_name = tasks.task_name
                        AND handlers.handler_version = tasks.handler_version
                )
            ORDER BY tasks.priority DESC, tasks.run_at, tasks.id
            FOR NO KEY UPDATE OF tasks SKIP LOCKED
            LIMIT GREATEST(p_limit - (SELECT count(*)::integer FROM starved), 0)
        ),
        candidates AS MATERIALIZED (
            SELECT * FROM starved
            UNION ALL
            SELECT * FROM priority_candidates
        ),
        claimed AS (
            UPDATE pgtask.tasks AS tasks
            SET state = 'running',
                failed_attempts = COALESCE(tasks.failed_attempts, (
                    SELECT count(*)::integer FROM pgtask.attempts AS history
                    WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost')
                )),
                attempt = tasks.attempt + 1,
                lease_token = gen_random_uuid(),
                lease_owner = p_worker_id,
                lease_expires_at = statement_timestamp() + (p_lease_milliseconds * interval '1 millisecond'),
                updated_at = statement_timestamp(),
                retry_kind = COALESCE(tasks.retry_kind, candidates.retry_kind),
                retry_base_delay_milliseconds = COALESCE(
                    tasks.retry_base_delay_milliseconds,
                    candidates.retry_base_delay_milliseconds
                ),
                retry_factor = COALESCE(tasks.retry_factor, candidates.retry_factor),
                retry_max_delay_milliseconds = COALESCE(
                    tasks.retry_max_delay_milliseconds,
                    candidates.retry_max_delay_milliseconds
                )
            FROM candidates
            WHERE tasks.id = candidates.id
            RETURNING tasks.*
        ),
        inserted_attempts AS (
            INSERT INTO pgtask.attempts (task_id, attempt, lease_token, worker_id)
            SELECT id, attempt, lease_token, lease_owner
            FROM claimed
        )
        SELECT claimed.*
        FROM claimed
        JOIN candidates ON candidates.id = claimed.id
        ORDER BY candidates.claim_order, claimed.priority DESC, claimed.run_at, claimed.id;
        RETURN;
    END IF;

    -- Keyed path: ensure slot rows exist for keys with currently pending due tasks and lock them
    -- in deterministic key order to prevent deadlocks between concurrent workers claiming multiple
    -- keys in the same batch. Only claim() ever locks concurrency_slots, so it cannot deadlock with
    -- completions, failures, suspensions, or recovery.
    INSERT INTO pgtask.concurrency_slots (queue_name, concurrency_key)
    SELECT p_queue_name, keys.concurrency_key
    FROM (
        SELECT DISTINCT tasks.concurrency_key
        FROM pgtask.tasks
        WHERE tasks.queue_name = p_queue_name
            AND tasks.state = 'pending'
            AND tasks.run_at <= statement_timestamp()
            AND tasks.concurrency_key IS NOT NULL
        ORDER BY tasks.concurrency_key
    ) AS keys
    ON CONFLICT (queue_name, concurrency_key) DO NOTHING;

    SELECT COALESCE(array_agg(locked.concurrency_key ORDER BY locked.concurrency_key), ARRAY[]::text[])
    INTO v_locked_keys
    FROM (
        SELECT concurrency_slots.concurrency_key
        FROM pgtask.concurrency_slots
        WHERE concurrency_slots.queue_name = p_queue_name
            AND concurrency_slots.concurrency_key IN (
                SELECT DISTINCT tasks.concurrency_key
                FROM pgtask.tasks
                WHERE tasks.queue_name = p_queue_name
                    AND tasks.state = 'pending'
                    AND tasks.run_at <= statement_timestamp()
                    AND tasks.concurrency_key IS NOT NULL
            )
        ORDER BY concurrency_slots.concurrency_key
        FOR UPDATE
    ) AS locked;

    -- Snapshot live running counts for all locked keys in one indexed query while holding the
    -- slot locks. Any other claimer for the same key blocks on the slot lock above until this
    -- transaction commits its UPDATE to state = 'running'.
    SELECT COALESCE(jsonb_object_agg(counts.concurrency_key, counts.running_count), '{}'::jsonb)
    INTO v_key_counts
    FROM (
        SELECT running.concurrency_key, count(*)::integer AS running_count
        FROM pgtask.tasks AS running
        WHERE running.queue_name = p_queue_name
            AND running.state = 'running'
            AND running.concurrency_key = ANY(v_locked_keys)
        GROUP BY running.concurrency_key
    ) AS counts;

    v_remaining := p_limit;

    -- 1. At most one starved task that has an available concurrency slot.
    FOR v_candidate IN
        SELECT
            tasks.id,
            tasks.concurrency_key,
            tasks.concurrency_limit,
            concurrency_limits.max_concurrent AS queue_limit,
            handler_policies.retry_kind,
            handler_policies.retry_base_delay_milliseconds,
            handler_policies.retry_factor,
            handler_policies.retry_max_delay_milliseconds
        FROM pgtask.tasks
        LEFT JOIN pgtask.concurrency_limits
            ON concurrency_limits.queue_name = tasks.queue_name
            AND concurrency_limits.concurrency_key = tasks.concurrency_key
        LEFT JOIN pgtask.handler_policies
            ON handler_policies.queue_name = tasks.queue_name
            AND handler_policies.task_name = tasks.task_name
            AND handler_policies.handler_version = tasks.handler_version
        WHERE tasks.queue_name = p_queue_name
            AND tasks.state = 'pending'
            AND tasks.run_at <= statement_timestamp()
                - (v_starvation_timeout_seconds * interval '1 second')
            AND COALESCE(tasks.failed_attempts, (
                SELECT count(*)::integer FROM pgtask.attempts AS history
                WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost')
            )) < tasks.max_attempts
            AND EXISTS (
                SELECT 1
                FROM unnest(p_task_names, p_handler_versions) AS handlers(task_name, handler_version)
                WHERE handlers.task_name = tasks.task_name
                    AND handlers.handler_version = tasks.handler_version
            )
            AND (
                tasks.concurrency_key IS NULL
                OR LEAST(tasks.concurrency_limit, concurrency_limits.max_concurrent) IS NULL
                OR (
                    tasks.concurrency_key = ANY(v_locked_keys)
                    AND COALESCE((v_key_counts ->> tasks.concurrency_key)::integer, 0)
                        < LEAST(tasks.concurrency_limit, concurrency_limits.max_concurrent)
                )
            )
        ORDER BY tasks.run_at, tasks.id
        FOR NO KEY UPDATE OF tasks SKIP LOCKED
        LIMIT 1
    LOOP
        v_starved_id := v_candidate.id;
        v_has_starved := true;
        v_claimed_ids := array_append(v_claimed_ids, v_candidate.id);
        v_claimed_orders := array_append(v_claimed_orders, 0);
        v_claimed_retry_kinds := array_append(v_claimed_retry_kinds, v_candidate.retry_kind);
        v_claimed_retry_base := array_append(v_claimed_retry_base, v_candidate.retry_base_delay_milliseconds);
        v_claimed_retry_factors := array_append(v_claimed_retry_factors, v_candidate.retry_factor);
        v_claimed_retry_max := array_append(v_claimed_retry_max, v_candidate.retry_max_delay_milliseconds);
        v_remaining := v_remaining - 1;

        IF v_candidate.concurrency_key IS NOT NULL THEN
            v_running := COALESCE((v_key_counts ->> v_candidate.concurrency_key)::integer, 0) + 1;
            v_key_counts := jsonb_set(v_key_counts, ARRAY[v_candidate.concurrency_key], to_jsonb(v_running), true);
        END IF;
    END LOOP;

    -- 2. Priority candidates, respecting per-key limits dynamically as each task is picked.
    IF v_remaining > 0 THEN
        FOR v_candidate IN
            SELECT
                tasks.id,
                tasks.concurrency_key,
                tasks.concurrency_limit,
                concurrency_limits.max_concurrent AS queue_limit,
                handler_policies.retry_kind,
                handler_policies.retry_base_delay_milliseconds,
                handler_policies.retry_factor,
                handler_policies.retry_max_delay_milliseconds
            FROM pgtask.tasks
            LEFT JOIN pgtask.concurrency_limits
                ON concurrency_limits.queue_name = tasks.queue_name
                AND concurrency_limits.concurrency_key = tasks.concurrency_key
            LEFT JOIN pgtask.handler_policies
                ON handler_policies.queue_name = tasks.queue_name
                AND handler_policies.task_name = tasks.task_name
                AND handler_policies.handler_version = tasks.handler_version
            WHERE tasks.queue_name = p_queue_name
                AND tasks.state = 'pending'
                AND tasks.run_at <= statement_timestamp()
                AND COALESCE(tasks.failed_attempts, (
                    SELECT count(*)::integer FROM pgtask.attempts AS history
                    WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost')
                )) < tasks.max_attempts
                AND (NOT v_has_starved OR tasks.id <> v_starved_id)
                AND EXISTS (
                    SELECT 1
                    FROM unnest(p_task_names, p_handler_versions) AS handlers(task_name, handler_version)
                    WHERE handlers.task_name = tasks.task_name
                        AND handlers.handler_version = tasks.handler_version
                )
                AND (
                    tasks.concurrency_key IS NULL
                    OR LEAST(tasks.concurrency_limit, concurrency_limits.max_concurrent) IS NULL
                    OR (
                        tasks.concurrency_key = ANY(v_locked_keys)
                        AND COALESCE((v_key_counts ->> tasks.concurrency_key)::integer, 0)
                            < LEAST(tasks.concurrency_limit, concurrency_limits.max_concurrent)
                    )
                )
            ORDER BY tasks.priority DESC, tasks.run_at, tasks.id
            FOR NO KEY UPDATE OF tasks SKIP LOCKED
        LOOP
            IF v_candidate.concurrency_key IS NOT NULL THEN
                v_effective_limit := LEAST(v_candidate.concurrency_limit, v_candidate.queue_limit);
                IF v_effective_limit IS NOT NULL THEN
                    v_key_pos := array_position(v_locked_keys, v_candidate.concurrency_key);
                    IF v_key_pos IS NULL THEN
                        CONTINUE;
                    END IF;
                    v_running := COALESCE((v_key_counts ->> v_candidate.concurrency_key)::integer, 0);
                    IF v_running >= v_effective_limit THEN
                        CONTINUE;
                    END IF;
                    v_key_counts := jsonb_set(
                        v_key_counts,
                        ARRAY[v_candidate.concurrency_key],
                        to_jsonb(v_running + 1),
                        true
                    );
                END IF;
            END IF;

            v_claimed_ids := array_append(v_claimed_ids, v_candidate.id);
            v_claimed_orders := array_append(v_claimed_orders, 1);
            v_claimed_retry_kinds := array_append(v_claimed_retry_kinds, v_candidate.retry_kind);
            v_claimed_retry_base := array_append(v_claimed_retry_base, v_candidate.retry_base_delay_milliseconds);
            v_claimed_retry_factors := array_append(v_claimed_retry_factors, v_candidate.retry_factor);
            v_claimed_retry_max := array_append(v_claimed_retry_max, v_candidate.retry_max_delay_milliseconds);
            v_remaining := v_remaining - 1;
            EXIT WHEN v_remaining = 0;
        END LOOP;
    END IF;

    IF cardinality(v_claimed_ids) = 0 THEN
        RETURN;
    END IF;

    RETURN QUERY
    WITH candidates AS MATERIALIZED (
        SELECT
            items.id,
            items.claim_order,
            items.retry_kind,
            items.retry_base_delay_milliseconds,
            items.retry_factor,
            items.retry_max_delay_milliseconds
        FROM unnest(
            v_claimed_ids,
            v_claimed_orders,
            v_claimed_retry_kinds,
            v_claimed_retry_base,
            v_claimed_retry_factors,
            v_claimed_retry_max
        ) AS items(
            id,
            claim_order,
            retry_kind,
            retry_base_delay_milliseconds,
            retry_factor,
            retry_max_delay_milliseconds
        )
    ),
    claimed AS (
        UPDATE pgtask.tasks AS tasks
        SET state = 'running',
            failed_attempts = COALESCE(tasks.failed_attempts, (
                SELECT count(*)::integer FROM pgtask.attempts AS history
                WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost')
            )),
            attempt = tasks.attempt + 1,
            lease_token = gen_random_uuid(),
            lease_owner = p_worker_id,
            lease_expires_at = statement_timestamp() + (p_lease_milliseconds * interval '1 millisecond'),
            updated_at = statement_timestamp(),
            retry_kind = COALESCE(tasks.retry_kind, candidates.retry_kind),
            retry_base_delay_milliseconds = COALESCE(
                tasks.retry_base_delay_milliseconds,
                candidates.retry_base_delay_milliseconds
            ),
            retry_factor = COALESCE(tasks.retry_factor, candidates.retry_factor),
            retry_max_delay_milliseconds = COALESCE(
                tasks.retry_max_delay_milliseconds,
                candidates.retry_max_delay_milliseconds
            )
        FROM candidates
        WHERE tasks.id = candidates.id
        RETURNING tasks.*
    ),
    inserted_attempts AS (
        INSERT INTO pgtask.attempts (task_id, attempt, lease_token, worker_id)
        SELECT id, attempt, lease_token, lease_owner
        FROM claimed
    )
    SELECT claimed.*
    FROM claimed
    JOIN candidates ON candidates.id = claimed.id
    ORDER BY candidates.claim_order, claimed.priority DESC, claimed.run_at, claimed.id;
END;
$$;

-- Exclude tasks whose concurrency key is currently at its limit from next_task_delay_milliseconds,
-- so idle workers do not spin on throttled tasks; releasing a slot notifies the ready shard.
CREATE OR REPLACE FUNCTION pgtask.next_task_delay_milliseconds(
    p_queue_name text,
    p_task_names text[],
    p_handler_versions integer[]
)
RETURNS bigint
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
    SELECT GREATEST(
        0,
        ceil(EXTRACT(epoch FROM (min(tasks.run_at) - statement_timestamp())) * 1000)::bigint
    )
    FROM pgtask.tasks
    LEFT JOIN pgtask.concurrency_limits
        ON concurrency_limits.queue_name = tasks.queue_name
        AND concurrency_limits.concurrency_key = tasks.concurrency_key
    WHERE tasks.queue_name = p_queue_name
        AND tasks.state = 'pending'
        AND COALESCE(tasks.failed_attempts, (
            SELECT count(*)::integer FROM pgtask.attempts AS history
            WHERE history.task_id = tasks.id AND history.state IN ('failed', 'lost')
        )) < tasks.max_attempts
        AND EXISTS (
            SELECT 1
            FROM pgtask.queues
            WHERE queues.name = tasks.queue_name AND queues.paused_at IS NULL
        )
        AND EXISTS (
            SELECT 1
            FROM unnest(p_task_names, p_handler_versions) AS handlers(task_name, handler_version)
            WHERE handlers.task_name = tasks.task_name
                AND handlers.handler_version = tasks.handler_version
        )
        AND (
            tasks.concurrency_key IS NULL
            OR LEAST(tasks.concurrency_limit, concurrency_limits.max_concurrent) IS NULL
            OR (
                SELECT count(*)::integer
                FROM pgtask.tasks AS running
                WHERE running.queue_name = tasks.queue_name
                    AND running.state = 'running'
                    AND running.concurrency_key = tasks.concurrency_key
            ) < LEAST(tasks.concurrency_limit, concurrency_limits.max_concurrent)
        )
    HAVING min(tasks.run_at) IS NOT NULL;
$$;

REVOKE ALL ON TABLE pgtask.concurrency_limits FROM PUBLIC;
REVOKE ALL ON TABLE pgtask.concurrency_slots FROM PUBLIC;
REVOKE ALL ON TABLE pgtask.concurrency_limit_view FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtask.notify_concurrency_slot_released() FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtask.put_concurrency_limit(text, text, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtask.delete_concurrency_limit(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtask.enqueue(text, jsonb, text, integer, timestamptz, smallint, integer, text, jsonb, text, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtask.spawn_task(uuid, integer, uuid, text, integer, text, jsonb, text, integer, timestamptz, smallint, integer, jsonb, text, integer) FROM PUBLIC;

-- Grant the new objects to existing roles and extend pgtask.configure_grants.
DO $$
DECLARE
    definition text;
    rewritten text;
    target regrole;
BEGIN
    FOR target IN
        SELECT privileges.grantee::regrole
        FROM pg_proc
        CROSS JOIN LATERAL aclexplode(pg_proc.proacl) AS privileges
        WHERE pg_proc.oid = 'pgtask.enqueue(text, jsonb, text, integer, timestamptz, smallint, integer, text, jsonb)'::regprocedure
            AND privileges.privilege_type = 'EXECUTE'
    LOOP
        EXECUTE format(
            'GRANT EXECUTE ON FUNCTION pgtask.enqueue(text, jsonb, text, integer, timestamptz, smallint, integer, text, jsonb, text, integer) TO %s',
            target
        );
    END LOOP;

    FOR target IN
        SELECT privileges.grantee::regrole
        FROM pg_proc
        CROSS JOIN LATERAL aclexplode(pg_proc.proacl) AS privileges
        WHERE pg_proc.oid = 'pgtask.spawn_task(uuid, integer, uuid, text, integer, text, jsonb, text, integer, timestamptz, smallint, integer, jsonb)'::regprocedure
            AND privileges.privilege_type = 'EXECUTE'
    LOOP
        EXECUTE format(
            'GRANT EXECUTE ON FUNCTION pgtask.spawn_task(uuid, integer, uuid, text, integer, text, jsonb, text, integer, timestamptz, smallint, integer, jsonb, text, integer) TO %s',
            target
        );
    END LOOP;

    FOR target IN
        SELECT privileges.grantee::regrole
        FROM pg_proc
        CROSS JOIN LATERAL aclexplode(pg_proc.proacl) AS privileges
        WHERE pg_proc.oid = 'pgtask.put_queue(text, bigint, bigint, bigint, bigint)'::regprocedure
            AND privileges.privilege_type = 'EXECUTE'
    LOOP
        EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.put_concurrency_limit(text, text, integer) TO %s', target);
        EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.delete_concurrency_limit(text, text) TO %s', target);
    END LOOP;

    FOR target IN
        SELECT privileges.grantee::regrole
        FROM pg_class
        JOIN pg_namespace ON pg_namespace.oid = pg_class.relnamespace
        CROSS JOIN LATERAL aclexplode(pg_class.relacl) AS privileges
        WHERE pg_namespace.nspname = 'pgtask'
            AND pg_class.relname = 'handler_policy_view'
            AND privileges.privilege_type = 'SELECT'
    LOOP
        EXECUTE format('GRANT SELECT ON pgtask.concurrency_limit_view TO %s', target);
    END LOOP;

    definition := pg_get_functiondef('pgtask.configure_grants(regrole, regrole, regrole, regrole, regrole)'::regprocedure);
    rewritten := replace(
        definition,
        'pgtask.administrator_audit_view, pgtask.handler_policy_view',
        'pgtask.administrator_audit_view, pgtask.handler_policy_view, pgtask.concurrency_limit_view'
    );
    rewritten := replace(
        rewritten,
        E'    EXECUTE format(\n        ''GRANT EXECUTE ON FUNCTION pgtask.enqueue(text, jsonb, text, integer, timestamptz, smallint, integer, text, jsonb) TO %s'',\n        p_producer\n    );\n',
        E'    EXECUTE format(\n        ''GRANT EXECUTE ON FUNCTION pgtask.enqueue(text, jsonb, text, integer, timestamptz, smallint, integer, text, jsonb) TO %s'',\n        p_producer\n    );\n'
        || E'    EXECUTE format(\n        ''GRANT EXECUTE ON FUNCTION pgtask.enqueue(text, jsonb, text, integer, timestamptz, smallint, integer, text, jsonb, text, integer) TO %s'',\n        p_producer\n    );\n'
    );
    rewritten := replace(
        rewritten,
        E'    EXECUTE format(\n        ''GRANT EXECUTE ON FUNCTION pgtask.spawn_task(uuid, integer, uuid, text, integer, text, jsonb, text, integer, timestamptz, smallint, integer, jsonb) TO %s'',\n        p_worker\n    );\n',
        E'    EXECUTE format(\n        ''GRANT EXECUTE ON FUNCTION pgtask.spawn_task(uuid, integer, uuid, text, integer, text, jsonb, text, integer, timestamptz, smallint, integer, jsonb) TO %s'',\n        p_worker\n    );\n'
        || E'    EXECUTE format(\n        ''GRANT EXECUTE ON FUNCTION pgtask.spawn_task(uuid, integer, uuid, text, integer, text, jsonb, text, integer, timestamptz, smallint, integer, jsonb, text, integer) TO %s'',\n        p_worker\n    );\n'
    );
    rewritten := replace(
        rewritten,
        E'    EXECUTE format(\n        ''GRANT EXECUTE ON FUNCTION pgtask.put_queue(text, bigint, bigint, bigint, bigint) TO %s'',\n        p_administrator\n    );\n',
        E'    EXECUTE format(\n        ''GRANT EXECUTE ON FUNCTION pgtask.put_queue(text, bigint, bigint, bigint, bigint) TO %s'',\n        p_administrator\n    );\n'
        || E'    EXECUTE format(\n        ''GRANT EXECUTE ON FUNCTION pgtask.put_concurrency_limit(text, text, integer) TO %s'',\n        p_administrator\n    );\n'
        || E'    EXECUTE format(\n        ''GRANT EXECUTE ON FUNCTION pgtask.delete_concurrency_limit(text, text) TO %s'',\n        p_administrator\n    );\n'
    );
    IF rewritten NOT LIKE '%concurrency_limit_view%'
        OR rewritten NOT LIKE '%enqueue(text, jsonb, text, integer, timestamptz, smallint, integer, text, jsonb, text, integer)%'
        OR rewritten NOT LIKE '%spawn_task(uuid, integer, uuid, text, integer, text, jsonb, text, integer, timestamptz, smallint, integer, jsonb, text, integer)%'
        OR rewritten NOT LIKE '%put_concurrency_limit(text, text, integer)%'
        OR rewritten NOT LIKE '%delete_concurrency_limit(text, text)%'
    THEN
        RAISE EXCEPTION 'could not extend pgtask.configure_grants';
    END IF;
    EXECUTE rewritten;
END;
$$;
