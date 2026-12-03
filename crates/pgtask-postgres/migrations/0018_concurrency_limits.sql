-- Per-key concurrency limits enforced at claim time across every worker on a queue.
--
-- A task may carry a concurrency_key, and optionally a concurrency_limit. The queue can also carry
-- a limit per concurrency_key in pgtask.concurrency_limits. At claim time, the effective limit for
-- a task with a key is the smaller of the queue limit and the task's own limit (or whichever is
-- set). At most that many tasks with the same (queue_name, concurrency_key) are in state = 'running'
-- (leased) at once. Waiting, pending, and terminal tasks do not hold a slot.
--
-- Concurrent claims and queue-limit updates serialize per (queue_name, concurrency_key) using
-- transaction-scoped advisory locks. That leaves no counter table to bloat on high-cardinality
-- keys, never blocks unrelated keys, and never deadlocks across workers.
--
-- On a large tasks table, building the two partial indexes below blocks writes while they run. To
-- avoid that, create the same indexes with CREATE INDEX CONCURRENTLY before upgrading; IF NOT
-- EXISTS then skips them here.

ALTER TABLE pgtask.tasks
    ADD COLUMN concurrency_key text,
    ADD COLUMN concurrency_limit integer,
    ADD CONSTRAINT tasks_concurrency_key_check CHECK (
        concurrency_key IS NULL
        OR (concurrency_key <> '' AND octet_length(concurrency_key) <= 255)
    ) NOT VALID,
    ADD CONSTRAINT tasks_concurrency_limit_check CHECK (
        concurrency_limit IS NULL OR concurrency_limit > 0
    ) NOT VALID,
    ADD CONSTRAINT tasks_concurrency_limit_requires_key_check CHECK (
        concurrency_limit IS NULL OR concurrency_key IS NOT NULL
    ) NOT VALID;

CREATE INDEX IF NOT EXISTS tasks_running_concurrency_key_idx
    ON pgtask.tasks (queue_name, concurrency_key)
    WHERE state = 'running' AND concurrency_key IS NOT NULL;

CREATE INDEX IF NOT EXISTS tasks_pending_concurrency_key_idx
    ON pgtask.tasks (queue_name, run_at)
    WHERE state = 'pending' AND concurrency_key IS NOT NULL;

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

-- Queue-level per-key concurrency limit management. Both functions acquire the same per-key
-- advisory lock as claim(), so a policy change serializes cleanly with concurrent admissions.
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

    PERFORM pg_advisory_xact_lock(
        hashtextextended('pgtask.concurrency.' || p_queue_name || ':' || p_concurrency_key, 0)
    );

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
    IF p_queue_name IS NULL OR p_concurrency_key IS NULL THEN
        RETURN false;
    END IF;

    PERFORM pg_advisory_xact_lock(
        hashtextextended('pgtask.concurrency.' || p_queue_name || ':' || p_concurrency_key, 0)
    );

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

-- Forward enqueue_many(jsonb) to the 11-argument enqueue, and expose a distinct
-- enqueue_many_keyed(jsonb) entry point so clients with keyed batches fail loudly on pre-0018
-- schemas instead of silently dropping concurrency fields.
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

CREATE FUNCTION pgtask.enqueue_many_keyed(p_tasks jsonb)
RETURNS TABLE(request_index bigint, task_id uuid, created boolean)
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
    SELECT request_index, task_id, created
    FROM pgtask.enqueue_many(p_tasks);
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
-- Unkeyed queues stay on the single-statement fast path (which restricts both CTEs to
-- concurrency_key IS NULL so a keyed task committed between the probe and the CTE is never
-- claimed unchecked).
--
-- When due pending keyed tasks exist:
-- - Keyed claims require READ COMMITTED so each statement after acquiring a per-key advisory lock
--   observes a fresh snapshot of running tasks and concurrency_limits.
-- - Every candidate with concurrency_key IS NOT NULL (whether or not it carries its own
--   concurrency_limit) acquires pg_try_advisory_xact_lock on (queue_name, concurrency_key),
--   rereads the queue limit and running count under that lock, and increments the in-transaction
--   running count when claimed. That prevents mixed key-only and key-limited tasks from
--   undercounting each other and keeps policy changes synchronized with admissions.
-- - Both candidate queries pre-filter keys whose current running count already meets the queue
--   limit so saturated prefixes are skipped in SQL without locking every blocked row.
-- - When a claim holds a key's advisory lock and claims fewer than all pending tasks of that key,
--   other workers may have skipped that key due to lock contention; we do not notify from the
--   loser while the holder is still active, instead the holder notifies the ready shard on commit
--   whenever it claimed keyed tasks while another eligible keyed task remains claimable.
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
    v_queue_limit integer;
    v_effective_limit integer;
    v_running integer;
    v_remaining integer;
    v_has_starved boolean := false;
    v_starved_id uuid;
    v_key_counts jsonb := '{}'::jsonb;
    v_key_queue_limits jsonb := '{}'::jsonb;
    v_skipped_keys text[] := ARRAY[]::text[];
    v_lock_key bigint;
    v_claimed_keyed boolean := false;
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

    -- Fast path: if there are no due pending keyed tasks for this queue, run the single-statement
    -- SQL claim restricted to unkeyed tasks so a concurrent keyed enqueue cannot slip in unchecked.
    IF NOT EXISTS (
        SELECT 1
        FROM pgtask.tasks
        WHERE tasks.queue_name = p_queue_name
            AND tasks.state = 'pending'
            AND tasks.run_at <= statement_timestamp()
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
                AND tasks.concurrency_key IS NULL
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
                AND tasks.concurrency_key IS NULL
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

    -- Advisory-lock counting relies on fresh statement snapshots after lock acquisition, which
    -- REPEATABLE READ and SERIALIZABLE transactions freeze at transaction start.
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'pgtask.claim with concurrency keys requires READ COMMITTED isolation'
            USING ERRCODE = '0A000';
    END IF;

    v_remaining := p_limit;

    -- 1. At most one starved task that has an available concurrency slot.
    FOR v_candidate IN
        WITH running_by_key AS MATERIALIZED (
            SELECT running.concurrency_key, count(*)::integer AS running_count
            FROM pgtask.tasks AS running
            WHERE running.queue_name = p_queue_name
                AND running.state = 'running'
                AND running.concurrency_key IS NOT NULL
            GROUP BY running.concurrency_key
        )
        SELECT
            tasks.id,
            tasks.concurrency_key,
            tasks.concurrency_limit,
            handler_policies.retry_kind,
            handler_policies.retry_base_delay_milliseconds,
            handler_policies.retry_factor,
            handler_policies.retry_max_delay_milliseconds
        FROM pgtask.tasks
        LEFT JOIN pgtask.concurrency_limits
            ON concurrency_limits.queue_name = tasks.queue_name
            AND concurrency_limits.concurrency_key = tasks.concurrency_key
        LEFT JOIN running_by_key
            ON running_by_key.concurrency_key = tasks.concurrency_key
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
                OR COALESCE(running_by_key.running_count, 0)
                    < LEAST(tasks.concurrency_limit, concurrency_limits.max_concurrent)
            )
        ORDER BY tasks.run_at, tasks.id
        FOR NO KEY UPDATE OF tasks SKIP LOCKED
    LOOP
        IF v_candidate.concurrency_key IS NOT NULL THEN
            IF v_candidate.concurrency_key = ANY(v_skipped_keys) THEN
                CONTINUE;
            END IF;
            IF NOT (v_key_counts ? v_candidate.concurrency_key) THEN
                v_lock_key := hashtextextended(
                    'pgtask.concurrency.' || p_queue_name || ':' || v_candidate.concurrency_key,
                    0
                );
                IF NOT pg_try_advisory_xact_lock(v_lock_key) THEN
                    v_skipped_keys := array_append(v_skipped_keys, v_candidate.concurrency_key);
                    CONTINUE;
                END IF;
                SELECT count(*)::integer
                INTO v_running
                FROM pgtask.tasks AS running
                WHERE running.queue_name = p_queue_name
                    AND running.state = 'running'
                    AND running.concurrency_key = v_candidate.concurrency_key;
                SELECT concurrency_limits.max_concurrent
                INTO v_queue_limit
                FROM pgtask.concurrency_limits
                WHERE concurrency_limits.queue_name = p_queue_name
                    AND concurrency_limits.concurrency_key = v_candidate.concurrency_key;
                v_key_counts := jsonb_set(
                    v_key_counts,
                    ARRAY[v_candidate.concurrency_key],
                    to_jsonb(v_running),
                    true
                );
                v_key_queue_limits := jsonb_set(
                    v_key_queue_limits,
                    ARRAY[v_candidate.concurrency_key],
                    COALESCE(to_jsonb(v_queue_limit), 'null'::jsonb),
                    true
                );
            ELSE
                v_running := (v_key_counts ->> v_candidate.concurrency_key)::integer;
                v_queue_limit := (v_key_queue_limits ->> v_candidate.concurrency_key)::integer;
            END IF;

            v_effective_limit := LEAST(v_candidate.concurrency_limit, v_queue_limit);
            IF v_effective_limit IS NOT NULL AND v_running >= v_effective_limit THEN
                CONTINUE;
            END IF;
            v_key_counts := jsonb_set(
                v_key_counts,
                ARRAY[v_candidate.concurrency_key],
                to_jsonb(v_running + 1),
                true
            );
            v_claimed_keyed := true;
        END IF;

        v_starved_id := v_candidate.id;
        v_has_starved := true;
        v_claimed_ids := array_append(v_claimed_ids, v_candidate.id);
        v_claimed_orders := array_append(v_claimed_orders, 0);
        v_claimed_retry_kinds := array_append(v_claimed_retry_kinds, v_candidate.retry_kind);
        v_claimed_retry_base := array_append(v_claimed_retry_base, v_candidate.retry_base_delay_milliseconds);
        v_claimed_retry_factors := array_append(v_claimed_retry_factors, v_candidate.retry_factor);
        v_claimed_retry_max := array_append(v_claimed_retry_max, v_candidate.retry_max_delay_milliseconds);
        v_remaining := v_remaining - 1;
        EXIT;
    END LOOP;

    -- 2. Priority candidates, acquiring per-key advisory locks lazily as keys are encountered.
    IF v_remaining > 0 THEN
        FOR v_candidate IN
            WITH running_by_key AS MATERIALIZED (
                SELECT running.concurrency_key, count(*)::integer AS running_count
                FROM pgtask.tasks AS running
                WHERE running.queue_name = p_queue_name
                    AND running.state = 'running'
                    AND running.concurrency_key IS NOT NULL
                GROUP BY running.concurrency_key
            )
            SELECT
                tasks.id,
                tasks.concurrency_key,
                tasks.concurrency_limit,
                handler_policies.retry_kind,
                handler_policies.retry_base_delay_milliseconds,
                handler_policies.retry_factor,
                handler_policies.retry_max_delay_milliseconds
            FROM pgtask.tasks
            LEFT JOIN pgtask.concurrency_limits
                ON concurrency_limits.queue_name = tasks.queue_name
                AND concurrency_limits.concurrency_key = tasks.concurrency_key
            LEFT JOIN running_by_key
                ON running_by_key.concurrency_key = tasks.concurrency_key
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
                    OR COALESCE(running_by_key.running_count, 0)
                        < LEAST(tasks.concurrency_limit, concurrency_limits.max_concurrent)
                )
            ORDER BY tasks.priority DESC, tasks.run_at, tasks.id
            FOR NO KEY UPDATE OF tasks SKIP LOCKED
        LOOP
            IF v_candidate.concurrency_key IS NOT NULL THEN
                IF v_candidate.concurrency_key = ANY(v_skipped_keys) THEN
                    CONTINUE;
                END IF;
                IF NOT (v_key_counts ? v_candidate.concurrency_key) THEN
                    v_lock_key := hashtextextended(
                        'pgtask.concurrency.' || p_queue_name || ':' || v_candidate.concurrency_key,
                        0
                    );
                    IF NOT pg_try_advisory_xact_lock(v_lock_key) THEN
                        v_skipped_keys := array_append(v_skipped_keys, v_candidate.concurrency_key);
                        CONTINUE;
                    END IF;
                    SELECT count(*)::integer
                    INTO v_running
                    FROM pgtask.tasks AS running
                    WHERE running.queue_name = p_queue_name
                        AND running.state = 'running'
                        AND running.concurrency_key = v_candidate.concurrency_key;
                    SELECT concurrency_limits.max_concurrent
                    INTO v_queue_limit
                    FROM pgtask.concurrency_limits
                    WHERE concurrency_limits.queue_name = p_queue_name
                        AND concurrency_limits.concurrency_key = v_candidate.concurrency_key;
                    v_key_counts := jsonb_set(
                        v_key_counts,
                        ARRAY[v_candidate.concurrency_key],
                        to_jsonb(v_running),
                        true
                    );
                    v_key_queue_limits := jsonb_set(
                        v_key_queue_limits,
                        ARRAY[v_candidate.concurrency_key],
                        COALESCE(to_jsonb(v_queue_limit), 'null'::jsonb),
                        true
                    );
                ELSE
                    v_running := (v_key_counts ->> v_candidate.concurrency_key)::integer;
                    v_queue_limit := (v_key_queue_limits ->> v_candidate.concurrency_key)::integer;
                END IF;

                v_effective_limit := LEAST(v_candidate.concurrency_limit, v_queue_limit);
                IF v_effective_limit IS NOT NULL AND v_running >= v_effective_limit THEN
                    CONTINUE;
                END IF;
                v_key_counts := jsonb_set(
                    v_key_counts,
                    ARRAY[v_candidate.concurrency_key],
                    to_jsonb(v_running + 1),
                    true
                );
                v_claimed_keyed := true;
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

    -- When this claim held a key's advisory lock and filled its batch (v_remaining = 0), another
    -- worker may have skipped that key due to lock contention while free slots still remain.
    -- Notifying from the lock holder delivers the wakeup only after our commit releases the lock.
    IF v_claimed_keyed AND v_remaining = 0 THEN
        PERFORM pg_notify(pgtask.ready_channel(p_queue_name), p_queue_name);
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
-- computing running counts once per key via a materialized CTE instead of per pending row.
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
    WITH running_by_key AS MATERIALIZED (
        SELECT running.concurrency_key, count(*)::integer AS running_count
        FROM pgtask.tasks AS running
        WHERE running.queue_name = p_queue_name
            AND running.state = 'running'
            AND running.concurrency_key IS NOT NULL
        GROUP BY running.concurrency_key
    )
    SELECT GREATEST(
        0,
        ceil(EXTRACT(epoch FROM (min(tasks.run_at) - statement_timestamp())) * 1000)::bigint
    )
    FROM pgtask.tasks
    LEFT JOIN pgtask.concurrency_limits
        ON concurrency_limits.queue_name = tasks.queue_name
        AND concurrency_limits.concurrency_key = tasks.concurrency_key
    LEFT JOIN running_by_key
        ON running_by_key.concurrency_key = tasks.concurrency_key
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
            OR COALESCE(running_by_key.running_count, 0)
                < LEAST(tasks.concurrency_limit, concurrency_limits.max_concurrent)
        )
    HAVING min(tasks.run_at) IS NOT NULL;
$$;

REVOKE ALL ON TABLE pgtask.concurrency_limits FROM PUBLIC;
REVOKE ALL ON TABLE pgtask.concurrency_limit_view FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtask.notify_concurrency_slot_released() FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtask.put_concurrency_limit(text, text, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtask.delete_concurrency_limit(text, text) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtask.enqueue(text, jsonb, text, integer, timestamptz, smallint, integer, text, jsonb, text, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION pgtask.enqueue_many_keyed(jsonb) FROM PUBLIC;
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
        EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.enqueue_many_keyed(jsonb) TO %s', target);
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
        || E'    EXECUTE format(''GRANT EXECUTE ON FUNCTION pgtask.enqueue_many_keyed(jsonb) TO %s'', p_producer);\n'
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
        OR rewritten NOT LIKE '%enqueue_many_keyed(jsonb)%'
        OR rewritten NOT LIKE '%spawn_task(uuid, integer, uuid, text, integer, text, jsonb, text, integer, timestamptz, smallint, integer, jsonb, text, integer)%'
        OR rewritten NOT LIKE '%put_concurrency_limit(text, text, integer)%'
        OR rewritten NOT LIKE '%delete_concurrency_limit(text, text)%'
    THEN
        RAISE EXCEPTION 'could not extend pgtask.configure_grants';
    END IF;
    EXECUTE rewritten;
END;
$$;
