-- Every transition out of running updates the attempt. Hold it through commit
-- so recovery cannot hand the task to a new worker before the step is visible.
--
-- Take the checkpoint foreign key's task lock before locking the attempt.
-- Otherwise wait_for_result can hold the task FOR UPDATE and wait for the
-- attempt while the checkpoint insert waits for the task. KEY SHARE still
-- lets lease renewal update the task.

CREATE OR REPLACE FUNCTION pgtask.commit_checkpoint(
    p_task_id uuid,
    p_attempt integer,
    p_lease_token uuid,
    p_step_name text,
    p_occurrence integer,
    p_value jsonb
)
RETURNS SETOF pgtask.checkpoints
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
DECLARE
    target_version integer;
    value_bytes constant integer = octet_length(p_value::text);
BEGIN
    IF value_bytes > 1048576 THEN
        RAISE EXCEPTION 'step value is % bytes, over the 1048576 byte limit', value_bytes
            USING ERRCODE = 'check_violation';
    END IF;

    SELECT handler_version INTO target_version
    FROM pgtask.tasks
    WHERE id = p_task_id AND state = 'running'
        AND attempt = p_attempt AND lease_token = p_lease_token
    FOR KEY SHARE;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    PERFORM 1 FROM pgtask.attempts
    WHERE task_id = p_task_id AND attempt = p_attempt
        AND state = 'running' AND lease_token = p_lease_token
    FOR SHARE;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    RETURN QUERY
    INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
    VALUES (p_task_id, target_version, p_step_name, p_occurrence, p_value)
    ON CONFLICT (task_id, handler_version, step_name, occurrence)
    DO UPDATE SET value = checkpoints.value
    RETURNING checkpoints.*;
END;
$$;

CREATE OR REPLACE FUNCTION pgtask.try_commit_checkpoint(
    p_task_id uuid,
    p_attempt integer,
    p_lease_token uuid,
    p_step_name text,
    p_occurrence integer,
    p_value jsonb
)
RETURNS TABLE(created boolean, value jsonb)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
DECLARE
    target_version integer;
    value_bytes constant integer = octet_length(p_value::text);
BEGIN
    IF value_bytes > 1048576 THEN
        RAISE EXCEPTION 'step value is % bytes, over the 1048576 byte limit', value_bytes
            USING ERRCODE = 'check_violation';
    END IF;

    SELECT handler_version INTO target_version
    FROM pgtask.tasks
    WHERE id = p_task_id AND state = 'running'
        AND attempt = p_attempt AND lease_token = p_lease_token
    FOR KEY SHARE;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    PERFORM 1 FROM pgtask.attempts
    WHERE task_id = p_task_id AND attempt = p_attempt
        AND state = 'running' AND lease_token = p_lease_token
    FOR SHARE;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
    VALUES (p_task_id, target_version, p_step_name, p_occurrence, p_value)
    ON CONFLICT (task_id, handler_version, step_name, occurrence) DO NOTHING;
    IF FOUND THEN
        PERFORM pg_notify(
            replace(pgtask.result_channel(p_task_id), 'pgtask_result_', 'pgtask_checkpoint_'),
            p_task_id::text
        );
        RETURN QUERY SELECT true, p_value;
    ELSE
        RETURN QUERY SELECT false, c.value
        FROM pgtask.get_checkpoint(p_task_id, target_version, p_step_name, p_occurrence) AS c;
    END IF;
END;
$$;

-- A terminal transition cancels unfinished children. The caller holds
-- the root task. Lock each level before looking for its children because
-- spawn_task locks the parent. NOWAIT rolls back the locks taken here
-- on a busy subtree, leaving the recovery batch free to move on.
CREATE FUNCTION pgtask.lock_terminal_attempts(p_root uuid, p_wait boolean)
RETURNS boolean
LANGUAGE plpgsql
SET search_path = pg_catalog, pgtask
AS $$
DECLARE
    level_ids uuid[] := ARRAY[p_root];
BEGIN
    WHILE cardinality(level_ids) > 0 LOOP
        IF p_wait THEN
            PERFORM 1 FROM pgtask.attempts
            WHERE task_id = ANY(level_ids) AND state = 'running'
            FOR NO KEY UPDATE;

            level_ids := ARRAY(
                SELECT id FROM pgtask.tasks
                WHERE parent_task_id = ANY(level_ids) AND state IN ('pending', 'running', 'waiting')
                FOR NO KEY UPDATE
            );
        ELSE
            PERFORM 1 FROM pgtask.attempts
            WHERE task_id = ANY(level_ids) AND state = 'running'
            FOR NO KEY UPDATE NOWAIT;

            level_ids := ARRAY(
                SELECT id FROM pgtask.tasks
                WHERE parent_task_id = ANY(level_ids) AND state IN ('pending', 'running', 'waiting')
                FOR NO KEY UPDATE NOWAIT
            );
        END IF;
    END LOOP;
    RETURN true;
EXCEPTION WHEN lock_not_available THEN
    IF p_wait THEN
        RAISE;
    END IF;
    RETURN false;
END;
$$;

REVOKE ALL ON FUNCTION pgtask.lock_terminal_attempts(uuid, boolean) FROM PUBLIC;

-- Keep the installed recovery transition, including the failure budget
-- from 0006. Check the attempt first so skipping a checkpoint leaves
-- the task renewable. NO KEY UPDATE is compatible with a signal's
-- foreign key lock on the task.
DO $$
DECLARE
    recovery regprocedure := 'pgtask.recover_expired(text, integer)'::regprocedure;
    capacity regprocedure := 'pgtask.enforce_queue_capacity()'::regprocedure;
    definition text;
    rewritten text;
    owner_role regrole;
BEGIN
    -- Replacing a function preserves its original definer on upgrade.
    FOR owner_role IN SELECT DISTINCT proowner::regrole FROM pg_proc WHERE oid IN (recovery, capacity)
    LOOP
        EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.lock_terminal_attempts(uuid, boolean) TO %s', owner_role);
    END LOOP;

    -- A bounded queue shares one counter. Wait for checkpoints before
    -- any sibling can lock that row. Even a parent in an unbounded
    -- queue may have children in a bounded queue.
    definition := pg_get_functiondef(capacity);
    rewritten := replace(definition, $old$
            UPDATE pgtask.queues
            SET capacity_outstanding_tasks = GREATEST(capacity_outstanding_tasks - 1, 0)
$old$, $new$
            SELECT max_outstanding_tasks INTO maximum FROM pgtask.queues WHERE name = NEW.queue_name;
            IF maximum IS NOT NULL OR EXISTS (
                SELECT FROM pgtask.tasks
                WHERE parent_task_id = NEW.id AND state IN ('pending', 'running', 'waiting')
            ) THEN
                PERFORM pgtask.lock_terminal_attempts(NEW.id, true);
            END IF;
            IF maximum IS NULL THEN
                RETURN NEW;
            END IF;
            UPDATE pgtask.queues
            SET capacity_outstanding_tasks = GREATEST(capacity_outstanding_tasks - 1, 0)
$new$);
    IF rewritten = definition THEN
        RAISE EXCEPTION 'could not update pgtask.enforce_queue_capacity';
    END IF;
    EXECUTE rewritten;

    definition := pg_get_functiondef(recovery);
    rewritten := replace(definition, $old$
    WITH expired AS (
        SELECT tasks.id
        FROM pgtask.tasks
        WHERE tasks.queue_name = p_queue_name
            AND tasks.state = 'running'
            AND tasks.lease_expires_at <= statement_timestamp()
        ORDER BY tasks.lease_expires_at, tasks.id
        FOR NO KEY UPDATE OF tasks SKIP LOCKED
$old$, $new$
    WITH candidates AS MATERIALIZED (
        SELECT tasks.id, tasks.failed_attempts, tasks.max_attempts
        FROM pgtask.attempts AS a
        JOIN pgtask.tasks ON tasks.id = a.task_id AND tasks.attempt = a.attempt
        WHERE tasks.queue_name = p_queue_name
            AND tasks.state = 'running'
            AND tasks.lease_expires_at <= statement_timestamp()
        ORDER BY tasks.lease_expires_at, tasks.id
        FOR NO KEY UPDATE OF a, tasks SKIP LOCKED
    ),
    expired AS (
        -- Materialize the row locks before testing descendants.
        SELECT id FROM candidates
        WHERE failed_attempts + 1 < max_attempts OR pgtask.lock_terminal_attempts(id, false)
$new$);
    IF rewritten = definition THEN
        RAISE EXCEPTION 'could not update pgtask.recover_expired';
    END IF;
    EXECUTE rewritten;
END;
$$;
