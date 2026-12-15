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

    -- Every transition out of running updates the attempt in the same transaction.
    -- Lock it through commit so a concurrent transition must wait or win the fence.
    -- A heartbeat only updates tasks and can still renew its entire batch.
    SELECT t.handler_version INTO target_version
    FROM pgtask.tasks AS t
    JOIN pgtask.attempts AS a ON a.task_id = t.id AND a.attempt = t.attempt
    WHERE t.id = p_task_id AND t.state = 'running'
        AND t.attempt = p_attempt AND t.lease_token = p_lease_token
        AND a.state = 'running' AND a.lease_token = p_lease_token
    FOR SHARE OF a;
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
