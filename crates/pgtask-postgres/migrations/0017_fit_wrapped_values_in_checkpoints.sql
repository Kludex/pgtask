-- A checkpoint that PostgreSQL records for a child result or a signal wraps the value in a small
-- object: {"error": ..., "state": ..., "result": ...} or {"value": ..., "outcome": "signal"}. The
-- checkpoint had the same 1 MiB limit as the value it wraps, so a result or signal in the last
-- bytes below its own limit was accepted and could then never reach the task waiting for it.
--
-- The checkpoint limit gains 1 KiB for the wrapper. A step value keeps its 1 MiB limit, which
-- commit_checkpoint now enforces itself because the table no longer does.
--
-- The new predicate is implied by the old one, so every stored row already satisfies it and the
-- constraint is added NOT VALID to skip a scan of what is usually the largest table.

ALTER TABLE pgtask.checkpoints
    DROP CONSTRAINT checkpoints_value_check,
    ADD CONSTRAINT checkpoints_value_check CHECK (octet_length(value::text) <= 1048576 + 1024) NOT VALID;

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
    value_bytes constant integer = octet_length(p_value::text);
BEGIN
    IF value_bytes > 1048576 THEN
        RAISE EXCEPTION 'step value is % bytes, over the 1048576 byte limit', value_bytes
            USING ERRCODE = 'check_violation';
    END IF;

    RETURN QUERY
    WITH active AS (
        SELECT id, handler_version
        FROM pgtask.tasks
        WHERE id = p_task_id
            AND state = 'running'
            AND attempt = p_attempt
            AND lease_token = p_lease_token
    )
    INSERT INTO pgtask.checkpoints (task_id, handler_version, step_name, occurrence, value)
    SELECT id, handler_version, p_step_name, p_occurrence, p_value
    FROM active
    ON CONFLICT (task_id, handler_version, step_name, occurrence)
    DO UPDATE SET value = checkpoints.value
    RETURNING checkpoints.*;
END;
$$;
