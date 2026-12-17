-- commit_checkpoint returns the first value even on conflict. A caller with application
-- writes in the same transaction must also know whether to roll those writes back.
CREATE FUNCTION pgtask.try_commit_checkpoint(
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

REVOKE ALL ON FUNCTION pgtask.try_commit_checkpoint(uuid, integer, uuid, text, integer, jsonb) FROM PUBLIC;

-- Follow existing worker grants as well as roles configured after this migration.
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
        WHERE pg_proc.oid = 'pgtask.commit_checkpoint(uuid,integer,uuid,text,integer,jsonb)'::regprocedure
            AND privileges.privilege_type = 'EXECUTE'
    LOOP
        EXECUTE format(
            'GRANT EXECUTE ON FUNCTION pgtask.try_commit_checkpoint(uuid, integer, uuid, text, integer, jsonb) TO %s',
            target
        );
    END LOOP;

    definition := pg_get_functiondef('pgtask.configure_grants(regrole, regrole, regrole, regrole, regrole)'::regprocedure);
    rewritten := replace(
        definition,
        'pgtask.commit_checkpoint(uuid, integer, uuid, text, integer, jsonb)',
        'pgtask.commit_checkpoint(uuid, integer, uuid, text, integer, jsonb), '
        || 'pgtask.try_commit_checkpoint(uuid, integer, uuid, text, integer, jsonb)'
    );
    IF rewritten = definition THEN
        RAISE EXCEPTION 'could not extend pgtask.configure_grants';
    END IF;
    EXECUTE rewritten;
END;
$$;
