-- A client that follows a task's progress reads its checkpoints. Until now only the observer views
-- exposed them, so a producer had to become an observer, which can read every task, to follow one.
--
-- task_checkpoints returns the checkpoints of one task by identifier, the same reach task_result
-- already gives a producer over that task's state and result.

CREATE FUNCTION pgtask.task_checkpoints(p_task_id uuid)
RETURNS SETOF pgtask.checkpoints
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
    SELECT checkpoints.*
    FROM pgtask.checkpoints
    WHERE checkpoints.task_id = p_task_id
    ORDER BY checkpoints.created_at, checkpoints.step_name, checkpoints.occurrence;
$$;

REVOKE ALL ON FUNCTION pgtask.task_checkpoints(uuid) FROM PUBLIC;

-- Grant it wherever task_result is granted, and teach configure_grants to do the same.
DO $$
DECLARE
    definition text;
    rewritten text;
    target regrole;
    role_parameter text;
BEGIN
    FOR target IN
        SELECT privileges.grantee::regrole
        FROM pg_proc
        CROSS JOIN LATERAL aclexplode(pg_proc.proacl) AS privileges
        WHERE pg_proc.oid = 'pgtask.task_result(uuid)'::regprocedure
            AND privileges.privilege_type = 'EXECUTE'
    LOOP
        EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.task_checkpoints(uuid) TO %s', target);
    END LOOP;

    definition := pg_get_functiondef('pgtask.configure_grants(regrole, regrole, regrole, regrole, regrole)'::regprocedure);
    FOREACH role_parameter IN ARRAY ARRAY['p_producer', 'p_administrator']
    LOOP
        rewritten := replace(
            definition,
            format(E'    EXECUTE format(''GRANT EXECUTE ON FUNCTION pgtask.task_result(uuid) TO %%s'', %s);\n', role_parameter),
            format(E'    EXECUTE format(''GRANT EXECUTE ON FUNCTION pgtask.task_result(uuid) TO %%s'', %s);\n', role_parameter)
            || format(E'    EXECUTE format(''GRANT EXECUTE ON FUNCTION pgtask.task_checkpoints(uuid) TO %%s'', %s);\n', role_parameter)
        );
        IF rewritten = definition THEN
            RAISE EXCEPTION 'could not extend pgtask.configure_grants';
        END IF;
        definition := rewritten;
    END LOOP;
    EXECUTE definition;
END;
$$;
