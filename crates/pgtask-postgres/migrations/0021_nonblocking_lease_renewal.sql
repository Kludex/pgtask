-- The original renew_leases blocks and omits lost leases. Keep that contract for
-- existing clients. Workers that can distinguish contention from loss use this one.
CREATE FUNCTION pgtask.renew_leases_nonblocking(
    p_task_ids uuid[],
    p_attempts integer[],
    p_lease_tokens uuid[],
    p_lease_milliseconds bigint
)
RETURNS TABLE(task_id uuid, renewed boolean)
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
    WITH requested AS MATERIALIZED (
        SELECT *
        FROM unnest(p_task_ids, p_attempts, p_lease_tokens) AS leases(task_id, attempt, lease_token)
    ),
    -- The blocking protocol locks ancestors first to avoid waiting for a parent
    -- while holding its child. This path never waits for another task row.
    locked AS MATERIALIZED (
        SELECT tasks.id
        FROM pgtask.tasks
        WHERE tasks.id = ANY(p_task_ids)
        FOR NO KEY UPDATE SKIP LOCKED
    ),
    extended AS (
        UPDATE pgtask.tasks
        SET lease_expires_at = statement_timestamp() + (p_lease_milliseconds * interval '1 millisecond'),
            updated_at = statement_timestamp()
        FROM requested
        JOIN locked ON locked.id = requested.task_id
        WHERE tasks.id = requested.task_id
            AND tasks.state = 'running'
            AND tasks.attempt = requested.attempt
            AND tasks.lease_token = requested.lease_token
            AND tasks.cancel_requested_at IS NULL
        RETURNING tasks.id
    )
    SELECT extended.id, true FROM extended
    UNION ALL
    -- Only defer an apparently current lease. A stale token, finished task or
    -- missing row is a loss, even when a different attempt holds the lock.
    SELECT tasks.id, false
    FROM requested
    JOIN pgtask.tasks ON tasks.id = requested.task_id
    WHERE tasks.state = 'running'
        AND tasks.attempt = requested.attempt
        AND tasks.lease_token = requested.lease_token
        AND tasks.cancel_requested_at IS NULL
        AND NOT EXISTS (SELECT FROM locked WHERE locked.id = tasks.id);
$$;

REVOKE ALL ON FUNCTION pgtask.renew_leases_nonblocking(uuid[], integer[], uuid[], bigint) FROM PUBLIC;

-- Follow existing worker grants and grant the new function to future workers.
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
        WHERE pg_proc.oid = 'pgtask.renew_leases(uuid[],integer[],uuid[],bigint)'::regprocedure
            AND privileges.privilege_type = 'EXECUTE'
    LOOP
        EXECUTE format('GRANT EXECUTE ON FUNCTION pgtask.renew_leases_nonblocking(uuid[], integer[], uuid[], bigint) TO %s', target);
    END LOOP;

    definition := pg_get_functiondef('pgtask.configure_grants(regrole, regrole, regrole, regrole, regrole)'::regprocedure);
    rewritten := replace(
        definition,
        'pgtask.renew_leases(uuid[], integer[], uuid[], bigint)',
        'pgtask.renew_leases(uuid[], integer[], uuid[], bigint), '
        || 'pgtask.renew_leases_nonblocking(uuid[], integer[], uuid[], bigint)'
    );
    IF rewritten = definition THEN
        RAISE EXCEPTION 'could not extend pgtask.configure_grants';
    END IF;
    EXECUTE rewritten;
END;
$$;
