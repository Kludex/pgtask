-- Expose concurrency_key and concurrency_limit on tasks through an observer view so read-only
-- clients (such as pgtask-web) can inspect them without changing the existing task_view column
-- contract recorded in sql_surface_baseline.txt.

CREATE VIEW pgtask.task_concurrency_view WITH (security_barrier = true) AS
SELECT
    tasks.id AS task_id,
    tasks.queue_name,
    tasks.concurrency_key,
    tasks.concurrency_limit,
    concurrency_limits.max_concurrent AS queue_concurrency_limit
FROM pgtask.tasks
LEFT JOIN pgtask.concurrency_limits
    ON concurrency_limits.queue_name = tasks.queue_name
    AND concurrency_limits.concurrency_key = tasks.concurrency_key;

REVOKE ALL ON TABLE pgtask.task_concurrency_view FROM PUBLIC;

-- Grant SELECT wherever task_view is readable, and teach configure_grants to do the same.
DO $$
DECLARE
    definition text;
    rewritten text;
    target regrole;
BEGIN
    FOR target IN
        SELECT privileges.grantee::regrole
        FROM pg_class
        JOIN pg_namespace ON pg_namespace.oid = pg_class.relnamespace
        CROSS JOIN LATERAL aclexplode(pg_class.relacl) AS privileges
        WHERE pg_namespace.nspname = 'pgtask'
            AND pg_class.relname = 'task_view'
            AND privileges.privilege_type = 'SELECT'
    LOOP
        EXECUTE format('GRANT SELECT ON pgtask.task_concurrency_view TO %s', target);
    END LOOP;

    definition := pg_get_functiondef('pgtask.configure_grants(regrole, regrole, regrole, regrole, regrole)'::regprocedure);
    rewritten := replace(
        definition,
        'pgtask.concurrency_limit_view',
        'pgtask.concurrency_limit_view, pgtask.task_concurrency_view'
    );
    IF rewritten = definition THEN
        RAISE EXCEPTION 'could not extend pgtask.configure_grants';
    END IF;
    EXECUTE rewritten;
END;
$$;
