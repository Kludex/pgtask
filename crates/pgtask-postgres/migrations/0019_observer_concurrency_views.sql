-- Observer views for per-key concurrency limits and task concurrency metadata.
--
-- task_overview projects task fields together with concurrency_key, concurrency_limit, and the
-- queue's current limit in a single scan of pgtask.tasks without altering pgtask.task_view.
-- concurrency_limit_overview exposes queue-level limits with a live running_count backed by
-- tasks_running_concurrency_key_idx.

CREATE VIEW pgtask.task_overview WITH (security_barrier = true) AS
SELECT
    tasks.id,
    tasks.parent_task_id,
    tasks.queue_name,
    tasks.task_name,
    tasks.handler_version,
    tasks.state,
    tasks.priority,
    tasks.attempt,
    tasks.max_attempts,
    tasks.concurrency_key,
    tasks.concurrency_limit,
    tasks.payload,
    tasks.result,
    tasks.error,
    tasks.run_at,
    tasks.created_at,
    tasks.updated_at,
    tasks.completed_at
FROM pgtask.tasks;

CREATE VIEW pgtask.concurrency_limit_overview WITH (security_barrier = true) AS
SELECT
    concurrency_limits.queue_name,
    concurrency_limits.concurrency_key,
    concurrency_limits.max_concurrent,
    (
        SELECT count(*)
        FROM pgtask.tasks
        WHERE tasks.queue_name = concurrency_limits.queue_name
            AND tasks.state = 'running'
            AND tasks.concurrency_key = concurrency_limits.concurrency_key
    ) AS running_count,
    concurrency_limits.created_at,
    concurrency_limits.updated_at
FROM pgtask.concurrency_limits;

REVOKE ALL ON TABLE pgtask.task_overview FROM PUBLIC;
REVOKE ALL ON TABLE pgtask.concurrency_limit_overview FROM PUBLIC;

-- Grant SELECT on the new views (and concurrency_limit_view for manually granted legacy observer
-- roles) wherever task_view is readable, and teach configure_grants to do the same.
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
        EXECUTE format(
            'GRANT SELECT ON pgtask.concurrency_limit_view, pgtask.concurrency_limit_overview, pgtask.task_overview TO %s',
            target
        );
    END LOOP;

    definition := pg_get_functiondef('pgtask.configure_grants(regrole, regrole, regrole, regrole, regrole)'::regprocedure);
    rewritten := replace(
        definition,
        'pgtask.concurrency_limit_view',
        'pgtask.concurrency_limit_view, pgtask.concurrency_limit_overview, pgtask.task_overview'
    );
    IF rewritten = definition THEN
        RAISE EXCEPTION 'could not extend pgtask.configure_grants';
    END IF;
    EXECUTE rewritten;
END;
$$;
