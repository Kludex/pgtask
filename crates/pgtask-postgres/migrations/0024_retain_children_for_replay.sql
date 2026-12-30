CREATE OR REPLACE FUNCTION pgtask.delete_expired_terminal(p_queue_name text, p_limit integer)
RETURNS bigint
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pgtask
AS $$
    WITH candidates AS (
        SELECT tasks.ctid AS tuple_id
        FROM pgtask.tasks
        WHERE tasks.queue_name = p_queue_name
            AND tasks.state IN ('succeeded', 'failed', 'cancelled')
            AND tasks.completed_at <= (
                SELECT statement_timestamp() - (queues.terminal_retention_seconds * interval '1 second')
                FROM pgtask.queues
                WHERE queues.name = p_queue_name
            )
            AND NOT EXISTS (
                SELECT 1 FROM pgtask.tasks AS children WHERE children.parent_task_id = tasks.id
            )
            -- Spawn replay checks the child's ownership even after the parent saves its result.
            -- Skip parents being retried and keep terminal parents stable until deletion commits.
            AND (tasks.parent_task_id IS NULL OR EXISTS (
                SELECT 1 FROM pgtask.tasks AS parent
                WHERE parent.id = tasks.parent_task_id
                    AND parent.state IN ('succeeded', 'failed', 'cancelled')
                FOR SHARE SKIP LOCKED
            ))
        ORDER BY tasks.completed_at, tasks.id
        FOR UPDATE OF tasks SKIP LOCKED
        LIMIT p_limit
    ),
    deleted AS (
        DELETE FROM pgtask.tasks
        WHERE tasks.ctid = ANY (ARRAY(SELECT candidates.tuple_id FROM candidates))
        RETURNING tasks.id
    )
    SELECT count(*) FROM deleted;
$$;
