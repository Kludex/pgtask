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
            -- Check for children before locking a parent. Separate WHERE clauses
            -- can lock parents even for non-leaves. The order matches tasks_parent_idx.
            AND CASE
                WHEN (
                    SELECT true FROM pgtask.tasks AS children
                    WHERE children.parent_task_id = tasks.id
                    ORDER BY children.id
                    LIMIT 1
                ) THEN false
                WHEN tasks.parent_task_id IS NULL THEN true
                -- Spawn replay needs the child row to verify ownership. Skip a parent
                -- being retried and keep its terminal state stable through deletion.
                ELSE EXISTS (
                    SELECT 1 FROM pgtask.tasks AS parent
                    WHERE parent.id = tasks.parent_task_id
                        AND parent.state IN ('succeeded', 'failed', 'cancelled')
                    FOR SHARE SKIP LOCKED
                )
            END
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
