-- The worker decodes max_attempts as u16 (maximum 65535). Reject larger values in the write
-- functions and table checks; constraints are added NOT VALID to skip scanning existing rows.

ALTER TABLE pgtask.tasks
    DROP CONSTRAINT tasks_max_attempts_check,
    ADD CONSTRAINT tasks_max_attempts_check CHECK (max_attempts BETWEEN 1 AND 65535) NOT VALID;

ALTER TABLE pgtask.schedules
    DROP CONSTRAINT schedules_max_attempts_check,
    ADD CONSTRAINT schedules_max_attempts_check CHECK (max_attempts BETWEEN 1 AND 65535) NOT VALID;

DO $$
DECLARE
    function_oid oid;
    definition text;
    rewritten text;
BEGIN
    FOREACH function_oid IN ARRAY ARRAY[
        'pgtask.enqueue(text, jsonb, text, integer, timestamptz, smallint, integer, text, jsonb)'::regprocedure::oid,
        'pgtask.enqueue(text, jsonb, text, integer, timestamptz, smallint, integer, text, jsonb, text, integer)'::regprocedure::oid
    ]
    LOOP
        definition := pg_get_functiondef(function_oid);
        rewritten := replace(
            definition,
            E'    IF p_max_attempts IS NULL OR p_max_attempts <= 0 THEN\n        RAISE EXCEPTION ''max attempts must be positive'' USING ERRCODE = ''22023'';\n    END IF;',
            E'    IF p_max_attempts IS NULL OR p_max_attempts <= 0 OR p_max_attempts > 65535 THEN\n        RAISE EXCEPTION ''max attempts must be between 1 and 65535'' USING ERRCODE = ''22023'';\n    END IF;'
        );
        IF rewritten = definition THEN
            RAISE EXCEPTION 'could not bound max_attempts in function %', function_oid::regprocedure;
        END IF;
        EXECUTE rewritten;
    END LOOP;

    function_oid := 'pgtask.put_schedule(uuid, text, text, bigint, text, text, integer, text, text, integer, jsonb, jsonb, smallint, integer, timestamptz)'::regprocedure::oid;
    definition := pg_get_functiondef(function_oid);
    rewritten := replace(
        definition,
        E'BEGIN\n    INSERT INTO pgtask.queues (name) VALUES (p_queue_name) ON CONFLICT DO NOTHING;',
        E'BEGIN\n    IF p_max_attempts IS NULL OR p_max_attempts <= 0 OR p_max_attempts > 65535 THEN\n        RAISE EXCEPTION ''max attempts must be between 1 and 65535'' USING ERRCODE = ''22023'';\n    END IF;\n\n    INSERT INTO pgtask.queues (name) VALUES (p_queue_name) ON CONFLICT DO NOTHING;'
    );
    IF rewritten = definition THEN
        RAISE EXCEPTION 'could not bound max_attempts in function %', function_oid::regprocedure;
    END IF;
    EXECUTE rewritten;
END;
$$;
