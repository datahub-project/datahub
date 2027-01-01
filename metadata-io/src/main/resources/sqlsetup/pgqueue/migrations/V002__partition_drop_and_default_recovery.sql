-- Lets expired message partitions be dropped, and moves rows out of the default partition.
-- Tokens: __PGQUEUE_PREFIX__, __PGQUEUE_SCHEMA__, __PARTMAN_PARENT_QUALIFIED__

-- Takes the locks that partition maintenance needs, and holds them until the transaction ends; raises
-- lock_not_available after max_attempts. Adding a partition also locks the tables the message table refers to, and
-- pg_partman takes its locks in a different order than producers and consumers, which deadlocks with them. So this
-- takes all of them first, in the order enqueue uses (topic, then message). Waiting for less than deadlock_timeout (1s
-- by default) and retrying means that maintenance gives way, instead of a producer or consumer being cancelled.
CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___lock_for_maintenance(max_attempts int)
RETURNS void
LANGUAGE plpgsql
SET search_path = __PGQUEUE_SCHEMA__, public
SET lock_timeout = '500ms'
AS $fn$
DECLARE
    attempt int := 0;
BEGIN
    LOOP
        attempt := attempt + 1;
        BEGIN
            LOCK TABLE __PGQUEUE_PREFIX___topic, __PGQUEUE_PREFIX___content_type IN SHARE ROW EXCLUSIVE MODE;
            LOCK TABLE __PGQUEUE_PREFIX___message, __PGQUEUE_PREFIX___message_group_lease IN ACCESS EXCLUSIVE MODE;
            RETURN;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            IF attempt >= max_attempts THEN
                RAISE;
            END IF;
        END;
        PERFORM pg_sleep(0.5);
    END LOOP;
END;
$fn$;

-- Moves every row of the default partition into regular partitions; returns how many rows moved. pg_partman cannot
-- create a partition for a range that still has rows in the default partition, so such rows stop maintenance.
-- Callers must hold the locks of
-- lock_for_maintenance: a row inserted between the move and the ATTACH makes the ATTACH fail.
CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___drain_default_partition()
RETURNS bigint
LANGUAGE plpgsql
SET search_path = __PGQUEUE_SCHEMA__, public
AS $fn$
DECLARE
    parent_qual text := '__PARTMAN_PARENT_QUALIFIED__';
    partman_schema text;
    default_partition regclass;
    has_rows boolean;
    override_arg text := '';
    moved bigint;
    total bigint := 0;
BEGIN
    SELECT n.nspname INTO partman_schema
    FROM pg_extension e
    JOIN pg_namespace n ON n.oid = e.extnamespace
    WHERE e.extname = 'pg_partman';

    SELECT i.inhrelid::regclass INTO default_partition
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid
    WHERE i.inhparent = to_regclass(parent_qual)
        AND pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT';

    IF partman_schema IS NULL OR default_partition IS NULL THEN
        RETURN 0;
    END IF;

    EXECUTE format('SELECT EXISTS (SELECT 1 FROM %s)', default_partition) INTO has_rows;
    IF NOT has_rows THEN
        RETURN 0;
    END IF;

    -- message.id is GENERATED ALWAYS and must keep its value, because leases refer to it. The argument exists since
    -- pg_partman 5.3.
    IF EXISTS (
        SELECT 1
        FROM pg_proc p
        JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = partman_schema
            AND p.proname = 'partition_data_time'
            AND 'p_override_system_value' = ANY (p.proargnames)
    ) THEN
        override_arg := ', p_override_system_value := true';
    END IF;

    -- One partition interval per call
    LOOP
        EXECUTE format(
            'SELECT %I.partition_data_time(p_parent_table := $1, p_batch_count := 1, p_analyze := false, '
                || 'p_ignored_columns := ARRAY[''payload_bytes'']%s)',
            partman_schema,
            override_arg
        ) INTO moved USING parent_qual;
        EXIT WHEN COALESCE(moved, 0) <= 0;
        total := total + moved;
    END LOOP;

    RETURN total;
END;
$fn$;

DO $v002$
DECLARE
    moved bigint;
BEGIN
    PERFORM __PGQUEUE_PREFIX___lock_for_maintenance(120);

    -- PostgreSQL refuses to drop a partition that a foreign key depends on, even an empty one. Retention deletes leases
    -- of missing messages instead. This must come before the move, which would otherwise cascade to the moved leases.
    ALTER TABLE __PGQUEUE_PREFIX___message_group_lease
        DROP CONSTRAINT IF EXISTS __PGQUEUE_PREFIX___message_group_lease_msg_fk;

    BEGIN
        moved := __PGQUEUE_PREFIX___drain_default_partition();
        IF moved > 0 THEN
            RAISE NOTICE 'pgQueue: moved % rows out of the default partition', moved;
        END IF;
    EXCEPTION WHEN OTHERS THEN
        -- Do not block the upgrade: every retention run tries again.
        RAISE WARNING 'pgQueue: could not move rows out of the default partition: % (SQLSTATE %)', SQLERRM, SQLSTATE;
    END;
END
$v002$;
