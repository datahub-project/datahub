-- Lets expired message partitions be dropped, and moves rows out of the default partition.
-- Tokens: __PGQUEUE_PREFIX__, __PGQUEUE_SCHEMA__, __PARTMAN_PARENT_QUALIFIED__

-- Result of the last partition maintenance. Retention keeps its row deletes when maintenance fails, so neither the
-- function call nor the pg_cron job shows the failure.
CREATE TABLE IF NOT EXISTS __PGQUEUE_PREFIX___maintenance_status (
    id boolean PRIMARY KEY DEFAULT true CHECK (id),
    last_success_at timestamptz,
    last_failure_at timestamptz,
    last_failure_sqlstate text,
    last_failure_message text,
    consecutive_failures int NOT NULL DEFAULT 0,
    -- Runs that could not get their locks
    last_skip_at timestamptz,
    last_skip_message text,
    consecutive_skips int NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT now(),
    -- Without a success for this long, retention is not scheduled, or its runs are cancelled before they can record
    -- anything. Every setup run sets it, depending on the schedule.
    overdue_after interval NOT NULL DEFAULT '2 days'
);

INSERT INTO __PGQUEUE_PREFIX___maintenance_status DEFAULT VALUES ON CONFLICT (id) DO NOTHING;

-- Messages that retention deleted before a consumer group had read them. Retention moves the offset past them, so the lag
-- does not show them.
CREATE TABLE IF NOT EXISTS __PGQUEUE_PREFIX___skipped_messages (
    consumer_group text NOT NULL,
    topic_id bigint NOT NULL REFERENCES __PGQUEUE_PREFIX___topic (id) ON DELETE CASCADE,
    partition_id int NOT NULL,
    skipped_count bigint NOT NULL,
    last_skipped_at timestamptz NOT NULL,
    PRIMARY KEY (consumer_group, topic_id, partition_id)
);

CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___record_maintenance_failure(failure_sqlstate text, failure_message text)
RETURNS void
LANGUAGE sql
SET search_path = __PGQUEUE_SCHEMA__, public
AS $fn$
    UPDATE __PGQUEUE_PREFIX___maintenance_status
    SET last_failure_at = clock_timestamp(),
        last_failure_sqlstate = failure_sqlstate,
        last_failure_message = failure_message,
        consecutive_failures = consecutive_failures + 1;
$fn$;

-- Roles that can read messages may be separate from the one that runs the setup, and need the new tables as well. The owner
-- of the message table gets them at the end of R__maintenance_functions.
DO $grants$
DECLARE
    reader text;
BEGIN
    FOR reader IN
        SELECT CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE a.grantee::regrole::text END
        FROM pg_class c, aclexplode(c.relacl) a
        WHERE c.oid = '__PGQUEUE_PREFIX___message'::regclass
            AND a.privilege_type = 'SELECT'
            AND a.grantee <> c.relowner
    LOOP
        EXECUTE format(
            'GRANT SELECT ON __PGQUEUE_PREFIX___message_sequence, __PGQUEUE_PREFIX___maintenance_status, '
                || '__PGQUEUE_PREFIX___skipped_messages TO %s',
            reader
        );
    END LOOP;
END
$grants$;

-- Moves rows of the default partition into regular partitions, newest first, for up to max_intervals partition intervals
-- (NULL: all); returns how many rows moved. pg_partman cannot create a partition for a range that still has rows in the
-- default partition, so such rows stop maintenance.
-- Call lock_for_maintenance first: a row inserted between the move and the ATTACH would make the ATTACH fail.
CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___drain_default_partition(max_intervals int DEFAULT NULL)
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
    intervals int := 0;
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
    WHILE max_intervals IS NULL OR intervals < max_intervals LOOP
        intervals := intervals + 1;
        EXECUTE format(
            'SELECT %I.partition_data_time(p_parent_table := $1, p_batch_count := 1, p_analyze := false, p_order := ''DESC'', '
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

-- V002 took the locks.
DO $v003$
DECLARE
    moved bigint;
BEGIN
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
        PERFORM __PGQUEUE_PREFIX___record_maintenance_failure(SQLSTATE, SQLERRM);
        RAISE WARNING 'pgQueue: could not move rows out of the default partition: % (SQLSTATE %)', SQLERRM, SQLSTATE;
    END;
END
$v003$;
