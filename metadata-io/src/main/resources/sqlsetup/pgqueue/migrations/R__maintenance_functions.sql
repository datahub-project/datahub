-- Retention and partition maintenance of pgQueue messages.
-- Tokens: __PGQUEUE_PREFIX__, __PGQUEUE_SCHEMA__, __BATCH_DELETE_LIMIT__, __PARTMAN_PARENT_QUALIFIED__,
-- __PGQUEUE_APPLY_RETENTION_PARTMAN_TAIL__

-- Partitions hold messages of all topics, so they expire after the longest topic retention, plus two partition
-- intervals. They never expire while a topic has no age limit (0). Producers can change a topic at any time, so
-- retention calls this right before it drops partitions.
CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___sync_partition_retention()
RETURNS void
LANGUAGE plpgsql
SET search_path = __PGQUEUE_SCHEMA__, public
AS $fn$
DECLARE
    partman_schema text;
    longest interval;
BEGIN
    SELECT n.nspname INTO partman_schema
    FROM pg_extension e
    JOIN pg_namespace n ON n.oid = e.extnamespace
    WHERE e.extname = 'pg_partman';

    IF partman_schema IS NULL THEN
        RETURN;
    END IF;

    SELECT make_interval(
        days => MAX(retention_max_age_seconds) / 86400,
        secs => MAX(retention_max_age_seconds) % 86400
    ) INTO longest
    FROM __PGQUEUE_PREFIX___topic
    HAVING MIN(retention_max_age_seconds) > 0;

    EXECUTE format(
        'UPDATE %I.part_config SET retention = ($1 + 2 * partition_interval::interval)::text, '
            || 'retention_keep_table = false, retention_keep_index = false WHERE parent_table = $2 '
            -- No row lock if nothing changes: retention calls this on every run
            || 'AND (retention, retention_keep_table, retention_keep_index) IS DISTINCT FROM '
            || '(($1 + 2 * partition_interval::interval)::text, false, false)',
        partman_schema
    ) USING longest, '__PARTMAN_PARENT_QUALIFIED__';
END;
$fn$;

-- Moves offsets past messages that were deleted before the group read them, up to the first message that is left and not
-- acked. Otherwise the lag of a slow group would never go down, and the group would block the deletes of consumed
-- messages. skipped_messages counts what a group has not read, for groups that already had an offset: a new group did not
-- miss the messages from before it existed. Messages that were acked out of order count too, because nothing tells them
-- apart once they are deleted. One statement, so that last_seq and the messages come from the same snapshot.
CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___skip_deleted_messages()
RETURNS void
LANGUAGE plpgsql
SET search_path = __PGQUEUE_SCHEMA__, public
SET lock_timeout = '500ms'
-- Compiling the query takes over a second, running it a few milliseconds, and the queue may be locked
SET jit = off
AS $fn$
DECLARE
    gap record;
BEGIN
    FOR gap IN
        WITH target AS MATERIALIZED (
            SELECT
                g.consumer_group,
                s.topic_id,
                s.partition_id,
                cur.offset_value AS old_offset,
                COALESCE(next_unread.enqueue_seq - 1, s.last_seq) AS new_offset
            FROM (
                SELECT consumer_group, topic_id FROM __PGQUEUE_PREFIX___consumer_registration
                UNION
                SELECT consumer_group, topic_id FROM __PGQUEUE_PREFIX___consumer_offset
            ) g
            INNER JOIN __PGQUEUE_PREFIX___message_sequence s ON s.topic_id = g.topic_id
            LEFT JOIN __PGQUEUE_PREFIX___consumer_offset cur
                ON cur.consumer_group = g.consumer_group
                AND cur.topic_id = s.topic_id
                AND cur.partition_id = s.partition_id
            LEFT JOIN LATERAL (
                SELECT m.enqueue_seq
                FROM __PGQUEUE_PREFIX___message m
                WHERE m.topic_id = s.topic_id
                    AND m.partition_id = s.partition_id
                    AND m.enqueue_seq > COALESCE(cur.offset_value, 0)
                    AND NOT EXISTS (
                        SELECT 1
                        FROM __PGQUEUE_PREFIX___message_group_lease l
                        WHERE l.message_id = m.id
                            AND l.message_enqueued_at = m.enqueued_at
                            AND l.consumer_group = g.consumer_group
                            AND l.lock_owner = '__acked__'
                    )
                ORDER BY m.enqueue_seq
                LIMIT 1
            ) next_unread ON true
            WHERE COALESCE(next_unread.enqueue_seq - 1, s.last_seq) > COALESCE(cur.offset_value, 0)
        ),
        moved AS (
            INSERT INTO __PGQUEUE_PREFIX___consumer_offset AS co (consumer_group, topic_id, partition_id, offset_value)
            SELECT consumer_group, topic_id, partition_id, new_offset
            FROM target
            ON CONFLICT (consumer_group, topic_id, partition_id)
                DO UPDATE SET offset_value = GREATEST(co.offset_value, EXCLUDED.offset_value)
                -- The subquery sees the offset that this was computed from; if it was reset since, keep the reset
                WHERE co.offset_value >= COALESCE((
                    SELECT o.offset_value
                    FROM __PGQUEUE_PREFIX___consumer_offset o
                    WHERE o.consumer_group = co.consumer_group
                        AND o.topic_id = co.topic_id
                        AND o.partition_id = co.partition_id
                ), 0)
            RETURNING co.consumer_group, co.topic_id, co.partition_id
        ),
        counted AS (
            SELECT
                t.consumer_group,
                t.topic_id,
                t.partition_id,
                t.new_offset - t.old_offset - (
                    SELECT COUNT(*)
                    FROM __PGQUEUE_PREFIX___message m
                    WHERE m.topic_id = t.topic_id
                        AND m.partition_id = t.partition_id
                        AND m.enqueue_seq > t.old_offset
                        AND m.enqueue_seq <= t.new_offset
                ) AS skipped
            FROM target t
            INNER JOIN moved USING (consumer_group, topic_id, partition_id)
            WHERE t.old_offset IS NOT NULL
        )
        INSERT INTO __PGQUEUE_PREFIX___skipped_messages AS sm (consumer_group, topic_id, partition_id, skipped_count, last_skipped_at)
        SELECT consumer_group, topic_id, partition_id, skipped, clock_timestamp()
        FROM counted
        WHERE skipped > 0
        ON CONFLICT (consumer_group, topic_id, partition_id) DO UPDATE
            SET skipped_count = sm.skipped_count + EXCLUDED.skipped_count, last_skipped_at = EXCLUDED.last_skipped_at
        RETURNING sm.consumer_group, sm.topic_id, sm.partition_id, sm.skipped_count
    LOOP
        RAISE WARNING 'pgQueue: messages were deleted before consumer group % read them (topic_id %, partition %); % in total',
            gap.consumer_group, gap.topic_id, gap.partition_id, gap.skipped_count;
    END LOOP;
END;
$fn$;

-- When pg_partman last finished maintenance of the message table: run_maintenance can return without doing it. NULL if
-- it never did, infinity if this pg_partman version does not tell.
CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___last_partman_run()
RETURNS timestamptz
LANGUAGE plpgsql
SET search_path = __PGQUEUE_SCHEMA__, public
AS $fn$
DECLARE
    partman_schema text;
    config jsonb;
BEGIN
    SELECT n.nspname INTO partman_schema
    FROM pg_extension e
    JOIN pg_namespace n ON n.oid = e.extnamespace
    WHERE e.extname = 'pg_partman';

    EXECUTE format('SELECT to_jsonb(c) FROM %I.part_config c WHERE parent_table = $1', partman_schema)
    INTO config USING '__PARTMAN_PARENT_QUALIFIED__';

    IF config IS NULL THEN
        RAISE EXCEPTION 'pgQueue: __PARTMAN_PARENT_QUALIFIED__ is not registered in pg_partman';
    END IF;
    IF NOT jsonb_exists(config, 'maintenance_last_run') THEN
        RETURN 'infinity';
    END IF;
    RETURN config ->> 'maintenance_last_run';
END;
$fn$;

CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___default_partition_has_rows()
RETURNS boolean
LANGUAGE plpgsql
SET search_path = __PGQUEUE_SCHEMA__, public
AS $fn$
DECLARE
    default_partition regclass;
    has_rows boolean := false;
BEGIN
    SELECT i.inhrelid::regclass INTO default_partition
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid
    WHERE i.inhparent = '__PARTMAN_PARENT_QUALIFIED__'::regclass
        AND pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT';

    IF default_partition IS NOT NULL THEN
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM %s)', default_partition) INTO has_rows;
    END IF;
    RETURN has_rows;
END;
$fn$;

-- Whether there is something to move, create or drop. Partition maintenance locks the whole queue, and while it waits for
-- that, e.g. because of a long transaction, producers and consumers queue up behind it. Most runs have nothing to do.
CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___partition_work_pending()
RETURNS boolean
LANGUAGE plpgsql
SET search_path = __PGQUEUE_SCHEMA__, public
AS $fn$
DECLARE
    partman_schema text;
    part_interval interval;
    premake_count int;
    keep interval;
    oldest_end timestamptz;
    newest_start timestamptz;
BEGIN
    SELECT n.nspname INTO partman_schema
    FROM pg_extension e
    JOIN pg_namespace n ON n.oid = e.extnamespace
    WHERE e.extname = 'pg_partman';

    EXECUTE format(
        'SELECT partition_interval::interval, premake, retention::interval FROM %I.part_config WHERE parent_table = $1',
        partman_schema
    ) INTO part_interval, premake_count, keep USING '__PARTMAN_PARENT_QUALIFIED__';

    SELECT MIN(bounds[2]::timestamptz), MAX(bounds[1]::timestamptz) INTO oldest_end, newest_start
    FROM pg_inherits i
    JOIN pg_class c ON c.oid = i.inhrelid
    CROSS JOIN LATERAL regexp_match(
        pg_get_expr(c.relpartbound, c.oid), $re$FROM \('([^']+)'\) TO \('([^']+)'\)$re$
    ) bounds
    WHERE i.inhparent = '__PARTMAN_PARENT_QUALIFIED__'::regclass;

    -- NULL, i.e. not registered or no partitions: let maintenance find out what is wrong
    RETURN COALESCE(newest_start < now() + (premake_count - 1) * part_interval, true)
        OR COALESCE(oldest_end < now() - keep, false)
        OR __PGQUEUE_PREFIX___default_partition_has_rows();
END;
$fn$;

CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___apply_retention()
RETURNS void
LANGUAGE plpgsql
SET search_path = __PGQUEUE_SCHEMA__, public
AS $fn$
DECLARE
    deleted int;
    maxiter int := 50;
    i int := 0;
    batch int := __BATCH_DELETE_LIMIT__;
    maintenance_start timestamptz;
    moved bigint;
    rows_left boolean := false;
BEGIN
    -- Leases of messages that an earlier run deleted; no foreign key cascades to them. A lease is only inserted after its
    -- message is committed, so a statement that sees the lease also sees the message if it still exists. Not those of
    -- messages deleted below: a consumer can still see these messages until this commits. It would wait for the lease
    -- while it has read the message table, and partition maintenance waits for that table: a deadlock.
    -- SKIP LOCKED, because a consumer can still ack such leases, several in one transaction and in any order. The next
    -- run deletes those.
    WITH orphan AS MATERIALIZED (
        SELECT l.id
        FROM __PGQUEUE_PREFIX___message_group_lease l
        WHERE NOT EXISTS (
            SELECT 1
            FROM __PGQUEUE_PREFIX___message m
            WHERE m.id = l.message_id
                AND m.enqueued_at = l.message_enqueued_at
        )
        FOR UPDATE OF l SKIP LOCKED
    )
    DELETE FROM __PGQUEUE_PREFIX___message_group_lease l
    USING orphan
    WHERE l.id = orphan.id;

    -- Every delete below keeps the newest message of each topic partition (m_anchor). It is looked up once
    -- per batch and topic partition: a lookup per message gets slower with every batch, because it has to skip the rows
    -- deleted so far, and an aggregate over all messages is slow even if there is nothing to delete.
    i := 0;
    LOOP
        i := i + 1;
        EXIT WHEN i > maxiter;

        WITH m_anchor AS MATERIALIZED (
            SELECT a.topic_id, a.partition_id, newest.enqueue_seq
            FROM __PGQUEUE_PREFIX___message_sequence a
            CROSS JOIN LATERAL (
                SELECT b.enqueue_seq
                FROM __PGQUEUE_PREFIX___message b
                WHERE b.topic_id = a.topic_id AND b.partition_id = a.partition_id
                ORDER BY b.enqueue_seq DESC
                LIMIT 1
            ) newest
        )
        DELETE FROM __PGQUEUE_PREFIX___message m
        WHERE m.id IN (
            SELECT ms.id
            FROM __PGQUEUE_PREFIX___message ms
            INNER JOIN __PGQUEUE_PREFIX___topic t ON t.id = ms.topic_id
            INNER JOIN m_anchor ON m_anchor.topic_id = ms.topic_id AND m_anchor.partition_id = ms.partition_id
            WHERE t.retention_max_age_seconds > 0
                AND ms.enqueued_at < now() - (t.retention_max_age_seconds * interval '1 second')
                AND ms.enqueue_seq < m_anchor.enqueue_seq
            LIMIT batch
        );

        GET DIAGNOSTICS deleted = ROW_COUNT;
        EXIT WHEN deleted = 0;
    END LOOP;

    -- Size caps: delete the oldest messages of a topic, and stop at its cap. A batch holds the oldest messages of all
    -- topics over their cap, so its rows of one topic are the oldest ones of that topic.
    -- The order is unique (id): concurrent runs must pick the same messages, or together they delete too many.
    i := 0;
    LOOP
        i := i + 1;
        EXIT WHEN i > maxiter;
        EXIT WHEN NOT EXISTS (SELECT 1 FROM __PGQUEUE_PREFIX___topic t WHERE t.max_rows_per_topic > 0);

        WITH m_anchor AS MATERIALIZED (
            SELECT a.topic_id, a.partition_id, newest.enqueue_seq
            FROM __PGQUEUE_PREFIX___message_sequence a
            CROSS JOIN LATERAL (
                SELECT b.enqueue_seq
                FROM __PGQUEUE_PREFIX___message b
                WHERE b.topic_id = a.topic_id AND b.partition_id = a.partition_id
                ORDER BY b.enqueue_seq DESC
                LIMIT 1
            ) newest
        )
        DELETE FROM __PGQUEUE_PREFIX___message m
        WHERE m.id IN (
            SELECT oldest.id
            FROM (
                SELECT
                    candidate.id,
                    candidate.excess,
                    row_number() OVER w - 1 AS rows_before
                FROM (
                    SELECT ms.id, ms.topic_id, ms.enqueued_at, ms.enqueue_seq, cnt.c - t.max_rows_per_topic AS excess
                    FROM __PGQUEUE_PREFIX___message ms
                    INNER JOIN __PGQUEUE_PREFIX___topic t ON t.id = ms.topic_id
                    INNER JOIN m_anchor ON m_anchor.topic_id = ms.topic_id AND m_anchor.partition_id = ms.partition_id
                    INNER JOIN (
                        SELECT m2.topic_id, COUNT(*) AS c
                        FROM __PGQUEUE_PREFIX___message m2
                        GROUP BY m2.topic_id
                    ) cnt ON cnt.topic_id = ms.topic_id
                    WHERE t.max_rows_per_topic > 0
                        AND cnt.c > t.max_rows_per_topic
                        AND ms.enqueue_seq < m_anchor.enqueue_seq
                    ORDER BY ms.enqueued_at ASC, ms.enqueue_seq ASC, ms.id ASC
                    LIMIT batch
                ) candidate
                WINDOW w AS (
                    PARTITION BY candidate.topic_id
                    ORDER BY candidate.enqueued_at, candidate.enqueue_seq, candidate.id
                    ROWS UNBOUNDED PRECEDING
                )
            ) oldest
            WHERE oldest.rows_before < oldest.excess
        );

        GET DIAGNOSTICS deleted = ROW_COUNT;
        EXIT WHEN deleted = 0;
    END LOOP;

    i := 0;
    LOOP
        i := i + 1;
        EXIT WHEN i > maxiter;
        EXIT WHEN NOT EXISTS (SELECT 1 FROM __PGQUEUE_PREFIX___topic t WHERE t.max_total_payload_bytes > 0);

        WITH m_anchor AS MATERIALIZED (
            SELECT a.topic_id, a.partition_id, newest.enqueue_seq
            FROM __PGQUEUE_PREFIX___message_sequence a
            CROSS JOIN LATERAL (
                SELECT b.enqueue_seq
                FROM __PGQUEUE_PREFIX___message b
                WHERE b.topic_id = a.topic_id AND b.partition_id = a.partition_id
                ORDER BY b.enqueue_seq DESC
                LIMIT 1
            ) newest
        )
        DELETE FROM __PGQUEUE_PREFIX___message m
        WHERE m.id IN (
            SELECT oldest.id
            FROM (
                SELECT
                    candidate.id,
                    candidate.excess,
                    SUM(candidate.payload_bytes) OVER w - candidate.payload_bytes AS bytes_before
                FROM (
                    SELECT ms.id, ms.topic_id, ms.enqueued_at, ms.enqueue_seq, ms.payload_bytes,
                        tot.s - t.max_total_payload_bytes AS excess
                    FROM __PGQUEUE_PREFIX___message ms
                    INNER JOIN __PGQUEUE_PREFIX___topic t ON t.id = ms.topic_id
                    INNER JOIN m_anchor ON m_anchor.topic_id = ms.topic_id AND m_anchor.partition_id = ms.partition_id
                    INNER JOIN (
                        SELECT m2.topic_id, COALESCE(SUM(m2.payload_bytes), 0) AS s
                        FROM __PGQUEUE_PREFIX___message m2
                        GROUP BY m2.topic_id
                    ) tot ON tot.topic_id = ms.topic_id
                    WHERE t.max_total_payload_bytes > 0
                        AND tot.s > t.max_total_payload_bytes
                        AND ms.enqueue_seq < m_anchor.enqueue_seq
                    ORDER BY ms.enqueued_at ASC, ms.enqueue_seq ASC, ms.id ASC
                    LIMIT batch
                ) candidate
                WINDOW w AS (
                    PARTITION BY candidate.topic_id
                    ORDER BY candidate.enqueued_at, candidate.enqueue_seq, candidate.id
                    ROWS UNBOUNDED PRECEDING
                )
            ) oldest
            WHERE oldest.bytes_before < oldest.excess
        );

        GET DIAGNOSTICS deleted = ROW_COUNT;
        EXIT WHEN deleted = 0;
    END LOOP;

    i := 0;
    LOOP
        i := i + 1;
        EXIT WHEN i > maxiter;

        WITH m_anchor AS MATERIALIZED (
            SELECT a.topic_id, a.partition_id, newest.enqueue_seq
            FROM __PGQUEUE_PREFIX___message_sequence a
            CROSS JOIN LATERAL (
                SELECT b.enqueue_seq
                FROM __PGQUEUE_PREFIX___message b
                WHERE b.topic_id = a.topic_id AND b.partition_id = a.partition_id
                ORDER BY b.enqueue_seq DESC
                LIMIT 1
            ) newest
        )
        DELETE FROM __PGQUEUE_PREFIX___message m
        WHERE m.id IN (
            SELECT ms.id
            FROM __PGQUEUE_PREFIX___message ms
            INNER JOIN __PGQUEUE_PREFIX___topic t ON t.id = ms.topic_id
            INNER JOIN m_anchor ON m_anchor.topic_id = ms.topic_id AND m_anchor.partition_id = ms.partition_id
            LEFT JOIN __PGQUEUE_PREFIX___message_sequence used
                ON used.topic_id = ms.topic_id AND used.partition_id = ms.partition_id
            WHERE t.aggressive_retention = true
                AND EXISTS (
                    SELECT 1 FROM __PGQUEUE_PREFIX___consumer_registration cr
                    WHERE cr.topic_id = ms.topic_id
                )
                AND NOT EXISTS (
                    SELECT 1
                    FROM __PGQUEUE_PREFIX___consumer_registration cr_ahead
                    INNER JOIN __PGQUEUE_PREFIX___consumer_offset co_ahead
                        ON co_ahead.consumer_group = cr_ahead.consumer_group
                        AND co_ahead.topic_id = ms.topic_id
                        AND co_ahead.partition_id = ms.partition_id
                    WHERE cr_ahead.topic_id = ms.topic_id
                        AND co_ahead.offset_value > used.last_seq
                )
                AND NOT EXISTS (
                    SELECT 1
                    FROM __PGQUEUE_PREFIX___consumer_registration cr2
                    WHERE cr2.topic_id = ms.topic_id
                        AND NOT EXISTS (
                            SELECT 1
                            FROM __PGQUEUE_PREFIX___consumer_offset co
                            WHERE co.consumer_group = cr2.consumer_group
                                AND co.topic_id = ms.topic_id
                                AND co.partition_id = ms.partition_id
                                AND co.offset_value >= ms.enqueue_seq
                        )
                )
                AND ms.enqueue_seq < m_anchor.enqueue_seq
            LIMIT batch
        );

        GET DIAGNOSTICS deleted = ROW_COUNT;
        EXIT WHEN deleted = 0;
    END LOOP;

    -- Keep the deletes above even when partition maintenance fails.
    BEGIN
        PERFORM __PGQUEUE_PREFIX___sync_partition_retention();
        IF __PGQUEUE_PREFIX___partition_work_pending() THEN
            PERFORM __PGQUEUE_PREFIX___lock_for_maintenance(10);
            -- Again: a topic may have changed before the lock
            PERFORM __PGQUEUE_PREFIX___sync_partition_retention();
            -- A few intervals per run, because the queue is locked meanwhile. More than one, so that a daily run catches up.
            moved := __PGQUEUE_PREFIX___drain_default_partition(3);
            rows_left := moved > 0 AND __PGQUEUE_PREFIX___default_partition_has_rows();
            IF NOT rows_left THEN
                maintenance_start := clock_timestamp();
__PGQUEUE_APPLY_RETENTION_PARTMAN_TAIL__
                IF COALESCE(__PGQUEUE_PREFIX___last_partman_run() < maintenance_start, true) THEN
                    RAISE EXCEPTION 'pg_partman returned without maintaining the message table';
                END IF;
            END IF;
        END IF;
        IF rows_left THEN
            -- Neither a success nor a skip: it goes on with the next run
            RAISE NOTICE 'pgQueue: moved % rows out of the default partition; the next retention run continues', moved;
        ELSE
            UPDATE __PGQUEUE_PREFIX___maintenance_status
            SET last_success_at = clock_timestamp(), consecutive_failures = 0, consecutive_skips = 0;
        END IF;
    EXCEPTION WHEN lock_not_available THEN
        UPDATE __PGQUEUE_PREFIX___maintenance_status
        SET last_skip_at = clock_timestamp(), last_skip_message = SQLERRM, consecutive_skips = consecutive_skips + 1;
        RAISE WARNING 'pgQueue: partition maintenance skipped until the next retention run: %', SQLERRM;
    WHEN OTHERS THEN
        PERFORM __PGQUEUE_PREFIX___record_maintenance_failure(SQLSTATE, SQLERRM);
        RAISE WARNING 'pgQueue: partition maintenance failed and will be retried by the next retention run: % (SQLSTATE %)',
            SQLERRM, SQLSTATE;
    END;

    -- Also when maintenance failed, because the deletes above leave gaps too.
    BEGIN
        PERFORM __PGQUEUE_PREFIX___skip_deleted_messages();
    EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
        RAISE NOTICE 'pgQueue: consumer offsets are in use; the next retention run moves them past deleted messages';
    END;
END;
$fn$;

-- The setup can run as another role than the owner of the message table, e.g. as a superuser. Services and retention may
-- run as that owner, so it gets everything that the setup created, including partitions: only an owner can drop them.
DO $owner$
DECLARE
    queue_owner oid;
    owned record;
BEGIN
    SELECT relowner INTO queue_owner FROM pg_class WHERE oid = '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___message'::regclass;

    FOR owned IN
        SELECT 'TABLE' AS kind, c.oid::regclass::text AS name
        FROM pg_class c
        WHERE c.relowner <> queue_owner
            AND (
                c.oid IN (SELECT relid FROM pg_partition_tree('__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___message'::regclass))
                OR c.oid IN (
                    '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___message_sequence'::regclass,
                    '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___maintenance_status'::regclass,
                    '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___skipped_messages'::regclass
                )
            )
        UNION ALL
        SELECT 'FUNCTION', p.oid::regprocedure::text
        FROM pg_proc p
        WHERE p.proowner <> queue_owner
            -- Exact signatures, because others may have created overloads
            AND p.oid IN (
                '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___lock_for_maintenance(int, boolean)'::regprocedure,
                '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___assign_enqueue_seq()'::regprocedure,
                '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___record_maintenance_failure(text, text)'::regprocedure,
                '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___drain_default_partition(int)'::regprocedure,
                '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___sync_partition_retention()'::regprocedure,
                '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___skip_deleted_messages()'::regprocedure,
                '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___last_partman_run()'::regprocedure,
                '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___default_partition_has_rows()'::regprocedure,
                '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___partition_work_pending()'::regprocedure,
                '__PGQUEUE_SCHEMA__.__PGQUEUE_PREFIX___apply_retention()'::regprocedure
            )
    LOOP
        BEGIN
            EXECUTE format('ALTER %s %s OWNER TO %s', owned.kind, owned.name, queue_owner::regrole);
        EXCEPTION WHEN insufficient_privilege THEN
            EXECUTE format('GRANT ALL ON %s %s TO %s', owned.kind, owned.name, queue_owner::regrole);
            RAISE WARNING 'pgQueue: % could not give % to %, which only got privileges on it: %',
                current_user, owned.name, queue_owner::regrole, SQLERRM;
        END;
    END LOOP;
END
$owner$;
