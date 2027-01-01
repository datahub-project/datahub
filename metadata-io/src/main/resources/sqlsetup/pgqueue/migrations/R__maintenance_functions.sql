-- Topic retention on pgQueue message rows. Tokens: __PGQUEUE_PREFIX__, __PGQUEUE_SCHEMA__, __BATCH_DELETE_LIMIT__, __PGQUEUE_APPLY_RETENTION_PARTMAN_TAIL__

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
BEGIN
    -- Every delete below keeps the newest message of each topic partition (m_anchor). Its sequence is computed once per
    -- batch: a lookup per message gets slower with every batch, because it has to skip the rows deleted so far.
    i := 0;
    LOOP
        i := i + 1;
        EXIT WHEN i > maxiter;

        DELETE FROM __PGQUEUE_PREFIX___message m
        WHERE m.id IN (
            SELECT ms.id
            FROM __PGQUEUE_PREFIX___message ms
            INNER JOIN __PGQUEUE_PREFIX___topic t ON t.id = ms.topic_id
            INNER JOIN (
                SELECT a.topic_id, a.partition_id, MAX(a.enqueue_seq) AS enqueue_seq
                FROM __PGQUEUE_PREFIX___message a
                GROUP BY a.topic_id, a.partition_id
            ) m_anchor ON m_anchor.topic_id = ms.topic_id AND m_anchor.partition_id = ms.partition_id
            WHERE t.retention_max_age_seconds > 0
                AND ms.enqueued_at < now() - (t.retention_max_age_seconds * interval '1 second')
                AND ms.enqueue_seq < m_anchor.enqueue_seq
            LIMIT batch
        );

        GET DIAGNOSTICS deleted = ROW_COUNT;
        EXIT WHEN deleted = 0;
    END LOOP;

    i := 0;
    LOOP
        i := i + 1;
        EXIT WHEN i > maxiter;

        DELETE FROM __PGQUEUE_PREFIX___message m
        WHERE m.id IN (
            SELECT ms.id
            FROM __PGQUEUE_PREFIX___message ms
            INNER JOIN __PGQUEUE_PREFIX___topic t ON t.id = ms.topic_id
            INNER JOIN (
                SELECT a.topic_id, a.partition_id, MAX(a.enqueue_seq) AS enqueue_seq
                FROM __PGQUEUE_PREFIX___message a
                GROUP BY a.topic_id, a.partition_id
            ) m_anchor ON m_anchor.topic_id = ms.topic_id AND m_anchor.partition_id = ms.partition_id
            INNER JOIN (
                SELECT m2.topic_id, COUNT(*) AS c
                FROM __PGQUEUE_PREFIX___message m2
                GROUP BY m2.topic_id
            ) cnt ON cnt.topic_id = ms.topic_id
            WHERE t.max_rows_per_topic > 0
                AND cnt.c > t.max_rows_per_topic
                AND ms.enqueue_seq < m_anchor.enqueue_seq
            ORDER BY ms.enqueued_at ASC
            LIMIT batch
        );

        GET DIAGNOSTICS deleted = ROW_COUNT;
        EXIT WHEN deleted = 0;
    END LOOP;

    i := 0;
    LOOP
        i := i + 1;
        EXIT WHEN i > maxiter;

        DELETE FROM __PGQUEUE_PREFIX___message m
        WHERE m.id IN (
            SELECT ms.id
            FROM __PGQUEUE_PREFIX___message ms
            INNER JOIN __PGQUEUE_PREFIX___topic t ON t.id = ms.topic_id
            INNER JOIN (
                SELECT a.topic_id, a.partition_id, MAX(a.enqueue_seq) AS enqueue_seq
                FROM __PGQUEUE_PREFIX___message a
                GROUP BY a.topic_id, a.partition_id
            ) m_anchor ON m_anchor.topic_id = ms.topic_id AND m_anchor.partition_id = ms.partition_id
            INNER JOIN (
                SELECT m2.topic_id, COALESCE(SUM(m2.payload_bytes), 0) AS s
                FROM __PGQUEUE_PREFIX___message m2
                GROUP BY m2.topic_id
            ) tot ON tot.topic_id = ms.topic_id
            WHERE t.max_total_payload_bytes > 0
                AND tot.s > t.max_total_payload_bytes
                AND ms.enqueue_seq < m_anchor.enqueue_seq
            ORDER BY ms.enqueued_at ASC
            LIMIT batch
        );

        GET DIAGNOSTICS deleted = ROW_COUNT;
        EXIT WHEN deleted = 0;
    END LOOP;

    i := 0;
    LOOP
        i := i + 1;
        EXIT WHEN i > maxiter;

        DELETE FROM __PGQUEUE_PREFIX___message m
        WHERE m.id IN (
            SELECT ms.id
            FROM __PGQUEUE_PREFIX___message ms
            INNER JOIN __PGQUEUE_PREFIX___topic t ON t.id = ms.topic_id
            INNER JOIN (
                SELECT a.topic_id, a.partition_id, MAX(a.enqueue_seq) AS enqueue_seq
                FROM __PGQUEUE_PREFIX___message a
                GROUP BY a.topic_id, a.partition_id
            ) m_anchor ON m_anchor.topic_id = ms.topic_id AND m_anchor.partition_id = ms.partition_id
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
                        AND co_ahead.offset_value > m_anchor.enqueue_seq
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

    -- Leases of messages that are gone; no foreign key cascades to them. A lease is only inserted after its message is
    -- committed, so a statement that sees the lease also sees the message if it still exists. Not in batches: these
    -- would scan the messages once each, and all commit together anyway. Runs before partition maintenance, whose locks
    -- block the queue until commit, so leases of partitions dropped below are deleted by the next run.
    DELETE FROM __PGQUEUE_PREFIX___message_group_lease l
    WHERE NOT EXISTS (
        SELECT 1
        FROM __PGQUEUE_PREFIX___message m
        WHERE m.id = l.message_id
            AND m.enqueued_at = l.message_enqueued_at
    );

    -- Keep the deletes above even when partition maintenance fails.
    BEGIN
        PERFORM __PGQUEUE_PREFIX___lock_for_maintenance(10);
        PERFORM __PGQUEUE_PREFIX___drain_default_partition();
__PGQUEUE_APPLY_RETENTION_PARTMAN_TAIL__
    EXCEPTION WHEN OTHERS THEN
        RAISE WARNING 'pgQueue: partition maintenance failed and will be retried by the next retention run: % (SQLSTATE %)',
            SQLERRM, SQLSTATE;
    END;
END;
$fn$;
