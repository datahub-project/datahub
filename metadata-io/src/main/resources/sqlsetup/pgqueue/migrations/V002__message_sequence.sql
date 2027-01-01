-- Keeps enqueue_seq increasing after retention has removed the newest messages of a topic partition.
-- Tokens: __PGQUEUE_PREFIX__, __PGQUEUE_SCHEMA__

-- Takes the locks that partition maintenance needs, and holds them until the transaction ends; raises
-- lock_not_available after max_attempts. The first one is pg_partman's own: run_maintenance returns without doing
-- anything while another session holds it, and a run for all tables may already have read an outdated partition retention. Adding a partition also locks the tables the message table refers to, and
-- pg_partman takes its locks in a different order than producers and consumers, which deadlocks with them. So this
-- takes all of them first, in the order enqueue uses (topic, then message), plus the offsets that retention updates. Waiting for less than deadlock_timeout (1s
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
            IF NOT pg_try_advisory_xact_lock(hashtext('pg_partman run_maintenance')) THEN
                RAISE EXCEPTION 'pg_partman maintenance is running in another session'
                    USING ERRCODE = 'lock_not_available';
            END IF;
            LOCK TABLE __PGQUEUE_PREFIX___topic, __PGQUEUE_PREFIX___content_type IN SHARE ROW EXCLUSIVE MODE;
            LOCK TABLE __PGQUEUE_PREFIX___message, __PGQUEUE_PREFIX___message_group_lease IN ACCESS EXCLUSIVE MODE;
            LOCK TABLE __PGQUEUE_PREFIX___consumer_offset IN SHARE ROW EXCLUSIVE MODE;
            RETURN;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            IF attempt >= max_attempts THEN
                RAISE EXCEPTION 'pgQueue: another session kept the queue tables locked for % attempts: %', attempt, SQLERRM
                    USING ERRCODE = 'lock_not_available',
                        HINT = 'Look for long or idle transactions on these tables in pg_stat_activity, then try again.';
            END IF;
        END;
        PERFORM pg_sleep(0.5);
    END LOOP;
END;
$fn$;

-- V003 needs these locks too. Gives up after about two minutes.
SELECT __PGQUEUE_PREFIX___lock_for_maintenance(120);

-- Highest enqueue_seq ever used per topic partition. Messages do not tell, because retention deletes them, and
-- committed offsets do not either: some readers keep their position outside the database.
CREATE TABLE IF NOT EXISTS __PGQUEUE_PREFIX___message_sequence (
    topic_id bigint NOT NULL REFERENCES __PGQUEUE_PREFIX___topic (id) ON DELETE CASCADE,
    partition_id int NOT NULL,
    last_seq bigint NOT NULL,
    PRIMARY KEY (topic_id, partition_id)
) WITH (fillfactor = 50);

-- A trigger, so that it also covers clients released before this table existed. They propose MAX(enqueue_seq) + 1 over
-- the messages that are left, and use the value that the INSERT returns. The row lock on message_sequence makes
-- sequences become visible in order, like the advisory lock that producers take. SECURITY DEFINER, because producers may
-- only have privileges on the message table; only its owner can attach the function to a table.
CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___assign_enqueue_seq()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, __PGQUEUE_SCHEMA__, pg_temp
AS $fn$
BEGIN
    -- Not a new message, but one that is moved between partitions or restored: keeps its sequence. Most of them need no
    -- update, and thousands of updates of one row in a transaction are slow.
    IF NEW.enqueued_at <> now() THEN
        IF NOT EXISTS (
            SELECT 1
            FROM __PGQUEUE_PREFIX___message_sequence s
            WHERE s.topic_id = NEW.topic_id
                AND s.partition_id = NEW.partition_id
                AND s.last_seq >= NEW.enqueue_seq
        ) THEN
            INSERT INTO __PGQUEUE_PREFIX___message_sequence AS s (topic_id, partition_id, last_seq)
            VALUES (NEW.topic_id, NEW.partition_id, NEW.enqueue_seq)
            ON CONFLICT (topic_id, partition_id)
                DO UPDATE SET last_seq = GREATEST(s.last_seq, EXCLUDED.last_seq);
        END IF;
        RETURN NEW;
    END IF;

    INSERT INTO __PGQUEUE_PREFIX___message_sequence AS s (topic_id, partition_id, last_seq)
    VALUES (NEW.topic_id, NEW.partition_id, NEW.enqueue_seq)
    ON CONFLICT (topic_id, partition_id)
        DO UPDATE SET last_seq = GREATEST(s.last_seq + 1, EXCLUDED.last_seq)
    RETURNING s.last_seq INTO NEW.enqueue_seq;
    RETURN NEW;
END;
$fn$;

REVOKE EXECUTE ON FUNCTION __PGQUEUE_PREFIX___assign_enqueue_seq() FROM PUBLIC;

CREATE OR REPLACE TRIGGER __PGQUEUE_PREFIX___assign_enqueue_seq
    BEFORE INSERT ON __PGQUEUE_PREFIX___message
    FOR EACH ROW EXECUTE FUNCTION __PGQUEUE_PREFIX___assign_enqueue_seq();

-- Committed offsets only count where no messages are left. An offset beyond the messages that exist (STUCK_AHEAD) is
-- wrong, and taking it as the last sequence would hide that: consumers, offset resets and the deletes of consumed
-- messages would all see a group that has read everything.
INSERT INTO __PGQUEUE_PREFIX___message_sequence AS s (topic_id, partition_id, last_seq)
SELECT topic_id, partition_id, COALESCE(m.seq, o.seq)
FROM (
    SELECT topic_id, partition_id, MAX(enqueue_seq) AS seq
    FROM __PGQUEUE_PREFIX___message
    GROUP BY topic_id, partition_id
) m
FULL JOIN (
    SELECT topic_id, partition_id, MAX(offset_value) AS seq
    FROM __PGQUEUE_PREFIX___consumer_offset
    GROUP BY topic_id, partition_id
) o USING (topic_id, partition_id)
ON CONFLICT (topic_id, partition_id) DO UPDATE SET last_seq = GREATEST(s.last_seq, EXCLUDED.last_seq);

-- Consumer groups whose offset was found beyond the messages (STUCK_AHEAD). They skip new messages up to that offset.
-- Comparing the offset with the log no longer shows this once the log has caught up, but the group has still not read
-- the messages in between. So a row stays until the offset is reset, and retention keeps consumed messages until then.
CREATE TABLE IF NOT EXISTS __PGQUEUE_PREFIX___offset_skew (
    consumer_group text NOT NULL,
    topic_id bigint NOT NULL REFERENCES __PGQUEUE_PREFIX___topic (id) ON DELETE CASCADE,
    partition_id int NOT NULL,
    committed_offset bigint NOT NULL,
    -- Newest message when this was found. A reset continues after it.
    resume_after bigint NOT NULL,
    detected_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_group, topic_id, partition_id)
);

CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___record_offset_skew()
RETURNS void
LANGUAGE sql
SET search_path = __PGQUEUE_SCHEMA__, public
AS $fn$
    INSERT INTO __PGQUEUE_PREFIX___offset_skew (
        consumer_group, topic_id, partition_id, committed_offset, resume_after
    )
    SELECT o.consumer_group, o.topic_id, o.partition_id, o.offset_value, s.last_seq
    FROM __PGQUEUE_PREFIX___consumer_offset o
    INNER JOIN __PGQUEUE_PREFIX___message_sequence s
        ON s.topic_id = o.topic_id AND s.partition_id = o.partition_id
    WHERE o.offset_value > s.last_seq
    ON CONFLICT (consumer_group, topic_id, partition_id) DO NOTHING;
$fn$;

SELECT __PGQUEUE_PREFIX___record_offset_skew();

-- Covers resets by services of earlier versions or plain SQL, which do not know the table. Moving the offset back is a
-- reset; commits never go below the offset that was found. SECURITY DEFINER for roles that only have privileges on the
-- older tables.
CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___clear_offset_skew()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, __PGQUEUE_SCHEMA__, pg_temp
AS $fn$
BEGIN
    DELETE FROM __PGQUEUE_PREFIX___offset_skew k
    WHERE k.consumer_group = NEW.consumer_group
        AND k.topic_id = NEW.topic_id
        AND k.partition_id = NEW.partition_id
        AND k.committed_offset > NEW.offset_value;
    RETURN NULL;
END;
$fn$;

REVOKE EXECUTE ON FUNCTION __PGQUEUE_PREFIX___clear_offset_skew() FROM PUBLIC;

CREATE OR REPLACE TRIGGER __PGQUEUE_PREFIX___clear_offset_skew
    AFTER UPDATE OF offset_value ON __PGQUEUE_PREFIX___consumer_offset
    FOR EACH ROW WHEN (NEW.offset_value < OLD.offset_value)
    EXECUTE FUNCTION __PGQUEUE_PREFIX___clear_offset_skew();
