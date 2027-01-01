-- Keeps enqueue_seq increasing after retention has removed the newest messages of a topic partition.
-- Tokens: __PGQUEUE_PREFIX__, __PGQUEUE_SCHEMA__

-- Takes the locks that partition maintenance needs, and holds them until the transaction ends; raises
-- lock_not_available after max_attempts. Adding a partition also locks the tables the message table refers to, and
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
            LOCK TABLE __PGQUEUE_PREFIX___topic, __PGQUEUE_PREFIX___content_type IN SHARE ROW EXCLUSIVE MODE;
            LOCK TABLE __PGQUEUE_PREFIX___message, __PGQUEUE_PREFIX___message_group_lease IN ACCESS EXCLUSIVE MODE;
            LOCK TABLE __PGQUEUE_PREFIX___consumer_offset IN SHARE ROW EXCLUSIVE MODE;
            RETURN;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            IF attempt >= max_attempts THEN
                RAISE EXCEPTION 'pgQueue: another session kept the queue tables locked for % attempts', attempt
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
-- sequences become visible in order, like the advisory lock that producers take.
CREATE OR REPLACE FUNCTION __PGQUEUE_PREFIX___assign_enqueue_seq()
RETURNS trigger
LANGUAGE plpgsql
SET search_path = __PGQUEUE_SCHEMA__, public
AS $fn$
BEGIN
    -- Not a new message, but one that is moved between partitions or restored
    IF NEW.enqueued_at <> now() THEN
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

CREATE OR REPLACE TRIGGER __PGQUEUE_PREFIX___assign_enqueue_seq
    BEFORE INSERT ON __PGQUEUE_PREFIX___message
    FOR EACH ROW EXECUTE FUNCTION __PGQUEUE_PREFIX___assign_enqueue_seq();

INSERT INTO __PGQUEUE_PREFIX___message_sequence AS s (topic_id, partition_id, last_seq)
SELECT used.topic_id, used.partition_id, MAX(used.seq)
FROM (
    SELECT topic_id, partition_id, MAX(enqueue_seq) AS seq
    FROM __PGQUEUE_PREFIX___message
    GROUP BY topic_id, partition_id
    UNION ALL
    SELECT topic_id, partition_id, MAX(offset_value)
    FROM __PGQUEUE_PREFIX___consumer_offset
    GROUP BY topic_id, partition_id
) used
GROUP BY used.topic_id, used.partition_id
ON CONFLICT (topic_id, partition_id) DO UPDATE SET last_seq = GREATEST(s.last_seq, EXCLUDED.last_seq);
