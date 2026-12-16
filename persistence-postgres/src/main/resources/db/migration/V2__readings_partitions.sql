-- Maintains the daily partitions of readings. This replaces the TTL of Cassandra.
--
-- * Creates the partitions readings_pYYYYMMDD for each day in
--   [today - retention, today + days_ahead].
-- * Drops each partition whose upper bound is older than now() - retention.
--
-- Day boundaries are in UTC, whatever the TimeZone of the session.
-- The function is idempotent. There is no default partition: a reading outside
-- the partitions fails, and the service validates recordedAt before it writes.
CREATE FUNCTION maintain_readings_partitions(retention interval, days_ahead int)
RETURNS void
LANGUAGE plpgsql
AS $$
DECLARE
  utc_now    timestamp := now() AT TIME ZONE 'UTC';
  first_day  date := (utc_now - retention)::date;
  last_day   date := utc_now::date + days_ahead;
  day        date;
  name       text;
  part       record;
BEGIN
  -- Two service instances can start at the same time.
  PERFORM pg_advisory_xact_lock(hashtext('maintain_readings_partitions'));

  FOR day IN SELECT generate_series(first_day, last_day, interval '1 day')::date LOOP
    name := 'readings_p' || to_char(day, 'YYYYMMDD');
    IF to_regclass(name) IS NULL THEN
      EXECUTE format(
        'CREATE TABLE %I PARTITION OF readings FOR VALUES FROM (%L) TO (%L)',
        name,
        day::timestamp AT TIME ZONE 'UTC',
        (day + 1)::timestamp AT TIME ZONE 'UTC'
      );
    END IF;
  END LOOP;

  FOR part IN
    SELECT c.relname,
           to_date(substring(c.relname FROM 11), 'YYYYMMDD') AS day
      FROM pg_inherits i
      JOIN pg_class c ON c.oid = i.inhrelid
     WHERE i.inhparent = 'readings'::regclass
       AND c.relname ~ '^readings_p[0-9]{8}$'
  LOOP
    IF (part.day + 1)::timestamp AT TIME ZONE 'UTC' <= now() - retention THEN
      EXECUTE format('DROP TABLE %I', part.relname);
    END IF;
  END LOOP;
END;
$$;
