-- Contract phase: each reading must belong to a known device.
--
-- During the migration, a reading could arrive before its device (dual-write
-- started before the backfill), so V1 had no foreign key. Now Postgres is the
-- only store, and the service checks the device before it writes a reading.
--
-- NOT VALID adds the constraint with only a short lock: it checks only the new
-- rows. VALIDATE CONSTRAINT then checks the existing rows, and writes continue
-- during the check. The two statements must run in separate transactions (see
-- V3__readings_device_fk.sql.conf). PostgreSQL 18 and later support NOT VALID
-- foreign keys on partitioned tables. Each new partition gets the constraint.
--
-- If a reading has no device, VALIDATE fails and the service does not start.
-- Then find the orphan readings before you deploy again.

ALTER TABLE readings
  ADD CONSTRAINT readings_device_id_fkey
  FOREIGN KEY (device_id) REFERENCES devices
  NOT VALID;

ALTER TABLE readings VALIDATE CONSTRAINT readings_device_id_fkey;
