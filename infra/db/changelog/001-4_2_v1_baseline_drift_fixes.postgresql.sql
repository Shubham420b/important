--liquibase formatted sql

-- Fixes for cross-environment drift surfaced in db/changelog/comparison.md.
-- All changesets are written idempotently so they run cleanly on every env
-- regardless of which one currently exhibits the drift.

-- changeset parth-truminds:001 splitStatements:false
-- Issue 1: drop the prod-only backup table.
DROP TABLE IF EXISTS "wiredports_backup";
-- rollback CREATE TABLE IF NOT EXISTS "wiredports_backup" ("infra_item_id" INTEGER, "port_id" INTEGER, "port_config" JSONB, "port_name" TEXT);

-- changeset parth-truminds:002 splitStatements:false
-- Issue 2: add FK InfraPassword.infra_item_id -> Infrastructure where missing.
-- NOT VALID skips the existing-row check so any orphan rows in prod/stg do
-- not block the migration; operators can VALIDATE CONSTRAINT after cleanup.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey)
        WHERE c.conrelid = '"InfraPassword"'::regclass
          AND c.contype = 'f'
          AND a.attname = 'infra_item_id'
    ) THEN
        ALTER TABLE "InfraPassword"
            ADD CONSTRAINT "fk_infra_item_id" FOREIGN KEY ("infra_item_id")
                REFERENCES "Infrastructure" ("infra_item_id")
                ON UPDATE SET NULL ON DELETE CASCADE
                NOT VALID;
    END IF;
END$$;
-- rollback ALTER TABLE "InfraPassword" DROP CONSTRAINT IF EXISTS "fk_infra_item_id";

-- changeset parth-truminds:003 splitStatements:false
-- Issue 3: add FK Inherit.infra_item_id -> Infrastructure where missing.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey)
        WHERE c.conrelid = '"Inherit"'::regclass
          AND c.contype = 'f'
          AND a.attname = 'infra_item_id'
    ) THEN
        ALTER TABLE "Inherit"
            ADD CONSTRAINT "fk_inherit_infra_item_id" FOREIGN KEY ("infra_item_id")
                REFERENCES "Infrastructure" ("infra_item_id")
                ON UPDATE SET NULL ON DELETE CASCADE
                NOT VALID;
    END IF;
END$$;
-- rollback ALTER TABLE "Inherit" DROP CONSTRAINT IF EXISTS "fk_inherit_infra_item_id";

-- changeset parth-truminds:004 splitStatements:false
-- Issue 4: add FK Infrastructure.venue_id -> Venue where missing.
-- ON DELETE SET NULL because venue_id has DEFAULT 0 (loose-coupling pattern);
-- cascading delete of infrastructure when a venue is removed would be too destructive.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint c
        JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = ANY(c.conkey)
        WHERE c.conrelid = '"Infrastructure"'::regclass
          AND c.contype = 'f'
          AND a.attname = 'venue_id'
    ) THEN
        ALTER TABLE "Infrastructure"
            ADD CONSTRAINT "fk_venue_id" FOREIGN KEY ("venue_id")
                REFERENCES "Venue" ("venue_id")
                ON UPDATE SET NULL ON DELETE SET NULL
                NOT VALID;
    END IF;
END$$;
-- rollback ALTER TABLE "Infrastructure" DROP CONSTRAINT IF EXISTS "fk_venue_id";

-- changeset parth-truminds:005 splitStatements:false
-- Issue 5: convert TIMESTAMP WITHOUT TIME ZONE -> WITH TIME ZONE.
-- Existing values are interpreted as UTC (matches the rest of the schema).
ALTER TABLE "temp_job"
    ALTER COLUMN "created_at" TYPE TIMESTAMP WITH TIME ZONE USING ("created_at" AT TIME ZONE 'UTC');
ALTER TABLE "temp_job"
    ALTER COLUMN "created_at" SET DEFAULT NOW();

ALTER TABLE "audit_sdk_migration"
    ALTER COLUMN "created_at"   TYPE TIMESTAMP WITH TIME ZONE USING ("created_at"   AT TIME ZONE 'UTC');
ALTER TABLE "audit_sdk_migration"
    ALTER COLUMN "updated_at"   TYPE TIMESTAMP WITH TIME ZONE USING ("updated_at"   AT TIME ZONE 'UTC');
ALTER TABLE "audit_sdk_migration"
    ALTER COLUMN "completed_at" TYPE TIMESTAMP WITH TIME ZONE USING ("completed_at" AT TIME ZONE 'UTC');

ALTER TABLE "vstack"
    ALTER COLUMN "created_at" TYPE TIMESTAMP WITH TIME ZONE USING ("created_at" AT TIME ZONE 'UTC');
ALTER TABLE "vstack"
    ALTER COLUMN "created_at" SET DEFAULT NOW();
ALTER TABLE "vstack"
    ALTER COLUMN "updated_at" TYPE TIMESTAMP WITH TIME ZONE USING ("updated_at" AT TIME ZONE 'UTC');
ALTER TABLE "vstack"
    ALTER COLUMN "updated_at" SET DEFAULT NOW();
-- rollback ALTER TABLE "temp_job" ALTER COLUMN "created_at" TYPE TIMESTAMP WITHOUT TIME ZONE USING ("created_at" AT TIME ZONE 'UTC');
-- rollback ALTER TABLE "temp_job" ALTER COLUMN "created_at" SET DEFAULT NOW();
-- rollback ALTER TABLE "audit_sdk_migration" ALTER COLUMN "created_at"   TYPE TIMESTAMP WITHOUT TIME ZONE USING ("created_at"   AT TIME ZONE 'UTC');
-- rollback ALTER TABLE "audit_sdk_migration" ALTER COLUMN "updated_at"   TYPE TIMESTAMP WITHOUT TIME ZONE USING ("updated_at"   AT TIME ZONE 'UTC');
-- rollback ALTER TABLE "audit_sdk_migration" ALTER COLUMN "completed_at" TYPE TIMESTAMP WITHOUT TIME ZONE USING ("completed_at" AT TIME ZONE 'UTC');
-- rollback ALTER TABLE "vstack" ALTER COLUMN "created_at" TYPE TIMESTAMP WITHOUT TIME ZONE USING ("created_at" AT TIME ZONE 'UTC');
-- rollback ALTER TABLE "vstack" ALTER COLUMN "created_at" SET DEFAULT NOW();
-- rollback ALTER TABLE "vstack" ALTER COLUMN "updated_at" TYPE TIMESTAMP WITHOUT TIME ZONE USING ("updated_at" AT TIME ZONE 'UTC');
-- rollback ALTER TABLE "vstack" ALTER COLUMN "updated_at" SET DEFAULT NOW();

-- changeset parth-truminds:006 splitStatements:false
-- Issue 6: drop the misnamed unique index. The unique_macc_address constraint
-- (added in baseline 4.1-37) already enforces uniqueness on mac_address.
DROP INDEX IF EXISTS "Failed Operation_serial_number_idx";
-- rollback CREATE UNIQUE INDEX "Failed Operation_serial_number_idx" ON "Failed Operation" USING btree ("mac_address");

-- changeset parth-truminds:007 splitStatements:false
-- Issue 7: enforce NOT NULL on the InfraType columns marked required:true in
-- src/models/infra-type.model.ts (tip_device_type, infra_category, LAN, ports,
-- uplink, USB, type). Existing NULL rows backfilled with placeholder values
-- so the SET NOT NULL succeeds.
UPDATE "InfraType" SET "tip_device_type" = 'unknown'    WHERE "tip_device_type" IS NULL;
UPDATE "InfraType" SET "infra_category"  = 1            WHERE "infra_category"  IS NULL;
UPDATE "InfraType" SET "LAN"             = 0            WHERE "LAN"             IS NULL;
UPDATE "InfraType" SET "ports"           = '{}'::json   WHERE "ports"           IS NULL;
UPDATE "InfraType" SET "uplink"          = 1            WHERE "uplink"          IS NULL;
UPDATE "InfraType" SET "USB"             = 1            WHERE "USB"             IS NULL;
UPDATE "InfraType" SET "type"            = 'Outdoor'    WHERE "type"            IS NULL;

ALTER TABLE "InfraType"
    ALTER COLUMN "tip_device_type" SET NOT NULL,
    ALTER COLUMN "infra_category"  SET NOT NULL,
    ALTER COLUMN "LAN"             SET NOT NULL,
    ALTER COLUMN "ports"           SET NOT NULL,
    ALTER COLUMN "uplink"          SET NOT NULL,
    ALTER COLUMN "USB"             SET NOT NULL,
    ALTER COLUMN "type"            SET NOT NULL;
-- rollback ALTER TABLE "InfraType" ALTER COLUMN "tip_device_type" DROP NOT NULL, ALTER COLUMN "infra_category" DROP NOT NULL, ALTER COLUMN "LAN" DROP NOT NULL, ALTER COLUMN "ports" DROP NOT NULL, ALTER COLUMN "uplink" DROP NOT NULL, ALTER COLUMN "USB" DROP NOT NULL, ALTER COLUMN "type" DROP NOT NULL;

-- changeset parth-truminds:008 splitStatements:false
-- Issue 8: replace the bare {} default with the valid JSONB literal.
ALTER TABLE "CommandHistory"
    ALTER COLUMN "status_details" SET DEFAULT '{}'::jsonb;
-- rollback ALTER TABLE "CommandHistory" ALTER COLUMN "status_details" DROP DEFAULT;

-- changeset parth-truminds:009 splitStatements:false
-- Issue 9: drop the prod-only suspicious '{}' default on installation_image.
ALTER TABLE "Infrastructure"
    ALTER COLUMN "installation_image" DROP DEFAULT;
-- rollback ALTER TABLE "Infrastructure" ALTER COLUMN "installation_image" SET DEFAULT '{}';

-- changeset parth-truminds:010 splitStatements:false
-- Issue 10: drop the orphan dog01-only sequence that references a Firmware
-- table which does not exist in any environment.
DROP SEQUENCE IF EXISTS "Firmware_firmware_id_seq";
-- rollback CREATE SEQUENCE IF NOT EXISTS "Firmware_firmware_id_seq" AS bigint START WITH 1 INCREMENT BY 1 MINVALUE 1 MAXVALUE 9223372036854775807 CACHE 1;

-- changeset parth-truminds:011 splitStatements:false
-- Issue 11: bring stg's Venue.vstack in line with the other envs
-- (DEFAULT FALSE NOT NULL). Backfill any existing NULL rows first.
UPDATE "Venue" SET "vstack" = FALSE WHERE "vstack" IS NULL;
ALTER TABLE "Venue"
    ALTER COLUMN "vstack" SET DEFAULT FALSE;
ALTER TABLE "Venue"
    ALTER COLUMN "vstack" SET NOT NULL;
-- rollback ALTER TABLE "Venue" ALTER COLUMN "vstack" DROP NOT NULL;
-- rollback ALTER TABLE "Venue" ALTER COLUMN "vstack" DROP DEFAULT;

-- changeset parth-truminds:012 splitStatements:false
-- Issue 12: drop the qa01-only Venue.default_venue column.
ALTER TABLE "Venue" DROP COLUMN IF EXISTS "default_venue";
-- rollback ALTER TABLE "Venue" ADD COLUMN IF NOT EXISTS "default_venue" BOOLEAN;

-- changeset parth-truminds:013 splitStatements:false
-- Issue 13: drop the test01-only DEFAULT TRUE on Organization.ols_enable so
-- every env has the same (no-default, nullable) shape.
ALTER TABLE "Organization"
    ALTER COLUMN "ols_enable" DROP DEFAULT;
-- rollback ALTER TABLE "Organization" ALTER COLUMN "ols_enable" SET DEFAULT TRUE;

-- changeset parth-truminds:014 splitStatements:false
-- Issue 14: replace ON UPDATE CASCADE with ON UPDATE SET NULL on the three
-- VenueNetworkPortMapping FKs to match the rest of the schema.
ALTER TABLE "VenueNetworkPortMapping" DROP CONSTRAINT IF EXISTS "fk_infra_type_id";
ALTER TABLE "VenueNetworkPortMapping"
    ADD CONSTRAINT "fk_infra_type_id" FOREIGN KEY ("infra_type_id")
        REFERENCES "InfraType" ("infra_type_id")
        ON UPDATE SET NULL ON DELETE CASCADE;

ALTER TABLE "VenueNetworkPortMapping" DROP CONSTRAINT IF EXISTS "fk_network_id";
ALTER TABLE "VenueNetworkPortMapping"
    ADD CONSTRAINT "fk_network_id" FOREIGN KEY ("network_id")
        REFERENCES "Network" ("network_id")
        ON UPDATE SET NULL ON DELETE CASCADE;

ALTER TABLE "VenueNetworkPortMapping" DROP CONSTRAINT IF EXISTS "fk_venue_id";
ALTER TABLE "VenueNetworkPortMapping"
    ADD CONSTRAINT "fk_venue_id" FOREIGN KEY ("venue_id")
        REFERENCES "Venue" ("venue_id")
        ON UPDATE SET NULL ON DELETE CASCADE;
-- rollback ALTER TABLE "VenueNetworkPortMapping" DROP CONSTRAINT IF EXISTS "fk_infra_type_id";
-- rollback ALTER TABLE "VenueNetworkPortMapping" ADD CONSTRAINT "fk_infra_type_id" FOREIGN KEY ("infra_type_id") REFERENCES "InfraType" ("infra_type_id") ON UPDATE CASCADE ON DELETE CASCADE;
-- rollback ALTER TABLE "VenueNetworkPortMapping" DROP CONSTRAINT IF EXISTS "fk_network_id";
-- rollback ALTER TABLE "VenueNetworkPortMapping" ADD CONSTRAINT "fk_network_id" FOREIGN KEY ("network_id") REFERENCES "Network" ("network_id") ON UPDATE CASCADE ON DELETE CASCADE;
-- rollback ALTER TABLE "VenueNetworkPortMapping" DROP CONSTRAINT IF EXISTS "fk_venue_id";
-- rollback ALTER TABLE "VenueNetworkPortMapping" ADD CONSTRAINT "fk_venue_id" FOREIGN KEY ("venue_id") REFERENCES "Venue" ("venue_id") ON UPDATE CASCADE ON DELETE CASCADE;

-- changeset parth-truminds:015 splitStatements:false
-- Issue 15: drop the divergent indexes that exist in some envs but not others
-- (composite (column, is_active) indexes on Infrastructure; qa01-only `nkey`
-- on BlockClient). After this every env has the index set encoded by the
-- baseline. The DO block matches Infrastructure indexes by name pattern so
-- unknown names are caught alongside the standard ones. `nkey` is dropped
-- via ALTER TABLE DROP CONSTRAINT — in qa01 it backs a UNIQUE constraint,
-- so dropping the index directly is rejected; dropping the constraint also
-- removes the backing index.
DO $$
DECLARE
    idx_name text;
BEGIN
    FOR idx_name IN
        SELECT indexname
        FROM pg_indexes
        WHERE schemaname = 'public'
          AND tablename  = 'Infrastructure'
          AND indexname ILIKE '%is_active%'
    LOOP
        EXECUTE format('DROP INDEX IF EXISTS %I', idx_name);
    END LOOP;
END$$;

ALTER TABLE "BlockClient" DROP CONSTRAINT IF EXISTS "nkey";
-- rollback empty
