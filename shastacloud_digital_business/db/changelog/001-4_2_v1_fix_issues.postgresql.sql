-- liquibase formatted sql

-- changeset digitalbusiness:4.2-fix-1 splitStatements:false
-- comment: Add missing FK on Ticket.venue_id referencing Venue table.
-- Backfill: NULL out any orphan venue_id (e.g. legacy 0 placeholders) so the FK can be added.
UPDATE "Ticket" t
   SET "venue_id" = NULL
 WHERE "venue_id" IS NOT NULL
   AND NOT EXISTS (SELECT 1 FROM "Venue" v WHERE v."venue_id" = t."venue_id");

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.table_constraints
        WHERE constraint_name = 'fk_venue_id' AND table_name = 'Ticket'
    ) THEN
        ALTER TABLE "Ticket" ADD CONSTRAINT "fk_venue_id"
            FOREIGN KEY ("venue_id") REFERENCES "Venue" ("venue_id")
            ON UPDATE SET NULL ON DELETE CASCADE;
    END IF;
END
$$;
--rollback ALTER TABLE "Ticket" DROP CONSTRAINT IF EXISTS "fk_venue_id";

-- changeset digitalbusiness:4.2-fix-2 splitStatements:false
-- comment: Add missing FK on Ticket.status referencing status lookup table
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.table_constraints
        WHERE constraint_name = 'fk_status' AND table_name = 'Ticket'
    ) THEN
        ALTER TABLE "Ticket" ADD CONSTRAINT "fk_status"
            FOREIGN KEY ("status") REFERENCES "status" ("status_id")
            ON UPDATE SET NULL ON DELETE CASCADE;
    END IF;
END
$$;
--rollback ALTER TABLE "Ticket" DROP CONSTRAINT IF EXISTS "fk_status";

-- changeset digitalbusiness:4.2-fix-3 splitStatements:false
-- comment: Remove auto-generation on Organization.org_id if it exists (qa01 divergence)
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'Organization' AND column_name = 'org_id' AND is_identity = 'YES'
    ) THEN
        ALTER TABLE "Organization" ALTER COLUMN "org_id" DROP IDENTITY;
    END IF;
END
$$;
--rollback SELECT 1;

-- changeset digitalbusiness:4.2-fix-4 splitStatements:false
-- comment: Add missing Organization self-referential FK (parent_org_id → org_id) if not present (test01/dog01)
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.table_constraints
        WHERE constraint_name = 'fk_org_id' AND table_name = 'Organization'
    ) THEN
        ALTER TABLE "Organization" ADD CONSTRAINT "fk_org_id"
            FOREIGN KEY ("parent_org_id") REFERENCES "Organization" ("org_id")
            ON UPDATE SET NULL ON DELETE CASCADE;
    END IF;
END
$$;
--rollback ALTER TABLE "Organization" DROP CONSTRAINT IF EXISTS "fk_org_id";

-- changeset digitalbusiness:4.2-fix-5
-- comment: Make Ticket.severity NOT NULL across all envs (nullable in prod/stg, NOT NULL in lower envs)
-- Backfill existing NULL severity rows with default value 2 before adding NOT NULL constraint
UPDATE "Ticket" SET "severity" = 2 WHERE "severity" IS NULL;
ALTER TABLE "Ticket" ALTER COLUMN "severity" SET NOT NULL;
--rollback ALTER TABLE "Ticket" ALTER COLUMN "severity" DROP NOT NULL;

-- changeset digitalbusiness:4.2-fix-6
-- comment: Add DEFAULT TRUE to Ticket.read across all envs (missing in prod/stg/qa01)
ALTER TABLE "Ticket" ALTER COLUMN "read" SET DEFAULT TRUE;
--rollback ALTER TABLE "Ticket" ALTER COLUMN "read" DROP DEFAULT;

-- changeset digitalbusiness:4.2-fix-7
-- comment: Add DEFAULT TRUE to is_active columns where missing (qa01).
ALTER TABLE "Identity" ALTER COLUMN "is_active" SET DEFAULT TRUE;
ALTER TABLE "Organization" ALTER COLUMN "is_active" SET DEFAULT TRUE;
ALTER TABLE "Ticket" ALTER COLUMN "is_active" SET DEFAULT TRUE;
--rollback ALTER TABLE "Identity" ALTER COLUMN "is_active" DROP DEFAULT;
--rollback ALTER TABLE "Organization" ALTER COLUMN "is_active" DROP DEFAULT;
--rollback ALTER TABLE "Ticket" ALTER COLUMN "is_active" DROP DEFAULT;

-- changeset digitalbusiness:4.2-fix-8
-- comment: Drop Ticket performance indexes that exist only in qa01 for consistency
DROP INDEX IF EXISTS "Ticket_freshworks_ticket_id_is_active_idx";
DROP INDEX IF EXISTS "Ticket_org_id_is_active_idx";
DROP INDEX IF EXISTS "Ticket_org_id_is_active_status_idx";
--rollback CREATE INDEX "Ticket_freshworks_ticket_id_is_active_idx" ON "Ticket" ("freshworks_ticket_id", "is_active");
--rollback CREATE INDEX "Ticket_org_id_is_active_idx" ON "Ticket" ("org_id", "is_active");
--rollback CREATE INDEX "Ticket_org_id_is_active_status_idx" ON "Ticket" ("org_id", "is_active", "status");

-- changeset digitalbusiness:4.2-fix-9 splitStatements:false
-- comment: Rename IdentityRolewithOrg PK constraint to match table name (missing "Role" in prod/stg/dog01/qa01)
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.table_constraints
        WHERE constraint_name = 'IdentitywithOrg_pkey' AND table_name = 'IdentityRolewithOrg'
    ) AND NOT EXISTS (
        SELECT 1 FROM information_schema.table_constraints
        WHERE constraint_name = 'IdentityRolewithOrg_pkey' AND table_name = 'IdentityRolewithOrg'
    ) THEN
        ALTER TABLE "IdentityRolewithOrg" RENAME CONSTRAINT "IdentitywithOrg_pkey" TO "IdentityRolewithOrg_pkey";
    END IF;
END
$$;
--rollback SELECT 1;

-- changeset digitalbusiness:4.2-fix-10
-- comment: Drop redundant explicit sequence for Ticket.ticket_id if it exists (qa01 only)
DROP SEQUENCE IF EXISTS "ticket_ticket_id_seq";
--rollback SELECT 1;
