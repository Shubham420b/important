-- liquibase formatted sql

-- changeset digitalbusiness:4.2-1 splitStatements:false
-- comment: Add tag column to status table for ticket type applicability (SW-6208)
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'status' AND column_name = 'tag'
    ) THEN
        ALTER TABLE "status" ADD COLUMN "tag" TEXT[];
    END IF;
END
$$;
--rollback ALTER TABLE "status" DROP COLUMN IF EXISTS "tag";

-- changeset digitalbusiness:4.2-2 splitStatements:false
-- comment: Add user_settable column to status table to control UI editability (SW-6208)
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'status' AND column_name = 'user_settable'
    ) THEN
        ALTER TABLE "status" ADD COLUMN "user_settable" BOOLEAN DEFAULT FALSE;
    END IF;
END
$$;
--rollback ALTER TABLE "status" DROP COLUMN IF EXISTS "user_settable";

-- changeset digitalbusiness:4.2-3
-- comment: Insert new statuses for New Feature tickets (SW-6208)
INSERT INTO "status" (status_id, name, tag, user_settable)
VALUES
    (3, 'Pending', '{"New Feature"}', false),
    (8, 'Review', '{"New Feature"}', false),
    (9, 'Planning', '{"New Feature"}', false),
    (10, 'Committed', '{"New Feature"}', false),
    (11, 'Released', '{"New Feature"}', false)
ON CONFLICT (status_id) DO UPDATE
    SET name = EXCLUDED.name,
        tag = EXCLUDED.tag,
        user_settable = EXCLUDED.user_settable;
--rollback DELETE FROM "status" WHERE status_id IN (3, 8, 9, 10, 11);

-- changeset digitalbusiness:4.2-4
-- comment: Update existing statuses with tag and user_settable values (SW-6208)
UPDATE "status" SET tag = '{"Bug","New Feature"}', user_settable = true WHERE status_id IN (2, 4, 5, 6);
UPDATE "status" SET tag = '{"Bug","New Feature"}', user_settable = false WHERE status_id IN (7, 12);
--rollback UPDATE "status" SET tag = NULL, user_settable = NULL WHERE status_id IN (2, 4, 5, 6, 7, 12);

-- changeset digitalbusiness:4.2-5 splitStatements:false
-- comment: Add cc_emails column to Ticket table for watcher support at creation (SC-399)
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'Ticket' AND column_name = 'cc_emails'
    ) THEN
        ALTER TABLE "Ticket" ADD COLUMN "cc_emails" TEXT[];
    END IF;
END
$$;
--rollback ALTER TABLE "Ticket" DROP COLUMN IF EXISTS "cc_emails";

-- changeset digitalbusiness:4.2-6 splitStatements:false
-- comment: Convert Ticket.tags from TEXT (JSON-encoded array) to native TEXT[], preserving existing data. Uses a session-temp function because PG disallows subqueries inside ALTER ... USING expressions.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'Ticket' AND column_name = 'tags' AND data_type = 'text'
    ) THEN
        CREATE OR REPLACE FUNCTION pg_temp.tags_text_to_array(t text) RETURNS text[] AS $func$
            SELECT CASE
                WHEN t IS NULL OR t = '' THEN NULL
                ELSE ARRAY(SELECT jsonb_array_elements_text(t::jsonb))
            END;
        $func$ LANGUAGE sql IMMUTABLE;

        ALTER TABLE "Ticket"
            ALTER COLUMN "tags" TYPE TEXT[]
            USING pg_temp.tags_text_to_array(tags);
    END IF;
END
$$;
--rollback ALTER TABLE "Ticket" ALTER COLUMN "tags" TYPE TEXT USING array_to_json(tags)::text;

-- changeset digitalbusiness:4.2-7 splitStatements:false
-- comment: Convert Ticket.attachments from TEXT (JSON-encoded array of objects) to JSONB, preserving existing data
DO $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM information_schema.columns
        WHERE table_name = 'Ticket' AND column_name = 'attachments' AND data_type = 'text'
    ) THEN
        ALTER TABLE "Ticket"
            ALTER COLUMN "attachments" TYPE JSONB
            USING CASE
                WHEN attachments IS NULL OR attachments = '' THEN NULL
                ELSE attachments::jsonb
            END;
    END IF;
END
$$;
--rollback ALTER TABLE "Ticket" ALTER COLUMN "attachments" TYPE TEXT USING attachments::text;
