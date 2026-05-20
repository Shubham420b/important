-- liquibase formatted sql
-- Migration: organization 3.5 -> 4.1

-- changeset organization:4.1-1 splitStatements:false
-- Add passpoint JSONB column to Venue
ALTER TABLE "Venue" ADD COLUMN "passpoint" JSONB;
-- rollback ALTER TABLE "Venue" DROP COLUMN "passpoint";

-- changeset organization:4.1-2 splitStatements:false
-- Add country VARCHAR column to Venue
ALTER TABLE "Venue" ADD COLUMN "country" VARCHAR;
-- rollback ALTER TABLE "Venue" DROP COLUMN "country";

-- changeset organization:4.1-3 splitStatements:false
-- Change Venue.state default from 4 to 1
ALTER TABLE "Venue" ALTER COLUMN "state" SET DEFAULT 1;
-- rollback ALTER TABLE "Venue" ALTER COLUMN "state" SET DEFAULT 4;

-- changeset organization:4.1-4 splitStatements:false
-- Add passpoint, advanced_passpoint, ssh, and ucentral_tools to Organization.capabilities default
ALTER TABLE "Organization" ALTER COLUMN "capabilities" SET DEFAULT '{"mfa": {"ok": false}, "ols": {"ok": true}, "ssh": {"ap": false, "switch": false}, "sso": {"ok": false, "restrict_permissions": ["4:identity"]}, "tos": {"ok": true}, "vwh": {"ok": false}, "vxlan": {"ok": false}, "passpoint": {"ok": false}, "lidar_scan": {"ok": false}, "marketplace": {"ok": true}, "notifications": {"ok": true}, "ucentral_tools": {"ok": false}, "third_party_model": {"ok": false}, "advanced_passpoint": {"ok": false}}';
-- rollback ALTER TABLE "Organization" ALTER COLUMN "capabilities" SET DEFAULT '{"mfa": {"ok": false}, "ols": {"ok": true}, "sso": {"ok": false, "restrict_permissions": ["4:identity"]}, "tos": {"ok": true}, "vwh": {"ok": false}, "vxlan": {"ok": false}, "lidar_scan": {"ok": false}, "marketplace": {"ok": true}, "notifications": {"ok": true}, "third_party_model": {"ok": false}}';

-- changeset organization:4.1-5 splitStatements:false
-- Backfill ssh capability for existing organizations
UPDATE "Organization" SET "capabilities" = "capabilities" || '{"ssh": {"ap": false, "switch": false}}'::jsonb WHERE NOT ("capabilities" ?? 'ssh');
-- rollback UPDATE "Organization" SET "capabilities" = "capabilities" - 'ssh' WHERE "capabilities" ?? 'ssh';

-- changeset organization:4.1-6 splitStatements:false
-- Backfill ucentral_tools capability for existing organizations
UPDATE "Organization" SET "capabilities" = "capabilities" || '{"ucentral_tools": {"ok": false}}'::jsonb WHERE NOT ("capabilities" ?? 'ucentral_tools');
-- rollback UPDATE "Organization" SET "capabilities" = "capabilities" - 'ucentral_tools' WHERE "capabilities" ?? 'ucentral_tools';

-- changeset organization:4.1-7 splitStatements:false
-- Backfill passpoint capability for existing organizations
UPDATE "Organization" SET "capabilities" = "capabilities" || '{"passpoint": {"ok": false}}'::jsonb WHERE NOT ("capabilities" ?? 'passpoint');
-- rollback UPDATE "Organization" SET "capabilities" = "capabilities" - 'passpoint' WHERE "capabilities" ?? 'passpoint';

-- changeset organization:4.1-8 splitStatements:false
-- Backfill advanced_passpoint capability for existing organizations
UPDATE "Organization" SET "capabilities" = "capabilities" || '{"advanced_passpoint": {"ok": false}}'::jsonb WHERE NOT ("capabilities" ?? 'advanced_passpoint');
-- rollback UPDATE "Organization" SET "capabilities" = "capabilities" - 'advanced_passpoint' WHERE "capabilities" ?? 'advanced_passpoint';