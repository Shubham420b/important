--liquibase formatted sql

-- ============================================================================
-- SW-4749 — Restructure InfraType API (Port Grouping refactor)
-- ============================================================================
-- One-shot migration. Run once at release. No dual-format read shim.
--
-- Changes:
--   1. Rename InfraType.LAN column -> InfraType.downlink
--   2. Add InfraType.switch_capabilities, common_capabilities, ap_capabilities (JSON)
--   3. Hoist `capabilities` / `commonCapabilities` / `apCapabilities`
--      out of `ports` into the new top-level columns. The legacy `capabilities`
--      key (switch-only payload) is hoisted into the `switch_capabilities`
--      column to make the device-class namespacing symmetric with
--      `ap_capabilities` / `common_capabilities`.
--   4. Flatten each row's `ports` JSON from
--        { LAN: [...], Uplink: [...] } (after hoist; Console ports are dropped)
--      into a flat ports array of items shaped:
--        { portNumber, interfaceRole, label, interfaceType, speed,
--          placementRow, placementColumn, inverted, poeLimit }
--      (InterfaceName is dropped — consumers derive it.)
--      Console ports are mgmt-only and not represented in the new model.
--   5. Update Profile rows so their embedded InfraType snapshots match the
--      new shape (lanPort -> downlinkPort).
--
-- Rollback policy (DDL-only reversal):
--   The JSON rewrites in steps 3-5 are destructive (original LAN/Uplink/
--   Console grouping and `lanPort` keys are not recoverable from the new
--   shape without a pre-migration backup). The --rollback below reverses
--   only the column-level DDL. Data must be restored from backup if a full
--   rollback is required.
-- ============================================================================

--changeset parth-truminds:003

-- ----------------------------------------------------------------------------
-- 1. Schema DDL
-- ----------------------------------------------------------------------------
ALTER TABLE "InfraType" RENAME COLUMN "LAN" TO "downlink";

ALTER TABLE "InfraType"
    ADD COLUMN IF NOT EXISTS "switch_capabilities" JSON,
    ADD COLUMN IF NOT EXISTS "common_capabilities" JSON,
    ADD COLUMN IF NOT EXISTS "ap_capabilities"     JSON;

-- ----------------------------------------------------------------------------
-- 2. Hoist sub-objects out of ports JSON into their own columns
-- ----------------------------------------------------------------------------
UPDATE "InfraType"
SET
    "switch_capabilities" = ("ports"::jsonb -> 'capabilities')::json,
    "common_capabilities" = ("ports"::jsonb -> 'commonCapabilities')::json,
    "ap_capabilities"     = ("ports"::jsonb -> 'apCapabilities')::json
WHERE "ports" IS NOT NULL
  AND jsonb_typeof("ports"::jsonb) = 'object';

-- ----------------------------------------------------------------------------
-- 3. Flatten ports.LAN / ports.Uplink / ports.Console into a single array
-- ----------------------------------------------------------------------------
WITH role_set AS (
    SELECT
        "infra_type_id",
        COALESCE(
            (
                SELECT jsonb_agg(
                    jsonb_build_object(
                        'portNumber',       (p ->> 'portNumber')::int,
                        'interfaceRole',    role,
                        'label',            COALESCE(p ->> 'label', (p ->> 'portNumber')),
                        'interfaceType',    p ->> 'InterfaceType',
                        'speed',            (p ->> 'Speed')::int,
                        'placementRow',     (p ->> 'placementRow')::int,
                        'placementColumn',  (p ->> 'placementColumn')::int,
                        'inverted',         COALESCE((p ->> 'inverted')::bool, false),
                        'poeLimit',         (p ->> 'POELimit')::int
                    )
                    ORDER BY (p ->> 'portNumber')::int
                )
                FROM (
                    SELECT jsonb_array_elements("ports"::jsonb -> 'LAN') AS p, 'Downlink' AS role
                    UNION ALL
                    SELECT jsonb_array_elements("ports"::jsonb -> 'Uplink') AS p, 'Uplink' AS role
                ) flat
            ),
            '[]'::jsonb
        ) AS new_ports
    FROM "InfraType"
    WHERE "ports" IS NOT NULL
      AND jsonb_typeof("ports"::jsonb) = 'object'
)
UPDATE "InfraType" it
SET "ports" = rs.new_ports::json
FROM role_set rs
WHERE it."infra_type_id" = rs."infra_type_id";

-- ----------------------------------------------------------------------------
-- 4. Profile snapshot migration
-- ----------------------------------------------------------------------------
-- AP profiles embed an InfraType snapshot under
-- profileConfiguration.apProfile.InfraModels[<infraTypeId>] with key `lanPort`
-- (and uplinkPort, usbPort, Ports, etc.). Rename `lanPort` -> `downlinkPort`
-- in every embedded snapshot.
--
-- Switch profiles store snapshots under
-- profileConfiguration.switchProfile.switchModels[<infraTypeId>], and those
-- already key by Ethernet name so no port-shape change is required there.
-- Only the AP-side `lanPort` rename needs to propagate.
UPDATE "Profile" p
SET "profile_configuration" = jsonb_set(
    p."profile_configuration"::jsonb,
    '{apProfile,InfraModels}',
    (
        SELECT jsonb_object_agg(
            key,
            CASE
                WHEN value ? 'lanPort'
                    THEN (value - 'lanPort') || jsonb_build_object('downlinkPort', value -> 'lanPort')
                ELSE value
            END
        )
        FROM jsonb_each(p."profile_configuration"::jsonb #> '{apProfile,InfraModels}')
    ),
    false
)::json
WHERE p."profile_configuration" IS NOT NULL
  AND p.is_active=true
  AND (p."profile_configuration"::jsonb #> '{apProfile,InfraModels}') IS NOT NULL
  AND jsonb_typeof(p."profile_configuration"::jsonb #> '{apProfile,InfraModels}') = 'object';

--rollback ALTER TABLE "InfraType" DROP COLUMN IF EXISTS "ap_capabilities";
--rollback ALTER TABLE "InfraType" DROP COLUMN IF EXISTS "common_capabilities";
--rollback ALTER TABLE "InfraType" DROP COLUMN IF EXISTS "switch_capabilities";
--rollback ALTER TABLE "InfraType" RENAME COLUMN "downlink" TO "LAN";

-- ----------------------------------------------------------------------------
-- 5. Convert switch_capabilities -> 'groupOf' from integer to array
-- ----------------------------------------------------------------------------
-- groupOf is now an array of integers instead of a single integer. Wrap any
-- existing scalar values into a single-element array so consumers see a
-- consistent shape.
--changeset parth-truminds:003-groupof-int-to-array
UPDATE "InfraType"
SET "switch_capabilities" = jsonb_set(
        "switch_capabilities"::jsonb,
        '{groupOf}',
        jsonb_build_array(("switch_capabilities"::jsonb -> 'groupOf')::int),
        false
    )::json
WHERE "switch_capabilities" IS NOT NULL
  AND jsonb_typeof("switch_capabilities"::jsonb) = 'object'
  AND ("switch_capabilities"::jsonb ? 'groupOf')
  AND jsonb_typeof("switch_capabilities"::jsonb -> 'groupOf') = 'number';

--rollback UPDATE "InfraType"
--rollback SET "switch_capabilities" = jsonb_set(
--rollback         "switch_capabilities"::jsonb,
--rollback         '{groupOf}',
--rollback         to_jsonb(COALESCE(("switch_capabilities"::jsonb #> '{groupOf,0}')::int, 4)),
--rollback         false
--rollback     )::json
--rollback WHERE "switch_capabilities" IS NOT NULL
--rollback   AND jsonb_typeof("switch_capabilities"::jsonb) = 'object'
--rollback   AND ("switch_capabilities"::jsonb ? 'groupOf')
--rollback   AND jsonb_typeof("switch_capabilities"::jsonb -> 'groupOf') = 'array';
