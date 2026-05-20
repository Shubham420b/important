--liquibase formatted sql

-- ============================================================================
-- SW-6526 — Persist per-Infrastructure device-model mismatch state
-- ============================================================================
-- Cloud now compares the device-reported capabilities.compatible against the
-- configured infra_type.tip_device_type and records a row here when they do
-- not match. SW-6527 (alarm) and SW-6528 (SKU change) read and clear from
-- this table.
--
-- Lifecycle: row exists IFF the AP is currently mismatched.
-- suggested_infra_type_id is NULL when the reported compatible is not in the
-- cloud's catalog (alarm-only, cannot SKU-change).
-- ============================================================================

--changeset parth-truminds:004
CREATE TABLE "ModelMismatch" (
    "infra_item_id"           INTEGER                  NOT NULL,
    "reported_model"          TEXT,
    "suggested_infra_type_id" INTEGER,
    "detected_at"             TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT NOW(),
    CONSTRAINT "ModelMismatch_pkey" PRIMARY KEY ("infra_item_id"),
    CONSTRAINT "fk_model_mismatch_infra_item_id" FOREIGN KEY ("infra_item_id")
        REFERENCES "Infrastructure" ("infra_item_id") ON DELETE CASCADE,
    CONSTRAINT "fk_model_mismatch_suggested_infra_type_id" FOREIGN KEY ("suggested_infra_type_id")
        REFERENCES "InfraType" ("infra_type_id") ON DELETE SET NULL
);

--rollback DROP TABLE IF EXISTS "ModelMismatch";
