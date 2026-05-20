# infra 4.1 — Baseline Comparison

## Table Presence Matrix

| Table | prod | test01 | qa01 | dog01 | stg |
|---|:---:|:---:|:---:|:---:|:---:|
| APError | ✓ | ✓ | ✓ | ✓ | ✓ |
| AttachedNetwork | ✓ | ✓ | ✓ | ✓ | ✓ |
| BlockClient | ✓ | ✓ | ✓ | ✓ | ✓ |
| BlockNetwork | ✓ | ✓ | ✓ | ✓ | ✓ |
| CommandHistory | ✓ | ✓ | ✓ | ✓ | ✓ |
| Failed Operation | ✓ | ✓ | ✓ | ✓ | ✓ |
| Inherit | ✓ | ✓ | ✓ | ✓ | ✓ |
| InfraNetwork | ✓ | ✓ | ✓ | ✓ | ✓ |
| InfraPassword | ✓ | ✓ | ✓ | ✓ | ✓ |
| InfraType | ✓ | ✓ | ✓ | ✓ | ✓ |
| Infrastructure | ✓ | ✓ | ✓ | ✓ | ✓ |
| Network | ✓ | ✓ | ✓ | ✓ | ✓ |
| NetworkType | ✓ | ✓ | ✓ | ✓ | ✓ |
| Organization | ✓ | ✓ | ✓ | ✓ | ✓ |
| PasswordType | ✓ | ✓ | ✓ | ✓ | ✓ |
| Profile | ✓ | ✓ | ✓ | ✓ | ✓ |
| ProfileType | ✓ | ✓ | ✓ | ✓ | ✓ |
| Source | ✓ | ✓ | ✓ | ✓ | ✓ |
| Venue | ✓ | ✓ | ✓ | ✓ | ✓ |
| VenueNetworkPortMapping | ✓ | ✓ | ✓ | ✓ | ✓ |
| WiredPortNetworkMapping | ✓ | ✓ | ✓ | ✓ | ✓ |
| WiredPorts | ✓ | ✓ | ✓ | ✓ | ✓ |
| audit_sdk_migration | ✓ | ✓ | ✓ | ✓ | ✓ |
| pan | ✓ | ✓ | ✓ | ✓ | ✓ |
| temp_job | ✓ | ✓ | ✓ | ✓ | ✓ |
| vstack | ✓ | ✓ | ✓ | ✓ | ✓ |
| **wiredports_backup** | **✓** | ✗ | ✗ | ✗ | ✗ |

---

## Issues

### 1. `wiredports_backup` table exists only in prod

| env | has table |
|-----|:---------:|
| prod | ✓ |
| test01 | ✗ |
| qa01 | ✗ |
| dog01 | ✗ |
| stg | ✗ |

A bare backup table with no PK, no FKs, and no indexes. It was never propagated to any other environment, which confirms it is a manual leftover. Columns (`infra_item_id`, `port_id`, `port_config`, `port_name`) are a subset of `WiredPorts`.

---

### 2. Missing FK: `InfraPassword` → `Infrastructure`

| env | FK present |
|-----|:----------:|
| prod | ✗ |
| test01 | ✓ |
| qa01 | ✓ |
| dog01 | ✓ |
| stg | ✗ |

`InfraPassword.infra_item_id` references `Infrastructure` semantically but has no constraint in prod or stg. Orphaned password rows are possible.

---

### 3. Missing FK: `Inherit` → `Infrastructure`

| env | FK present |
|-----|:----------:|
| prod | ✗ |
| test01 | ✓ |
| qa01 | ✓ |
| dog01 | ✗ |
| stg | ✗ |

`Inherit.infra_item_id` has no FK in prod, dog01, or stg. Orphaned `Inherit` rows can accumulate silently.

---

### 4. Missing FK: `Infrastructure` → `Venue`

| env | FK present |
|-----|:----------:|
| prod | ✗ |
| test01 | ✓ |
| qa01 | ✗ |
| dog01 | ✗ |
| stg | ✗ |

Only test01 enforces `Infrastructure.venue_id → Venue.venue_id`. This may be intentional (infrastructure can exist before a venue is assigned, `venue_id DEFAULT 0` hints at this), but the absence across most envs is worth a deliberate decision.

---

### 5. `TIMESTAMP WITHOUT TIME ZONE` used inconsistently

Affected columns: `temp_job.created_at`, `audit_sdk_migration.created_at/updated_at/completed_at`, `vstack.created_at/updated_at`. All other timestamp columns in the schema use `WITH TIME ZONE`.

| env | affected |
|-----|:--------:|
| prod | ✓ |
| test01 | ✓ |
| qa01 | ✓ |
| dog01 | ✓ |
| stg | ✓ |

These tables will store timestamps in the database server's local timezone rather than UTC. Any multi-timezone deployment will produce incorrect results when comparing these timestamps with `WITH TIME ZONE` values.

---

### 6. `"Failed Operation"` — duplicate unique enforcement on `mac_address`

| env | has both constraints |
|-----|:-------------------:|
| prod | ✓ |
| test01 | ✓ |
| qa01 | ✗ (different index name, no duplicate) |
| dog01 | ✓ |
| stg | ✓ |

Two changesets independently enforce uniqueness on `"Failed Operation".mac_address`:
- A `CREATE UNIQUE INDEX` named `"Failed Operation_serial_number_idx"` (the name is wrong — it indexes `mac_address`, not `serial_number`)
- An `ALTER TABLE ... ADD CONSTRAINT "unique_macc_address" UNIQUE`

This creates two backing indexes on the same column, wasting space and write overhead. The misnamed index should be dropped; the constraint is sufficient.

In qa01, the unique index is correctly named `"Failed Operation_mac_address_idx"` and there is no duplicate.

---

### 7. `InfraType` — prod has weaker NOT NULL constraints than lower envs

| column | prod | test01 | qa01 | dog01 | stg |
|--------|------|--------|------|-------|-----|
| `tip_device_type` | nullable | NOT NULL | NOT NULL | nullable | NOT NULL |
| `LAN` | nullable | NOT NULL | nullable | nullable | nullable |
| `ports` | nullable | NOT NULL | nullable | nullable | nullable |
| `uplink` | nullable | NOT NULL | nullable | nullable | nullable |
| `USB` | nullable | NOT NULL | nullable | nullable | nullable |
| `type` | nullable | NOT NULL | nullable | nullable | nullable |
| `infra_category` | nullable | NOT NULL | NOT NULL | NOT NULL | NOT NULL |

Prod is the only environment where `infra_category` is nullable. test01 enforces NOT NULL on all six structural columns; prod has none. Rows inserted to prod without these values will silently succeed.

---

### 8. `status_details JSONB DEFAULT {}` — invalid SQL literal

| env | affected |
|-----|:--------:|
| prod | ✓ |
| test01 | ✓ |
| qa01 | ✓ |
| dog01 | ✓ |
| stg | ✓ |

In standard SQL and PostgreSQL, a JSONB default must be a string literal: `DEFAULT '{}'`. The bare `{}` is not valid SQL outside of Liquibase's own parsing. If this SQL is ever run directly (e.g. during a restore or schema diff), it will fail. The correct form is `DEFAULT '{}'::jsonb`.

---

### 9. `Infrastructure.installation_image DEFAULT '{}'` — prod only

| env | has suspicious default |
|-----|:----------------------:|
| prod | ✓ |
| test01 | ✗ |
| qa01 | ✗ |
| dog01 | ✗ |
| stg | ✗ |

An image column (storing file paths or URLs) defaults to the string `{}`, which looks like an accidentally serialised empty object. All other environments have no default (NULL). Any row inserted to prod without an explicit `installation_image` will receive `{}` rather than NULL.

---

### 10. Redundant explicit sequences alongside IDENTITY columns

`GENERATED BY DEFAULT AS IDENTITY` columns manage their own sequence internally. A separately created `CREATE SEQUENCE` with the same name is a dead object — it is never used by the identity column and adds confusion.

| sequence | envs affected |
|----------|--------------|
| `audit_sdk_migration_asm_id_seq` | prod, test01, qa01, dog01, stg |
| `APError_error_id_seq` | dog01 only |
| `InfraType_infra_type_id_seq` | dog01 only |
| `Infrastructure_infra_item_id_seq` | dog01 only |
| `AttachedNetwork_id_seq` | dog01 only |
| `Failed Operation_failed_operation_id_seq` | dog01 only |
| `Network_network_id_seq` | dog01 only |
| `NetworkType_network_type_id_seq` | dog01 only |
| `Firmware_firmware_id_seq` | dog01 only |

The `Firmware_firmware_id_seq` in dog01 is especially problematic — it references a `Firmware` table that **does not exist** in any environment.

---

### 11. `Venue.vstack` missing `DEFAULT FALSE NOT NULL` in stg

| env | `DEFAULT FALSE NOT NULL` |
|-----|:------------------------:|
| prod | ✓ |
| test01 | ✓ |
| qa01 | ✓ |
| dog01 | ✓ |
| stg | ✗ |

In stg, `vstack` is defined as plain `BOOLEAN` — no default, nullable. Application code that relies on this being non-null or false-by-default will behave differently on stg.

---

### 12. `Venue.default_venue` column present only in qa01

| env | has column |
|-----|:----------:|
| prod | ✗ |
| test01 | ✗ |
| qa01 | ✓ |
| dog01 | ✗ |
| stg | ✗ |

A `BOOLEAN` column `default_venue` exists in qa01's `Venue` table but nowhere else. Likely an unreleased feature or experiment that was never cleaned up.

---

### 13. `Organization.ols_enable` — missing DEFAULT in most envs

| env | `DEFAULT TRUE` |
|-----|:--------------:|
| prod | ✗ |
| test01 | ✓ |
| qa01 | ✗ |
| dog01 | ✗ |
| stg | ✗ |

Only test01 has `DEFAULT TRUE`. INSERTs that omit `ols_enable` will store NULL in all other environments.

---

### 14. `VenueNetworkPortMapping` FKs use `ON UPDATE CASCADE`, others use `ON UPDATE SET NULL`

| env | affected |
|-----|:--------:|
| prod | ✓ |
| test01 | ✓ |
| qa01 | ✓ |
| dog01 | ✓ |
| stg | ✓ |

The three FKs on `VenueNetworkPortMapping` (→ InfraType, → Network, → Venue) all use `ON UPDATE CASCADE`. Every other FK in the schema uses `ON UPDATE SET NULL`. This is inconsistent and may be intentional (mapping rows should follow PK updates) but is worth explicit confirmation.

---

### 15. Index skew across environments

| index | prod | test01 | qa01 | dog01 | stg |
|-------|:----:|:------:|:----:|:-----:|:---:|
| `Venue_ap/org/rf/switch_profile_id_idx` (×4) | ✓ | ✗ | ✓ | ✓ | ✗ |
| `Infrastructure_venue_id_idx` (simple btree) | ✓ | ✗ | ✗ | ✗ | ✓ |
| `Infrastructure_*_is_active_idx` (composite, ×3) | ✗ | ✓ | partial | ✓ | ✗ |
| `nkey` on `BlockClient.mac` (GIST) | ✗ | ✗ | ✓ | ✗ | ✗ |

Lower envs (test01/dog01) have composite `(column, is_active)` indexes on Infrastructure which prod lacks. Prod has Venue profile indexes that test01/stg lack. The environments are not converging toward a common index set.

---

## Prioritised Action List

### High

1. **Drop `wiredports_backup` from prod.** It is a backup artefact with no referential integrity and no counterpart in any other environment. Schedule a `DROP TABLE "wiredports_backup"` changeset.

2. **Add FK `InfraPassword.infra_item_id → Infrastructure`** to prod and stg. Orphaned password rows already possible. New changeset: `ALTER TABLE "InfraPassword" ADD CONSTRAINT "fk_infra_item_id" FOREIGN KEY ("infra_item_id") REFERENCES "Infrastructure" ("infra_item_id") ON UPDATE SET NULL ON DELETE CASCADE`.

3. **Add FK `Inherit.infra_item_id → Infrastructure`** to prod, dog01, and stg. Same pattern as above.

### Medium

4. **Fix `TIMESTAMP WITHOUT TIME ZONE` in `temp_job`, `audit_sdk_migration`, `vstack`** across all envs. Migrate to `WITH TIME ZONE` to match the rest of the schema; requires a data migration for existing rows.

5. **Fix `status_details JSONB DEFAULT {}`** → `DEFAULT '{}'` in `CommandHistory` across all envs. The current value is not valid SQL.

6. **Remove `Infrastructure.installation_image DEFAULT '{}'`** from prod. Change to `DEFAULT NULL` or drop the default entirely to match all other environments.

7. **Drop the duplicate unique index `"Failed Operation_serial_number_idx"`** from prod, test01, dog01, stg. The `unique_macc_address` constraint already enforces uniqueness on `mac_address`; the index is redundant, misnamed, and wastes space.

8. **Rename `"Failed Operation"` table** to remove the space (e.g. `"FailedOperation"` or `"failed_operation"`). The embedded space requires double-quoting in every query and is a persistent source of typos.

9. **Add NOT NULL to `InfraType.infra_category`** in prod to match all other environments (test01, qa01, dog01, stg all enforce it).

10. **Drop `Firmware_firmware_id_seq`** from dog01. It references a `Firmware` table that does not exist in any environment.

11. **Fix `Venue.vstack`** in stg to add `DEFAULT FALSE NOT NULL` to match all other environments.

### Low

12. **Decide on FK `Infrastructure.venue_id → Venue`** — only test01 has it; the `DEFAULT 0` on `venue_id` suggests intentional loose coupling, but it should be an explicit decision, not a gap.

13. **Drop redundant explicit sequences** (`audit_sdk_migration_asm_id_seq` in all envs; the dog01-specific ones). IDENTITY columns manage their own sequences; these objects are unreferenced.

14. **Rename `unique_mac` index** on `Infrastructure`. It is a plain (non-unique) GIST index; the name implies a uniqueness guarantee that does not exist. Consider renaming to `idx_infrastructure_mac_gist`.

15. **Align index sets** across environments — either backfill the composite `_is_active` indexes into prod/stg, or acknowledge that prod uses a different index strategy intentionally.

16. **Drop `Venue.default_venue`** from qa01, or add it to all environments if it is a planned feature.

17. **Add `Organization.ols_enable DEFAULT TRUE`** to prod, qa01, dog01, stg to match test01 and prevent NULL surprises.
