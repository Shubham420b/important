--liquibase formatted sql

-- changeset parth.patel:001 splitStatements:false
-- SW-6518: heal corrupt WiredPorts.port_config rows where `vlan` was persisted
-- as a nested object lacking `untaggedVlan` (e.g. `{"inherit": false, "mode":
-- "Trunk", "taggedVlans": [...]}`). Affected ports fail config sync until
-- repaired. Reset the vlan to "inherit" — same fallback the application's
-- flattenVlanConfig now produces defensively for this shape.
-- jsonb_exists() is used instead of the `?` operator because Liquibase's JDBC
-- driver treats `?` as a parameter placeholder and rewrites it to $1/$2,
-- which Postgres rejects with a syntax error.
UPDATE "WiredPorts"
   SET port_config = jsonb_set(port_config, '{vlan}', '"inherit"')
 WHERE jsonb_exists(port_config -> 'vlan', 'mode')
   AND NOT jsonb_exists(port_config -> 'vlan', 'untaggedVlan');
-- rollback -- not reversible without per-row snapshots; reset rows can be re-edited via the UI to restore intended VLANs

-- changeset parth.patel:002 splitStatements:false
-- Seed the Multi Passphrase network type.
INSERT INTO "NetworkType" (network_type_id, network_type) VALUES (7, 'Multi Passphrase');
-- rollback DELETE FROM "NetworkType" WHERE network_type_id = 7;

-- changeset parth-truminds:003 splitStatements:false
-- SW-4266: AP-level client isolation is broken across multiple AP platforms
-- (EAP-105, EAP-104, SONICFI 7110C-341x, RAP 750W). Per product decision the
-- "AP" option is being removed from the UI and the API, leaving only
-- "NETWORK" and "OFF". Convert any existing rows still set to "AP" -> "OFF"
-- so they validate against the tightened enum. No CGW push is triggered;
-- running APs keep their current behaviour until the next config refresh.
-- Two paths are touched because Network.configuration carries clientIsolation
-- at the top level in legacy rows and under {wireless} in the v2 shape.
UPDATE "Network"
   SET configuration = jsonb_set(configuration::jsonb, '{clientIsolation}', '"OFF"'::jsonb)::json
 WHERE configuration->>'clientIsolation' = 'AP';
UPDATE "Network"
   SET configuration = jsonb_set(configuration::jsonb, '{wireless,clientIsolation}', '"OFF"'::jsonb)::json
 WHERE configuration #>> '{wireless,clientIsolation}' = 'AP';
-- rollback -- not reversible without per-row snapshots; affected networks can be reset via the API to restore intended client isolation
