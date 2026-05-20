# Delta Lake 3.3.2 - Complete Features and Configuration Guide

**Version**: Delta Lake 3.3.2  
**Date**: December 18, 2025  
**Compatibility**: Spark 3.5.x

---

## Table of Contents

1. [Core Features](#core-features)
2. [Table Properties & Options](#table-properties--options)
3. [Write Options](#write-options)
4. [Read Options](#read-options)
5. [Table Operations](#table-operations)
6. [Performance Features](#performance-features)
7. [Data Management Features](#data-management-features)
8. [Advanced Features](#advanced-features)

---

## Core Features

### 1. ACID Transactions
- **Atomicity**: All-or-nothing writes
- **Consistency**: Schema enforcement and validation
- **Isolation**: Snapshot isolation for concurrent reads/writes
- **Durability**: Transaction log for recovery

### 2. Time Travel
- Query historical versions of data
- Access data as of specific timestamp or version
- Rollback to previous versions

### 3. Schema Evolution
- Add new columns
- Change column types (with safe casting)
- Rename columns
- Drop columns (with feature flag)

### 4. Unified Batch and Streaming
- Same Delta table for batch and streaming workloads
- Exactly-once semantics for streaming
- Low-latency streaming reads

---

## Table Properties & Options

### Table Creation Properties

```sql
CREATE TABLE table_name (...)
USING delta
TBLPROPERTIES (
  -- Data retention
  'delta.logRetentionDuration' = '30 days',           -- Transaction log retention
  'delta.deletedFileRetentionDuration' = '7 days',   -- Data file retention
  
  -- Performance
  'delta.autoOptimize.optimizeWrite' = 'true',       -- Auto-optimize writes
  'delta.autoOptimize.autoCompact' = 'true',         -- Auto-compact small files
  'delta.targetFileSize' = '134217728',              -- Target file size (128MB)
  'delta.tuneFileSizesForRewrites' = 'true',         -- Optimize for rewrites
  
  -- Checkpointing
  'delta.checkpoint.writeStatsAsJson' = 'true',      -- Write stats in checkpoint
  'delta.checkpoint.writeStatsAsStruct' = 'true',    -- Stats as struct (3.0+)
  'delta.checkpointInterval' = '10',                 -- Checkpoint every N commits
  
  -- Schema
  'delta.columnMapping.mode' = 'name',               -- Column mapping: none/id/name
  'delta.enableChangeDataFeed' = 'true',             -- Enable CDC
  'delta.minReaderVersion' = '1',                    -- Min reader version
  'delta.minWriterVersion' = '2',                    -- Min writer version
  
  -- Constraints
  'delta.constraints.name' = 'expression',           -- CHECK constraints
  
  -- Other
  'delta.appendOnly' = 'false',                      -- Append-only mode
  'delta.dataSkippingNumIndexedCols' = '32',         -- Columns for data skipping
  'delta.randomizeFilePrefixes' = 'false',           -- Randomize file prefixes
  'delta.randomPrefixLength' = '2'                   -- Random prefix length
)
PARTITIONED BY (dt, hr)
LOCATION 's3a://bucket/path'
```

---

## Write Options

### DataFrame Write Options

```scala
df.write
  .format("delta")
  .mode("append")  // append, overwrite, ignore, errorIfExists
  
  // Schema options
  .option("mergeSchema", "true")                    // Merge schema on write
  .option("overwriteSchema", "true")                // Replace schema completely
  
  // Performance options
  .option("optimizeWrite", "true")                  // Enable optimized writes (3.0+)
  .option("dataChange", "true")                     // Mark as data change for CDC
  .option("replaceWhere", "dt = '2025-12-18'")     // Conditional overwrite
  
  // Partitioning
  .partitionBy("dt", "hr")                          // Partition columns
  
  // User metadata
  .option("userMetadata", "pipeline_run_123")       // Custom metadata
  
  // Transaction options
  .option("txnVersion", batchId)                    // Transaction version
  .option("txnAppId", "app-123")                    // Transaction app ID
  
  // File options
  .option("maxRecordsPerFile", "1000000")           // Max records per file
  .option("compression", "snappy")                  // snappy, gzip, zstd, lz4
  
  .save("s3a://bucket/path")
```

### Streaming Write Options

```scala
df.writeStream
  .format("delta")
  .outputMode("append")  // append, complete, update
  
  // Checkpointing
  .option("checkpointLocation", "s3a://bucket/checkpoint")
  
  // Idempotency
  .option("txnVersion", batchId)
  .option("txnAppId", "stream-app")
  
  // Schema
  .option("mergeSchema", "true")
  
  // Performance
  .option("optimizeWrite", "true")
  
  // Processing
  .trigger(Trigger.ProcessingTime("5 minutes"))
  .trigger(Trigger.AvailableNow())                  // Batch-like streaming
  .trigger(Trigger.Once())                          // Process once
  .trigger(Trigger.Continuous("1 second"))          // Experimental
  
  .start("s3a://bucket/path")
```

---

## Read Options

### DataFrame Read Options

```scala
spark.read
  .format("delta")
  
  // Time travel
  .option("versionAsOf", "5")                       // Read specific version
  .option("timestampAsOf", "2025-12-18 10:00:00")  // Read as of timestamp
  
  // Performance
  .option("ignoreDeletes", "true")                  // Ignore deleted files (streaming)
  .option("ignoreChanges", "true")                  // Ignore all changes (streaming)
  .option("skipChangeCommits", "true")              // Skip change commits
  
  // File pruning
  .option("dataFilters", "dt = '2025-12-18'")      // Push down filters
  
  .load("s3a://bucket/path")
```

### Streaming Read Options

```scala
spark.readStream
  .format("delta")
  
  // Starting point
  .option("startingVersion", "0")                   // Start from version
  .option("startingTimestamp", "2025-12-18")       // Start from timestamp
  .option("startingVersion", "latest")              // Start from latest
  
  // Failure handling
  .option("ignoreDeletes", "true")
  .option("ignoreChanges", "true")
  .option("failOnDataLoss", "false")
  
  // Rate limiting
  .option("maxFilesPerTrigger", "1000")            // Max files per batch
  .option("maxBytesPerTrigger", "1g")              // Max bytes per batch
  
  // CDC
  .option("readChangeFeed", "true")                 // Read change feed
  .option("startingVersion", "5")                   // CDC start version
  
  .load("s3a://bucket/path")
```

---

## Table Operations

### OPTIMIZE Command

```sql
-- Compact small files
OPTIMIZE table_name
WHERE dt = '2025-12-18';

-- With Z-ordering (multi-dimensional clustering)
OPTIMIZE table_name
ZORDER BY (org_id, venue_id, device_serial);
```

**Scala API:**
```scala
import io.delta.tables._

val deltaTable = DeltaTable.forPath(spark, "s3a://bucket/path")

// Basic optimize
deltaTable.optimize().executeCompaction()

// With Z-order
deltaTable.optimize()
  .where("dt = '2025-12-18'")
  .executeZOrderBy("org_id", "venue_id")
```

### VACUUM Command

```sql
-- Remove old files (respects retention period)
VACUUM table_name;

-- Dry run
VACUUM table_name DRY RUN;

-- Custom retention (dangerous!)
SET spark.databricks.delta.retentionDurationCheck.enabled = false;
VACUUM table_name RETAIN 0 HOURS;
```

**Scala API:**
```scala
deltaTable.vacuum()              // Use default retention
deltaTable.vacuum(168)           // 7 days in hours
```

### MERGE (UPSERT) Operation

```sql
MERGE INTO target_table t
USING source_table s
ON t.id = s.id
WHEN MATCHED AND s.deleted = true THEN DELETE
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
```

**Scala API:**
```scala
deltaTable.as("t")
  .merge(
    sourceDF.as("s"),
    "t.id = s.id"
  )
  .whenMatched("s.deleted = true")
    .delete()
  .whenMatched()
    .updateAll()
  .whenNotMatched()
    .insertAll()
  .execute()
```

### DELETE Operation

```sql
DELETE FROM table_name
WHERE dt < '2025-12-01';
```

**Scala API:**
```scala
deltaTable.delete("dt < '2025-12-01'")
```

### UPDATE Operation

```sql
UPDATE table_name
SET status = 'inactive'
WHERE last_seen < '2025-12-01';
```

**Scala API:**
```scala
deltaTable.update(
  condition = col("last_seen") < "2025-12-01",
  set = Map("status" -> lit("inactive"))
)
```

### RESTORE Command (3.2+)

```sql
-- Restore to version
RESTORE TABLE table_name TO VERSION AS OF 5;

-- Restore to timestamp
RESTORE TABLE table_name TO TIMESTAMP AS OF '2025-12-18 10:00:00';
```

### CLONE Command (3.2+)

```sql
-- Deep clone (copies data)
CREATE TABLE target AS CLONE source_table;

-- Shallow clone (references data, zero-copy)
CREATE TABLE target SHALLOW CLONE source_table;

-- Clone specific version
CREATE TABLE target AS CLONE source_table VERSION AS OF 5;
```

---

## Performance Features

### 1. Optimized Writes (3.0+)

**Automatic file sizing and bin-packing:**

```scala
// Enable globally
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")

// Or per write
df.write
  .format("delta")
  .option("optimizeWrite", "true")
  .save(path)
```

**Benefits:**
- Reduces small file problem
- Better read performance
- Automatic bin-packing of small files

### 2. Auto Compaction (3.0+)

```scala
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
```

**Automatic post-write compaction of small files.**

### 3. Data Skipping

**Automatic collection of min/max statistics for efficient file pruning.**

```sql
-- Configure indexed columns
ALTER TABLE table_name 
SET TBLPROPERTIES ('delta.dataSkippingNumIndexedCols' = '32');
```

### 4. Z-Ordering (Multi-dimensional Clustering)

**Co-locate related data for better data skipping:**

```scala
deltaTable.optimize()
  .executeZOrderBy("org_id", "venue_id", "device_serial")
```

### 5. Dynamic Partition Overwrite

```scala
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

df.write
  .format("delta")
  .mode("overwrite")
  .option("replaceWhere", "dt = '2025-12-18'")
  .save(path)
```

### 6. Bloom Filter Indexes (3.1+)

```sql
-- Create bloom filter
CREATE BLOOMFILTER INDEX
ON TABLE table_name
FOR COLUMNS (device_serial, client_mac)
OPTIONS (fpp = 0.01, numItems = 1000000);
```

### 7. Liquid Clustering (3.2+ Preview)

**Next-gen clustering replacing Z-order:**

```sql
CREATE TABLE table_name (...)
USING delta
CLUSTER BY (org_id, venue_id);

-- Or alter existing table
ALTER TABLE table_name CLUSTER BY (org_id, venue_id);
```

---

## Data Management Features

### 1. Change Data Feed (CDC)

**Track row-level changes:**

```sql
ALTER TABLE table_name 
SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
```

**Read changes:**
```scala
spark.read
  .format("delta")
  .option("readChangeFeed", "true")
  .option("startingVersion", "5")
  .option("endingVersion", "10")
  .load(path)
```

**Output columns:**
- All table columns
- `_change_type`: insert, update_preimage, update_postimage, delete
- `_commit_version`: Version number
- `_commit_timestamp`: Commit timestamp

### 2. Time Travel

```sql
-- Query specific version
SELECT * FROM table_name VERSION AS OF 5;

-- Query specific timestamp
SELECT * FROM table_name TIMESTAMP AS OF '2025-12-18 10:00:00';

-- View history
DESCRIBE HISTORY table_name;
```

**Scala API:**
```scala
// By version
spark.read.format("delta").option("versionAsOf", 5).load(path)

// By timestamp
spark.read.format("delta").option("timestampAsOf", "2025-12-18").load(path)

// Get history
val history = deltaTable.history()
```

### 3. Table Statistics

```sql
-- Analyze table
ANALYZE TABLE table_name COMPUTE STATISTICS;

-- Analyze columns
ANALYZE TABLE table_name COMPUTE STATISTICS FOR COLUMNS (col1, col2);

-- View statistics
DESCRIBE EXTENDED table_name;
DESCRIBE DETAIL table_name;
```

### 4. Constraints

**CHECK Constraints:**
```sql
ALTER TABLE table_name 
ADD CONSTRAINT valid_status CHECK (status IN ('active', 'inactive'));

ALTER TABLE table_name 
DROP CONSTRAINT valid_status;
```

**NOT NULL:**
```sql
ALTER TABLE table_name 
CHANGE COLUMN status status STRING NOT NULL;
```

### 5. Column Mapping (3.0+)

**Enables column renames and drops:**

```sql
ALTER TABLE table_name 
SET TBLPROPERTIES ('delta.columnMapping.mode' = 'name');

-- Now you can rename columns
ALTER TABLE table_name RENAME COLUMN old_name TO new_name;

-- Drop columns (with feature flag)
ALTER TABLE table_name DROP COLUMN column_name;
```

---

## Advanced Features

### 1. Deletion Vectors (3.0+)

**Soft deletes for better delete performance:**

```sql
ALTER TABLE table_name 
SET TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.deletionVectors.checkpointInterval' = '10'
);
```

**Benefits:**
- Faster deletes (no rewrite)
- Faster updates (less rewrite)
- Trade-off: slower reads if many deletes

### 2. Row Tracking (3.3+)

**Track unique row IDs:**

```sql
ALTER TABLE table_name 
SET TBLPROPERTIES ('delta.enableRowTracking' = 'true');
```

### 3. Identity Columns (3.0+)

**Auto-incrementing columns:**

```sql
CREATE TABLE table_name (
  id BIGINT GENERATED ALWAYS AS IDENTITY,
  name STRING
) USING delta;
```

### 4. Generated Columns

**Computed columns stored in table:**

```sql
CREATE TABLE table_name (
  date_str STRING,
  year INT GENERATED ALWAYS AS (YEAR(date_str))
) USING delta;
```

### 5. Type Widening (3.2+)

**Automatic type evolution:**

```sql
ALTER TABLE table_name 
SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true');

-- Now INT can evolve to BIGINT, etc.
```

### 6. Coordinated Commits (3.3+)

**Alternative to file-system based commits:**

```sql
ALTER TABLE table_name 
SET TBLPROPERTIES (
  'delta.coordinatedCommits.commitCoordinator-preview' = 'true',
  'delta.coordinatedCommits.tablePath' = 's3a://bucket/path'
);
```

### 7. Managed Commits (3.2+)

**Conflict resolution for concurrent writes:**

```scala
spark.conf.set("spark.databricks.delta.managedCommit.enabled", "true")
```

---

## Spark Configuration Options

### Core Delta Lake Configs

```scala
// Enable Delta Lake
spark.conf.set("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
spark.conf.set("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")

// Performance
spark.conf.set("spark.databricks.delta.optimizeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
spark.conf.set("spark.databricks.delta.properties.defaults.autoOptimize.optimizeWrite", "true")
spark.conf.set("spark.databricks.delta.properties.defaults.autoOptimize.autoCompact", "true")

// Retention checks
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")
spark.conf.set("spark.databricks.delta.vacuum.parallelDelete.enabled", "true")

// Schema
spark.conf.set("spark.databricks.delta.schema.autoMerge.enabled", "true")
spark.conf.set("spark.databricks.delta.schema.typeCheck.enabled", "true")

// Checkpointing
spark.conf.set("spark.databricks.delta.checkpoint.writeStatsAsJson", "true")
spark.conf.set("spark.databricks.delta.checkpoint.writeStatsAsStruct", "true")

// Deletion vectors
spark.conf.set("spark.databricks.delta.deletionVectors.enabled", "true")

// Statistics
spark.conf.set("spark.databricks.delta.stats.skipping", "true")
spark.conf.set("spark.databricks.delta.stats.collect", "true")
spark.conf.set("spark.databricks.delta.stats.localCache.maxNumFiles", "1000")

// Merge
spark.conf.set("spark.databricks.delta.merge.repartitionBeforeWrite.enabled", "true")
spark.conf.set("spark.databricks.delta.merge.optimizeInsertOnlyMerge.enabled", "true")

// Streaming
spark.conf.set("spark.databricks.delta.streaming.ignoreDeletes.enabled", "false")
spark.conf.set("spark.databricks.delta.streaming.ignoreChanges.enabled", "false")

// Compatibility
spark.conf.set("spark.databricks.delta.formatCheck.enabled", "true")
spark.conf.set("spark.databricks.delta.commitValidation.enabled", "true")

// File management
spark.conf.set("spark.databricks.delta.targetFileSize", "134217728")  // 128MB
spark.conf.set("spark.databricks.delta.maxFilesPerCommit", "5000")
```

---

## Table Property Defaults

```scala
// Set default properties for all new Delta tables
spark.conf.set("spark.databricks.delta.properties.defaults.logRetentionDuration", "30 days")
spark.conf.set("spark.databricks.delta.properties.defaults.deletedFileRetentionDuration", "7 days")
spark.conf.set("spark.databricks.delta.properties.defaults.checkpointInterval", "10")
spark.conf.set("spark.databricks.delta.properties.defaults.enableChangeDataFeed", "true")
spark.conf.set("spark.databricks.delta.properties.defaults.columnMapping.mode", "name")
```

---

## Best Practices for Production

### 1. Table Initialization

```scala
import io.delta.tables._
import org.apache.spark.sql.types._

// Define explicit schema
val schema = StructType(Seq(
  StructField("ts", TimestampType, nullable = false),
  StructField("dt", DateType, nullable = false),
  StructField("id", IntegerType, nullable = false)
))

// Create table with properties
DeltaTable.createIfNotExists(spark)
  .tableName("my_table")
  .addColumns(schema)
  .partitionedBy("dt")
  .property("delta.logRetentionDuration", "30 days")
  .property("delta.deletedFileRetentionDuration", "7 days")
  .property("delta.autoOptimize.optimizeWrite", "true")
  .property("delta.autoOptimize.autoCompact", "true")
  .property("delta.enableChangeDataFeed", "true")
  .property("delta.columnMapping.mode", "name")
  .property("delta.checkpointInterval", "10")
  .location("s3a://bucket/path")
  .execute()
```

### 2. Write with Validation

```scala
// Validate schema before write
val expectedSchema = SchemaRegistry.getSchema("table_name")
if (df.schema != expectedSchema) {
  throw new IllegalArgumentException("Schema mismatch")
}

// Write with optimizations
df.write
  .format("delta")
  .mode("append")
  .option("optimizeWrite", "true")
  .option("dataChange", "true")
  .partitionBy("dt", "hr")
  .save(path)
```

### 3. Regular Maintenance

```scala
// Optimize weekly
deltaTable.optimize()
  .where("dt >= current_date() - INTERVAL 7 DAYS")
  .executeZOrderBy("org_id", "venue_id")

// Vacuum monthly
deltaTable.vacuum(168)  // 7 days retention
```

---

## Migration from Legacy Code

### Before (Auto-schema)
```scala
df.write
  .format("delta")
  .mode("append")
  .option("mergeSchema", "true")
  .save(path)
```

### After (Explicit schema)
```scala
val tableSchema = SchemaRegistry.getSchema("table_name")
val validatedDF = df.select(tableSchema.fields.map(f => col(f.name)): _*)

validatedDF.write
  .format("delta")
  .mode("append")
  .option("optimizeWrite", "true")
  .partitionBy(tableSchema.partitionKeys: _*)
  .save(path)
```

---

## References

- **Official Documentation**: https://docs.delta.io/3.3.2/
- **API Documentation**: https://docs.delta.io/3.3.2/api/scala/io/delta/tables/index.html
- **Release Notes**: https://github.com/delta-io/delta/releases/tag/v3.3.2

---

## Summary

Delta Lake 3.3.2 provides:
- ✅ ACID transactions with snapshot isolation
- ✅ Time travel and versioning
- ✅ Schema evolution and validation
- ✅ Optimized writes and auto-compaction
- ✅ Z-ordering and data skipping
- ✅ Change data feed (CDC)
- ✅ Deletion vectors for fast deletes
- ✅ Column mapping for schema flexibility
- ✅ Unified batch and streaming
- ✅ Enterprise-grade data management

**Key takeaway**: Disable `mergeSchema: true` and use explicit schema definitions from a centralized schema registry for production workloads.
