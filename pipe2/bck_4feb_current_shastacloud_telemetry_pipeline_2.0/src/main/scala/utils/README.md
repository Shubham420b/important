# Utils Layer (Cross-Cutting Concerns)

Standalone utilities used across all layers - logging, monitoring, common helpers.

## Structure

```
utils/
├── logging/          # Logging framework
│   ├── PipelineLogger.scala
│   └── LoggingUtils.scala
├── monitoring/       # Performance and health monitoring
│   ├── MetricsCollector.scala
│   └── HealthCheck.scala
└── common/          # Pure utility functions
    ├── TimeUtils.scala
    ├── DataFrameUtils.scala
    └── StringUtils.scala
```

## Responsibilities

- Structured logging
- Performance monitoring
- Health checks
- Pure utility functions (date/time, string manipulation, etc.)
- Common helpers used across all layers

## Files to Move Here

### Logging
- `utilsManager/LoggingUtils.scala` → `logging/LoggingUtils.scala`
- Create `logging/PipelineLogger.scala` (clean interface for logging)

### Monitoring
- Extract monitoring/metrics logic → `monitoring/MetricsCollector.scala`
- Create `monitoring/HealthCheck.scala` for health checks

### Common Utilities
- `utilsManager/Utils.scala` → Split into specific utilities:
  - `common/TimeUtils.scala` (timestamp, date functions)
  - `common/DataFrameUtils.scala` (generic DataFrame helpers)
  - `common/StringUtils.scala` (string operations)
  - `common/CollectionUtils.scala` (collection operations)

## Dependencies

- **NO dependencies on other layers**
- Only Scala standard library
- Minimal Spark dependencies (for Spark-specific utilities like DataFrameUtils)

## Key Principle

This layer is **completely standalone and reusable**. No business logic, no infrastructure dependencies. Could be extracted to a separate library.

## Examples

```scala
// ✅ GOOD - Pure utility function
object TimeUtils {
  def getCurrentTimestamp: Long = System.currentTimeMillis()
  
  def formatTimestamp(ts: Long, pattern: String = "yyyy-MM-dd HH:mm:ss"): String = {
    val sdf = new SimpleDateFormat(pattern)
    sdf.format(new Date(ts))
  }
  
  def getTimeBoundaries(
    interval: String,
    currentTime: Long = System.currentTimeMillis()
  ): (Long, Long) = {
    // Calculate time boundaries
    val intervalMs = interval match {
      case "5minute" => 5 * 60 * 1000
      case "15minute" => 15 * 60 * 1000
      case "30minute" => 30 * 60 * 1000
    }
    val endTime = (currentTime / intervalMs) * intervalMs
    val startTime = endTime - intervalMs
    (startTime, endTime)
  }
}

// ✅ GOOD - Generic DataFrame utility
object DataFrameUtils {
  def showSample(df: DataFrame, n: Int = 5): Unit = {
    println(s"Sample of ${df.count()} rows:")
    df.show(n, truncate = false)
  }
  
  def getSchemaSummary(df: DataFrame): String = {
    df.schema.fields
      .map(f => s"${f.name}: ${f.dataType}")
      .mkString("\n")
  }
}

// ✅ GOOD - Structured logging
class PipelineLogger(component: String) {
  private val logger = LoggingUtils
  
  def info(message: String, context: Map[String, Any] = Map.empty): Unit = {
    logger.logMessage("INFO", component, message, context)
  }
  
  def error(message: String, context: Map[String, Any] = Map.empty): Unit = {
    logger.logMessage("ERROR", component, message, context)
  }
}

// ❌ BAD - Business logic in utils
object AggregationUtils {
  def aggregateTelemetry(df: DataFrame): DataFrame = {
    // This is business logic! Belongs in core layer
    df.groupBy("device_id").agg(avg("signal_strength"))
  }
}

// ❌ BAD - Infrastructure dependency in utils
object DatabaseUtils {
  def readFromPostgres(table: String): DataFrame = {
    // This is infrastructure! Belongs in infrastructure layer
    spark.read.jdbc(jdbcUrl, table, props)
  }
}
```

Keep utilities **pure and generic**. If it's specific to your business domain or requires external systems, it doesn't belong here.
