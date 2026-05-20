# Infrastructure Layer

External system integrations - databases, messaging, storage, Spark configuration.

## Structure

```
infrastructure/
├── repositories/      # Data access layer
│   ├── delta/        # Delta Lake operations
│   └── database/     # PostgreSQL operations
├── messaging/        # Message systems
│   ├── kafka/        # Kafka producers/consumers
│   └── mqtt/         # MQTT operations
├── config/           # Configuration management
└── spark/            # Spark session and settings
```

## Responsibilities

- Implement data persistence (Delta Lake, PostgreSQL)
- Manage external connections
- Handle serialization/deserialization
- Provide adapters for external services
- Manage infrastructure-specific error handling

## Files to Move Here

### Repositories - Delta Lake
- `utilsManager/delta/ReadUtils.scala` → `repositories/delta/DeltaReader.scala`
- `utilsManager/delta/WriteUtils.scala` → `repositories/delta/DeltaWriter.scala`
- `utilsManager/delta/OptimizeUtils.scala` → `repositories/delta/DeltaOptimizer.scala`
- `utilsManager/delta/SchemaUtils.scala` → `repositories/delta/DeltaSchemaManager.scala`

### Repositories - Database
- `utilsManager/db/DatabaseUtils.scala` → `repositories/database/PostgresRepository.scala`
- `utilsManager/db/AlertRepository.scala` → `repositories/database/AlertRepository.scala`
- `utilsManager/db/DatabaseClient.scala` → `repositories/database/DatabaseClient.scala`

### Messaging - Kafka
- `utilsManager/KafkaUtils.scala` → `messaging/kafka/KafkaProducer.scala`
- `Service/KafkaService.scala` → `messaging/kafka/KafkaService.scala`

### Messaging - MQTT
- `utilsManager/MqttUtils.scala` → `messaging/mqtt/MqttClient.scala`

### Configuration
- `configManager/AppConfig.scala` → `config/ApplicationConfig.scala`
- `configManager/DatabaseConfig.scala` → `config/DatabaseConfig.scala`

### Spark
- `configManager/SparkManager.scala` → `spark/SparkSessionManager.scala`
- `configManager/SparkSettings.scala` → `spark/SparkConfiguration.scala`

## Dependencies

Can depend on:
- `core.*` - to work with domain models
- `utils.*` - for logging and utilities

Cannot depend on:
- `jobs.*`
- `services.*`

## Key Principle

Infrastructure provides **adapters** to external systems. It translates between domain models and external formats (JSON, database rows, Kafka messages, Delta files).

## Example

```scala
// ✅ GOOD - Clean repository interface
class DeltaReader(spark: SparkSession, logger: PipelineLogger) {
  def read(path: String): DataFrame = {
    logger.info("Reading from Delta", Map("path" -> path))
    try {
      spark.read.format("delta").load(path)
    } catch {
      case e: Exception =>
        logger.error("Failed to read Delta", Map("path" -> path, "error" -> e.getMessage))
        throw e
    }
  }
  
  def readWithRepartition(path: String, partitions: Int): DataFrame = {
    read(path).repartition(partitions)
  }
}

// ✅ GOOD - Database repository
class PostgresRepository(
  jdbcUrl: String,
  properties: Properties,
  logger: PipelineLogger
) {
  def tableExists(tableName: String)(implicit spark: SparkSession): Boolean = {
    val query = s"""
      SELECT EXISTS (
        SELECT 1 FROM information_schema.tables 
        WHERE table_name = '$tableName'
      )
    """
    spark.read.jdbc(jdbcUrl, s"($query) as result", properties)
      .first()
      .getBoolean(0)
  }
  
  def readTable(tableName: String)(implicit spark: SparkSession): DataFrame = {
    spark.read.jdbc(jdbcUrl, tableName, properties)
  }
}
```
