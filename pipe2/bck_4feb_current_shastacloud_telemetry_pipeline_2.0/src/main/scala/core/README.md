# Core Layer (Domain/Business Logic)

Pure business logic - contains domain models, aggregations, transformations, and validation rules.

## Structure

```
core/
├── models/            # Domain entities and case classes
│   ├── Telemetry.scala
│   ├── Alert.scala
│   ├── Venue.scala
│   └── ...
├── aggregations/      # Business aggregation logic
│   ├── MetricAggregator.scala
│   ├── TimeWindowAggregator.scala
│   └── ...
├── transformations/   # Data transformation rules
│   ├── TelemetryTransformer.scala
│   └── ...
└── validation/        # Business validation rules
    ├── TelemetryValidator.scala
    └── AlertValidator.scala
```

## Responsibilities

- Define domain entities and value objects
- Implement pure business logic
- Business rule validation
- Data transformation algorithms
- Aggregation calculations (pure functions)

## Files to Move Here

### Models
- Extract case classes from various job files
- Extract schema definitions
- Example: Alert, Alarm, Venue, Organization models

### Aggregations
- Pure aggregation logic extracted from `Batch*Aggregations.scala` files
- Window functions
- Statistical calculations
- Example: 5-minute, 15-minute, 30-minute aggregation logic

### Transformations
- Data mapping logic
- Business rule transformations
- Field calculations

### Validation
- Input validation rules
- Business constraint checks
- Data quality rules

## Dependencies

Can ONLY depend on:
- `utils.common.*` - for pure utility functions (optional)
- Scala standard library
- Spark SQL types (for DataFrame schema definitions)

Cannot depend on:
- `jobs.*`
- `services.*`
- `infrastructure.*` - NO database, Kafka, or Delta Lake code here!

## Key Principle

This layer is **infrastructure-agnostic**. All code should be testable without Spark sessions, databases, or external systems. Keep it pure!

## Examples

```scala
// ✅ GOOD - Pure business logic
object MetricAggregator {
  def calculateAverage(values: Seq[Double]): Double = 
    values.sum / values.length
    
  def aggregateByTimeWindow(
    df: DataFrame, 
    windowSize: String
  ): DataFrame = {
    // Pure Spark transformations
    df.groupBy(window($"timestamp", windowSize))
      .agg(avg($"value"))
  }
}

// ❌ BAD - Infrastructure dependency
object MetricAggregator {
  def saveMetrics(df: DataFrame): Unit = {
    df.write.format("delta").save("s3://...") // NO! This belongs in infrastructure
  }
}
```
