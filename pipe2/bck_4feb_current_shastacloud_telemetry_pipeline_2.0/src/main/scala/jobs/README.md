# Jobs Layer (Entry Points)

Entry points for batch and streaming jobs - thin orchestrators that call services.

## Structure

```
jobs/
├── batch/            # Batch processing jobs
│   ├── Batch5MinuteJob.scala
│   ├── Batch15MinuteJob.scala
│   ├── Batch30MinuteJob.scala
│   ├── NotificationJob.scala
│   └── KafkaSource5MinJob.scala
└── streaming/        # Real-time streaming jobs
    └── UserDeviceTrackingJob.scala
```

## Responsibilities

- Job orchestration and scheduling
- Input parameter validation
- Error handling and recovery
- Job lifecycle management (start, stop, checkpointing)
- Calling services to execute business workflows

## Files to Move Here

### Main Entry Point
**Option 1 (Recommended):** Keep `Main.scala` at package root
- `Main.scala` → `src/main/scala/Main.scala` (stays at root, outside willMove)
- Acts as the application entry point that delegates to specific jobs
- Clean separation: Main is the launcher, jobs/ contains job implementations

**Option 2:** Move into jobs layer
- `Main.scala` → `jobs/MainOrchestrator.scala`
- If Main.scala only orchestrates batch jobs, it can live here

### Batch Jobs
- `sparkJobs/batch/Batch5minuteAggregations.scala` → `batch/Batch5MinuteJob.scala`
- `sparkJobs/batch/Batch15minuteAggregations.scala` → `batch/Batch15MinuteJob.scala`
- `sparkJobs/batch/Batch30minuteAggregations.scala` → `batch/Batch30MinuteJob.scala`
- `sparkJobs/batch/BatchNotification.scala` → `batch/NotificationJob.scala`
- `sparkJobs/batch/BatchKafkaSource5minute.scala` → `batch/KafkaSource5MinJob.scala`

### Streaming Jobs
- `sparkJobs/streaming/UserdeviceAP.scala` → `streaming/UserDeviceTrackingJob.scala`

## Dependencies

Can depend on:
- `services.*` - to execute business workflows
- `utils.*` - for logging, monitoring

Cannot depend on:
- `core.*` - business logic should be in services
- `infrastructure.*` - data access should be through services

## Key Principle

Jobs should be **thin orchestrators**. They handle job lifecycle and call services. No business logic or data access code in jobs!

## Example

```scala
// ✅ GOOD - Thin job that calls services
object Batch5MinuteJob {
  def main(args: Array[String]): Unit = {
    val logger = PipelineLogger("Batch5MinuteJob")
    logger.info("Starting 5-minute batch job")
    
    try {
      // Initialize dependencies (could use dependency injection)
      val sparkManager = new SparkSessionManager()
      implicit val spark = sparkManager.getOrCreateSession()
      
      val aggregationService = new AggregationService(...)
      val notificationService = new NotificationService(...)
      
      // Execute workflow (delegate to services)
      aggregationService.runAggregation(
        path = "s3://bucket/raw",
        windowSize = "5 minutes"
      )
      
      notificationService.processAlerts()
      
      logger.info("5-minute batch job completed successfully")
    } catch {
      case e: Exception =>
        logger.error("Job failed", Map("error" -> e.getMessage))
        throw e
    }
  }
}

// ❌ BAD - Job contains business logic and data access
object Batch5MinuteJob {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().getOrCreate()
    
    // Direct data access - should be in infrastructure!
    val df = spark.read.format("delta").load("s3://...")
    
    // Business logic - should be in core!
    val result = df.groupBy(window($"timestamp", "5 minutes"))
      .agg(avg($"value"))
    
    // Direct data write - should be in infrastructure!
    result.write.format("delta").save("s3://...")
  }
}
```

Jobs should only handle:
1. Initialization
2. Calling services
3. Error handling
4. Cleanup

All actual work is delegated to services layer.
