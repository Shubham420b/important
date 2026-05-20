package shasta.telemetry.datapipeline
package core.schema

import org.apache.spark.sql.types._

object CommonSchema {
  val JOB_EXECUTION_RECORD_SCHEMA: StructType = StructType(
    Array(
      StructField("execution_started_at", StringType),
      StructField("execution_completed_at", StringType),
      StructField("job_id", StringType)
    )
  )

  val MAC_VENDOR_SCHEMA: StructType = StructType(
    Seq(
      StructField("mac_prefix", StringType, nullable = false),
      StructField("vendor", StringType, nullable = false)
    )
  )

  val KAFKA_RAW_SCHEMA: StructType = StructType(
    Array(
      StructField("payload", StringType),
      StructField("system", StringType)
    )
  )

  val CLOUD_HEADER_SCHEMA_CGW = StructType(
    Array(
      StructField("shasta-org", IntegerType),
      StructField("shasta-venue", IntegerType),
      StructField("shasta-infra", IntegerType),
      StructField("shasta-infra-category", IntegerType)
    )
  )
}
