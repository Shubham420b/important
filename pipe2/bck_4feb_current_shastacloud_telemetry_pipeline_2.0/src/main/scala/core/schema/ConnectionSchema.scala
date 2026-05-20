package shasta.telemetry.datapipeline
package core.schema

import org.apache.spark.sql.types._

object ConnectionSchema {
  val CONNECTION_DISCONNECTION_SCHEMA: StructType = StructType(
    Array(
      StructField(
        "cloud-header",
        StructType(
          Array(
            StructField("shasta-org", StringType),
            StructField("shasta-venue", StringType),
            StructField("shasta-infra", StringType),
            StructField("shasta-infra-category", StringType)
          )
        )
      ),
      StructField(
        "disconnection",
        StructType(
          Array(
            StructField("serialNumber", StringType),
            StructField("timestamp", StringType)
          )
        )
      )
    )
  )

  val CONNECTION_CLOUD_DISCONNECTION_SCHEMA: StructType = StructType(
    Array(
      StructField(
        "cloud-header",
        StructType(
          Array(
            StructField("shasta-org", StringType),
            StructField("shasta-venue", StringType),
            StructField("shasta-infra", StringType),
            StructField("shasta-infra-category", StringType)
          )
        )
      ),
      StructField(
        "cloud_disconnection",
        StructType(
          Array(
            StructField("serialNumber", StringType),
            StructField("timestamp", StringType)
          )
        )
      )
    )
  )

  val CONNECTION_PING_SCHEMA: StructType = StructType(
    Array(
      StructField(
        "cloud-header",
        StructType(
          Array(
            StructField("shasta-org", StringType),
            StructField("shasta-venue", StringType),
            StructField("shasta-infra", StringType),
            StructField("shasta-infra-category", StringType)
          )
        )
      ),
      StructField(
        "ping",
        StructType(
          Array(
            StructField("serialNumber", StringType),
            StructField("timestamp", StringType)
          )
        )
      )
    )
  )

  val CONNECTION_CAPABILITIES_SCHEMA: StructType = StructType(
    Array(
      StructField(
        "cloud-header",
        StructType(
          Array(
            StructField("shasta-org", StringType),
            StructField("shasta-venue", StringType),
            StructField("shasta-infra", StringType),
            StructField("shasta-infra-category", StringType)
          )
        )
      ),
      StructField(
        "capabilities",
        StructType(
          Array(
            StructField("compatible", StringType),
            StructField("model", StringType)
          )
        )
      ),
      StructField("serial", StringType),
      StructField("timestamp", StringType)
    )
  )
}
