package shasta.telemetry.datapipeline
package infrastructure.storage.s3

import scala.collection.mutable
import org.apache.spark.sql.{DataFrame, SparkSession}

object OuiDataReader {
  def readOuiData(
      spark: SparkSession,
      path: String
  ): mutable.Map[String, String] = {
    val mappingVendorMAC: mutable.Map[String, String] =
      mutable.Map[String, String]()
    val ouiS3 = spark.read.textFile(path)

    ouiS3
      .collect()
      .foreach(line => {
        if (line.contains("(base 16)")) {
          val splines = line.split("\\(base 16\\)")
          mappingVendorMAC += (splines(0).toLowerCase().trim() -> splines(1)
            .trim())
        }
      })
    mappingVendorMAC
  }
}
