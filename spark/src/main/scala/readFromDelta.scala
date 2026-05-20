package shasta.telemetry.datapipeline

import utilsManager.SparkManager

import org.apache.spark.sql.SparkSession
import shasta.telemetry.datapipeline.configManager.AppConfig

object readFromDelta {
  def main(args: Array[String]): Unit = {

    val appConfigObject = new AppConfig()

    val sparkManagerObject = new SparkManager(appConfigObject)
    val sparkClient: SparkSession = sparkManagerObject.getOrCreateSparkSession()


    val dataFromDL = sparkClient.read.format("delta").load("s3a://dev-aps1-bronze-delta-shasta/change_2j/5m/dev_aps1_red_infra_link_state_stats")
      .where(s"""device_serial = '04b6be139e48' and ts >= '2024-03-22 08:00:00' and ts < '2024-03-22 09:30:00'""")
    dataFromDL.select("ts","device_serial", "org_id", "venue_id", "num_tx_bytes", "num_rx_bytes").orderBy("ts").show(10000)
println("==============================================")
    val dataFromDL2 = sparkClient.read.format("delta").load("s3a://dev-aps1-silver-delta-shasta/change_2j/15m/dev_aps1_red_infra_link_state_stats")
      .where(s"""device_serial = '04b6be139e48' and ts >= '2024-03-22 08:00:00' and ts < '2024-03-22 09:30:00'""")
    dataFromDL2.select("ts","device_serial", "org_id", "venue_id", "num_tx_bytes", "num_rx_bytes").orderBy("ts").show(10000)

//    used for rogue alarm debug
//    val df = sparkClient.read.format("delta").load("s3a://shasta-prod-emr-jobs-bronze/aggregation/5m/dev_aps1_red_infra_neighbour_stats/")
//      .where(s"""dt='2025-08-05' and hr=14 and ts >= '2025-08-05 14:00:00' and ts < '2025-08-05 14:30:00' and bssid = 'd6:ba:ba:a1:99:3b'""")
//    df.show(10000)
//
//    val df1 = sparkClient.read.format("delta").load("s3a://shasta-prod-emr-jobs-bronze/aggregation/5m/dev_aps1_red_infra_ssids_stats/")
//      .where(s"""dt='2025-08-03' and hr=4 and ts >= '2025-08-03 04:00:00' and ts < '2025-08-03 04:30:00' and bssid = 'd6:ba:ba:a1:99:3b'""")
//    df1.orderBy("ts").show(10000)


  }
}
