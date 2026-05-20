package shasta.telemetry.datapipeline

import utilsManager.SparkManager
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import shasta.telemetry.datapipeline.configManager.AppConfig
import sparkJobs.batch.batchTransformations.transformationsBatch30Minute._

object readFromDelta {
  def main(args: Array[String]): Unit = {

    val appConfigObject = new AppConfig()

    val sparkManagerObject = new SparkManager(appConfigObject)
    val sparkClient: SparkSession = sparkManagerObject.getOrCreateSparkSession()

//    // Direct S3 paths for Delta Lake tables
//    val linkStateS3Path = "s3a://duploservices-qa01-emr-jobs-bronze/qa01/5m/dev_aps1_red_infra_link_state_stats"
//    val interfacesS3Path = "s3a://duploservices-qa01-emr-jobs-bronze/qa01/5m/dev_aps1_red_infra_interfaces_stats"
//
//    // Define time boundaries for data read
//    val dateToCheck = "2026-05-11"  // Adjust as needed
//    val hourToCheck = 11             // Adjust as needed
//    val lowerBoundString = "2026-05-11 11:00:00"  // Adjust as needed
//    val upperBoundString = "2026-05-11 11:30:00"  // Adjust as needed
//    val deviceMacAddress = "885a23508134"  // Specific device to filter
//
//    val sourceDeltalakeCondition =
//      s"""dt = '${dateToCheck}' and hr = '${hourToCheck}' and ts >= '${lowerBoundString}' and ts < '${upperBoundString}' and mac_address = '${deviceMacAddress}'"""
//
//    println("==============================================")
//    println("Reading Link State Data from Delta Lake...")
//    println(s"Filtering for device: ${deviceMacAddress}")
//    println("==============================================")
//
//    // Step 1: Read data from Delta Lake (infra_link_state_stats)
//    val infraLinkStateDeltaResult: DataFrame = sparkClient.read.format("delta")
//      .load(linkStateS3Path)
//      .where(sourceDeltalakeCondition)
//
//    println(s"Total records read from link state: ${infraLinkStateDeltaResult.count()}")
//    println("\nSample raw data from Delta Lake:")
//    infraLinkStateDeltaResult.select("ts", "mac_address", "org_id", "venue_id", "num_tx_bytes", "num_rx_bytes")
//      .orderBy("ts")
//      .show(20, false)
//
//    println("==============================================")
//    println("Step 2: Aggregating Traffic Data (30 minutes)...")
//    println("==============================================")
//
//    // Step 2: Aggregate the traffic data using the 30-minute aggregation function
//    val aggregatedInfraLinkStateDF: DataFrame = aggregateInfraTraffic30Minutes(
//      infraLinkStateDeltaResult,
//      appConfigObject.WINDOW_TIME_30M
//    )
//
//    println(s"Total records after 30-minute aggregation: ${aggregatedInfraLinkStateDF.count()}")
//    println("\nAggregated Link State Data:")
//    aggregatedInfraLinkStateDF.select("ts", "device_serial", "org_id", "venue_id", "num_tx_bytes", "num_rx_bytes")
//      .orderBy("ts")
//      .show(20, false)
//
//    println("==============================================")
//    println("Reading Interface Data from Delta Lake...")
//    println("==============================================")
//
//    // Read interface data for switch traffic calculation
//    val infraInterfaceDeltaResult: DataFrame = sparkClient.read.format("delta")
//      .load(interfacesS3Path)
//      .where(sourceDeltalakeCondition)
//
//    println(s"Total records read from interfaces: ${infraInterfaceDeltaResult.count()}")
//
//    // Debug: Show raw interface data
//    println("\nRaw Interface Data Schema:")
//    infraInterfaceDeltaResult.printSchema()
//
//    println("\nRaw Interface Data (showing key traffic columns):")
//    infraInterfaceDeltaResult
//      .select("ts", "mac_address", "interface_name", "infra_category", "num_tx_bytes", "num_rx_bytes",
//              "num_delta_tx_bytes", "num_delta_rx_bytes")
//      .orderBy("ts")
//      .show(50, false)
//
//    // Aggregate interface data
//    val aggregatedInfraInterfacesDF: DataFrame = aggregateInfraInterfaces30Minutes(
//      infraInterfaceDeltaResult,
//      appConfigObject.WINDOW_TIME_30M
//    )
//
//    println(s"Total records after interface aggregation: ${aggregatedInfraInterfacesDF.count()}")
//
//    // Debug: Show aggregated interface data
//    println("\nAggregated Interface Data (showing key traffic columns):")
//    aggregatedInfraInterfacesDF
//      .select("ts", "device_serial", "infra_category", "num_delta_tx_bytes", "num_delta_rx_bytes",
//              "min_delta_tx_bytes", "max_delta_tx_bytes", "min_delta_rx_bytes", "max_delta_rx_bytes")
//      .orderBy("ts")
//      .show(50, false)
//
//    println("==============================================")
//    println("Step 3: Computing Infrastructure Traffic...")
//    println("==============================================")
//
//    // Debug: Check what switch data we have (infra_category === 2)
//    val switchInterfacesDF = aggregatedInfraInterfacesDF.filter(col("infra_category") === 2)
//    println(s"\nSwitch interfaces (infra_category === 2) count: ${switchInterfacesDF.count()}")
//
//    if (switchInterfacesDF.count() > 0) {
//      println("\nSwitch Interface Data before getInfraTraffic:")
//      switchInterfacesDF
//        .select("ts", "device_serial", "infra_category", "num_delta_tx_bytes", "num_delta_rx_bytes")
//        .orderBy("ts")
//        .show(50, false)
//    } else {
//      println("\nNOTE: No switch interfaces found (infra_category === 2). Check if device is actually a switch!")
//    }
//
//    // Step 3: Calculate infrastructure traffic (combines AP and switch traffic)
//    val infraTrafficDF = getInfraTraffic(
//      aggregatedInfraLinkStateDF,
//      switchInterfacesDF
//    )
//
//    println(s"Total records in final traffic data: ${infraTrafficDF.count()}")
//    println("\nFinal Infrastructure Traffic Results (in MB):")
//    infraTrafficDF
//      .select(
//        "ts",
//        "org_id",
//        "venue_id",
//        "infra_id",
//        "device_serial",
//        "avg_tx_bytes",
//        "avg_rx_bytes",
//        "traffic_type",
//        "min_rx_bytes",
//        "max_rx_bytes",
//        "min_tx_bytes",
//        "max_tx_bytes"
//      )
//      .orderBy("ts", "device_serial")
//      .show(100, false)
//
//    println("==============================================")
//    println("Traffic Aggregation Complete!")
//    println("==============================================")
//
//    // Additional statistics
//    println("\nTraffic Statistics by Type:")
//    infraTrafficDF
//      .groupBy("traffic_type")
//      .agg(
//        count("*").alias("count"),
//        round(sum("avg_tx_bytes"), 2).alias("total_tx_MB"),
//        round(sum("avg_rx_bytes"), 2).alias("total_rx_MB")
//      )
//      .show(false)

    val dataFromDL = sparkClient.read.format("delta").load("s3a://duploservices-qa01-emr-jobs-bronze/qa01/5m/dev_aps1_red_infra_interfaces_stats")
      .where(s"""dt = '2026-05-11' and hr=11 and mac_address = '885a23508134' and (num_tx_bytes > 0 or num_rx_bytes > 0)""")
////    dataFromDL.select("ts","device_serial", "org_id", "venue_id", "num_tx_bytes", "num_rx_bytes").orderBy("ts").show(10000)
//
    dataFromDL.show(20, false)
//println("==============================================")
//    val dataFromDL2 = sparkClient.read.format("delta").load("s3a://dev-aps1-silver-delta-shasta/change_2j/15m/dev_aps1_red_infra_link_state_stats")
//      .where(s"""device_serial = '04b6be139e48' and ts >= '2024-03-22 08:00:00' and ts < '2024-03-22 09:30:00'""")
//    dataFromDL2.select("ts","device_serial", "org_id", "venue_id", "num_tx_bytes", "num_rx_bytes").orderBy("ts").show(10000)

//    used for rogue alarm debug
//    val df = sparkClient.read.format("delta").load("s3a://shasta-prod-emr-jobs-bronze/aggregation/5m/dev_aps1_red_infra_neighbour_stats/")
//      .where(s"""dt='2025-08-05' and hr=14 and ts >= '2025-08-05 14:00:00' and ts < '2025-08-05 14:30:00' and bssid = 'd6:ba:ba:a1:99:3b'""")
//    df.show(10000)
//
//    val df1 = sparkClient.read.format("delta").load("s3a://shasta-prod-emr-jobs-bronze/aggregation/5m/dev_aps1_red_infra_ssids_stats/")
//      .where(s"""dt='2025-08-03' and hr=4 and ts >= '2025-08-03 04:00:00' and ts < '2025-08-03 04:30:00' and bssid = 'd6:ba:ba:a1:99:3b'""")
//    df1.orderBy("ts").show(10000)
//    and ts >= '2024-03-22 08:00:00' and ts < '2024-03-22 09:30:00'


  }
}
