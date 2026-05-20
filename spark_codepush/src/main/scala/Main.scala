package shasta.telemetry.datapipeline

import shasta.telemetry.datapipeline.configManager.AppConfig
import sparkJobs.batch.{Batch15Minute, Batch30Minute, Batch5Minute, BatchDeltaWriter15Minute, BatchDeltaWriter30Minute, BatchDeltaWriter5Minute, BatchMQTT}

object Main {
  def main(args: Array[String]): Unit = {
    var isJobSuccess = false
    val jobStartedAt = System.currentTimeMillis()
    val appConfigObject = new AppConfig()
    println("Initializing spark job for 5 minute batch aggregation | batch duration -> 5 minute |  source -> kafka")
    val min5Obj = new Batch5Minute(appConfigObject)
    val timeBoundaries = min5Obj.getTimeBoundaries
    val jobExecutionCheck = min5Obj.getExecutionSequence
//    println("Job execution sequence: ", jobExecutionCheck, "\njob time boundaries: ", timeBoundaries)
    min5Obj.startJob()
//
//    if (jobExecutionCheck.is30MinuteAggRequired) {
//      println("Initializing spark job for 30 minute database writes | batch duration -> 30 minute |  source -> deltalake")
//      val min30Obj = new Batch30Minute(appConfigObject)
//      min30Obj.setJobStartTime(timeBoundaries.currentTimestamp)
//      min30Obj.startJob()
//    }
//
//    println("Initializing spark job for 5 minute batch aggregation | batch duration -> 5 minute |  source -> deltalake")
//    val deltaWriter5Minute = new BatchDeltaWriter5Minute(appConfigObject)
//    deltaWriter5Minute.setJobStartTime(timeBoundaries.currentTimestamp)
//    deltaWriter5Minute.startJob()
//
//    println("Initializing spark job for 5 minute MQTT publish | batch duration -> 5 minute |  source -> deltalake")
//    val mqttBatch = new BatchMQTT(appConfigObject)
//    mqttBatch.setJobStartTime(timeBoundaries.currentTimestamp)
//    mqttBatch.startJob()
//
//    if (jobExecutionCheck.is15MinuteAggRequired) {
//      println("Initializing spark job for 15 minute batch aggregation | batch duration -> 15 minute |  source -> deltalake")
//      val deltaWriter15Minute = new BatchDeltaWriter15Minute(appConfigObject)
//      deltaWriter15Minute.setJobStartTime(timeBoundaries.currentTimestamp)
//      deltaWriter15Minute.startJob()
//    }
//    if (jobExecutionCheck.is30MinuteAggRequired) {
//      println("Initializing spark job for 30 minute batch aggregation | batch duration -> 30 minute |  source -> deltalake")
//      val deltaWriter30Minute = new BatchDeltaWriter30Minute(appConfigObject)
//      deltaWriter30Minute.setJobStartTime(timeBoundaries.currentTimestamp)
//      deltaWriter30Minute.startJob()
//    }
//    val jobCompletedAt = System.currentTimeMillis()
//    isJobSuccess = true
//    val jobDuration = jobCompletedAt - jobStartedAt
//    println("Total time taken in job completion ", jobDuration)
//    val totalConnectionPayloadProcessed = min5Obj.totalConnectionPayloadProcessed
//    val totalStatePayloadProcessed = min5Obj.totalStatePayloadProcessed
//    println("Total connection payload ", totalConnectionPayloadProcessed)
//    println("total state payload ", totalStatePayloadProcessed)
//    val totalPayloadConsumed = totalConnectionPayloadProcessed + totalStatePayloadProcessed
//    val kafkaConsumerThroughput: Float = totalPayloadConsumed.toFloat / 300.0f
//    println("Total payload processed ", totalPayloadConsumed)
//    println("Kafka consumer throughput per second ", kafkaConsumerThroughput)
//    println("Is job success ", isJobSuccess)
  }
}
