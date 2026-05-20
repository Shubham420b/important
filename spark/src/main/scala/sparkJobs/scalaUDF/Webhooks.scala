package shasta.telemetry.datapipeline
package sparkJobs.scalaUDF

import utilsManager.{DBPoolManager, DatabaseManager}

import java.time.{LocalDateTime, ZoneOffset}

object Webhooks {
  private val dbPoolObject = new DBPoolManager()

  def updateWebhooks(org_ids:String, column:String, flag:Boolean): String = {
    try {
      println(s"updateWebhooks function called, Case: $column")
      val before = System.currentTimeMillis
      var updateWebhooksQuery:String = null
      if(flag) {
        updateWebhooksQuery =
          s"""
             |update webhooks
             |set $column = case when webhook_id in ($org_ids) then true
             |						            when webhook_id not in ($org_ids) then false end
             |""".stripMargin
      }
      else {
        updateWebhooksQuery =
          s"""
             |update webhooks
             |set $column = false
             |""".stripMargin
      }

      println(updateWebhooksQuery)
      val updateWebhooksQueryResult = dbPoolObject.storeDataToDatabasePool(updateWebhooksQuery)
      println("result from db is ", updateWebhooksQueryResult)
      val totalTime=System.currentTimeMillis-before
      println("updateWebhooks UDF time:", totalTime)
      ""
    } catch {
      case e: Exception =>
        println("Function: updateWebhooks")
        e.printStackTrace()
        ""
    }
  }
}
