package shasta.telemetry.datapipeline
package core.udf

import org.slf4j.Logger

import di.Container
import utils.logging.Slf4jLogger._
import utils.logging.PipelineLoggerExtensions.RichLogger
import infrastructure.repositories.database.DriverJdbcPool

final class WebhooksImpl(container: Container) {
  val log: Logger = container.log.forName("[UdfWebhooks]")
  
  // Force PostgreSQL driver to load before lazy initialization
  try {
    Class.forName("org.postgresql.Driver")
  } catch {
    case e: ClassNotFoundException =>
      log.logError("PostgreSQL driver not found on classpath: {}", e.getMessage, e)
  }
  
  // Lazy initialization - only create pool when first used
  lazy val dbPoolObject = new DriverJdbcPool(container.config)

  def updateWebhooks(org_ids: String, column: String, flag: Boolean): String = {
    try {
      log.logDebug(
        "updateWebhooks function called: column={}, flag={}",
        column,
        flag.asInstanceOf[AnyRef]
      )
      val before = System.currentTimeMillis
      var updateWebhooksQuery: String = null
      if (flag) {
        updateWebhooksQuery = s"""
            |update webhooks
            |set $column = case when webhook_id in ($org_ids) then true
            |						            when webhook_id not in ($org_ids) then false end
            |""".stripMargin
      } else {
        updateWebhooksQuery = s"""
            |update webhooks
            |set $column = false
            |""".stripMargin
      }

      log.logDebug("Executing webhooks update query: {}", updateWebhooksQuery)
      val updateWebhooksQueryResult =
        dbPoolObject.storeDataToDatabasePool(updateWebhooksQuery)
      log.logDebug("Webhooks update result: {}", updateWebhooksQueryResult)
      val totalTime = System.currentTimeMillis - before
      log.logDebug(
        "updateWebhooks UDF time: {}ms",
        totalTime.asInstanceOf[AnyRef]
      )
      ""
    } catch {
      case e: Exception =>
        log.logError("updateWebhooks failed: error={}", e.getMessage, e)
        ""
    }
  }
}

object Webhooks {
  def apply(container: Container): WebhooksImpl = new WebhooksImpl(container)
}