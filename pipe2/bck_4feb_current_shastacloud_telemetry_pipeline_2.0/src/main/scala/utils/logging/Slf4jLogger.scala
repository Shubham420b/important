package shasta.telemetry.datapipeline
package utils.logging

import org.slf4j.Logger

object Slf4jLogger {
  implicit class LoggerHelper(val log: Logger) extends AnyVal {
    def logInfo(msg: String, args: Any*): Unit =
      log.info(msg, args.map(_.asInstanceOf[AnyRef]).toArray: _*)

    def logDebug(msg: String, args: Any*): Unit =
      log.debug(msg, args.map(_.asInstanceOf[AnyRef]).toArray: _*)

    def logWarn(msg: String, args: Any*): Unit =
      log.warn(msg, args.map(_.asInstanceOf[AnyRef]).toArray: _*)

    def logError(msg: String, args: Any*): Unit =
      log.error(msg, args.map(_.asInstanceOf[AnyRef]).toArray: _*)
  }
}
