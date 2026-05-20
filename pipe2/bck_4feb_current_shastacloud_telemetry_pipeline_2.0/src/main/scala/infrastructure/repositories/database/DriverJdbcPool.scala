package shasta.telemetry.datapipeline
package infrastructure.repositories.database

import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import org.slf4j.Logger
import di.{ConfigModule, InfraModule}
import infrastructure.config.EnvConfig
import utils.logging.PipelineLoggerExtensions.{LoggerOps, RichLogger}

import java.sql.{Connection, PreparedStatement, ResultSet, SQLException}
import scala.collection.mutable
import utils.logging.Slf4jLogger._

class DriverJdbcPool(configModule: ConfigModule) {
  // Load PostgreSQL driver into classloader
  Class.forName("org.postgresql.Driver")
  
  val log: Logger = configModule.log.forName("[DbPoolClient]")
  val envConfig: EnvConfig = configModule.config

  private val hikariConfig = new HikariConfig()
  // Don't set driver class name - let HikariCP auto-detect from JDBC URL
  // hikariConfig.setDriverClassName("org.postgresql.Driver")  
  hikariConfig.setJdbcUrl(envConfig.DATABASE_URL)
  hikariConfig.setUsername(envConfig.DATABASE_USER)
  hikariConfig.setPassword(envConfig.DATABASE_PASSWORD)
  hikariConfig.setConnectionTimeout(500000)
  hikariConfig.setMaximumPoolSize(5)
  hikariConfig.setMaxLifetime(600000)
  hikariConfig.setLeakDetectionThreshold(2000)

  private val dataSource = new HikariDataSource(hikariConfig)

  def storeDataToDatabasePool(query: String): Int = {
    var connectionPool: Connection = null
    val queryTimer = log.startTimer("db-pool-write")
    try {
      Class.forName("org.postgresql.Driver")
      connectionPool = dataSource.getConnection()
      val preparedStatement: PreparedStatement =
        connectionPool.prepareStatement(query)
      val resultQuery = preparedStatement.executeUpdate()
      val duration = queryTimer.stop()

      log.logDebug(
        """Database pool write complete
          |  >> Rows affected: {}
          |  >> Duration: {} ms""".stripMargin,
        resultQuery,
        duration
      )
      1
    } catch {
      case e: SQLException =>
        queryTimer.stop()

        log.logError("Database pool write failed >> Error: {}", e.getMessage)
        1
    } finally {
      if (connectionPool != null) connectionPool.close()
    }
  }

  def getDataFromDatabasePool(query: String): ResultSet = {
    var connectionPool: Connection = null
    val queryTimer = log.startTimer("db-pool-read")
    try {
      connectionPool = dataSource.getConnection()
      val statement = connectionPool.createStatement()
      val resultSet: ResultSet = statement.executeQuery(query)
      val duration = queryTimer.stop()
      log.logDebug("Database pool read complete >> Duration: {} ms", duration)
      resultSet
    } catch {
      case e: SQLException =>
        queryTimer.stop()
        log.logError("Database pool read failed >> Error: {}", e.getMessage)
        val emptyResultSet: ResultSet = null
        emptyResultSet
    } finally {
      if (connectionPool != null) connectionPool.close()
    }
  }

  def getDataFromDatabasePoolwithPredefinedModel(
      query: String
  ): mutable.MutableList[String] = {
    var connectionPool: Connection = null
    var result = mutable.MutableList[String]()
    val queryTimer = log.startTimer("db-pool-model-read")

    try {
      connectionPool = dataSource.getConnection()
      val statement = connectionPool.createStatement()
      val resultSet: ResultSet = statement.executeQuery(query)
      if (resultSet != null && resultSet.next()) {
        val org_id = resultSet.getString("org_id")
        val values = resultSet.getString("values")
        result += s"""{"org_id":$org_id,"values":$values}"""
      }
      val duration = queryTimer.stop()
      log.logDebug(
        """Database pool model read complete
          |  >> Results: {}
          |  >> Duration: {} ms""".stripMargin,
        result.size,
        duration
      )
      result
    } catch {
      case e: SQLException =>
        queryTimer.stop()
        log.logError("Database pool model read failed >> Error: {}", e.getMessage)
        result
    } finally {
      if (connectionPool != null) connectionPool.close()
      result
    }
  }
}
