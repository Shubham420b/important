package shasta.telemetry.datapipeline.utilsManager

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import shasta.telemetry.datapipeline.configManager.AppConfig

import java.sql.{Connection, PreparedStatement, ResultSet, SQLException}
import scala.collection.mutable


class DBPoolManager extends AppConfig {
  Class.forName("org.postgresql.Driver")

  private val config = new HikariConfig()
  config.setJdbcUrl(DATABASE_URL)
  config.setUsername(DATABASE_USER)
  config.setPassword(DATABASE_PASSWORD)
  config.setConnectionTimeout(500000)
  config.setMaximumPoolSize(5)
  config.setMaxLifetime(600000)
  config.setLeakDetectionThreshold(2000)

  private val dataSource = new HikariDataSource(config)

  def storeDataToDatabasePool(query: String): Int = {
    var connectionPool: Connection = null
    try {
      Class.forName("org.postgresql.Driver")
      connectionPool = dataSource.getConnection()
      val preparedStatement: PreparedStatement = connectionPool.prepareStatement(query)
      val resultQuery = preparedStatement.executeUpdate()
      println("====================================", resultQuery)
      1
    } catch {
      case e: SQLException => e.printStackTrace()
        1
    } finally {
      if(connectionPool != null) connectionPool.close()
    }
  }

  def getDataFromDatabasePool(query: String): ResultSet = {
    var connectionPool: Connection = null
    try {
      connectionPool = dataSource.getConnection()
      val statement = connectionPool.createStatement()
      val resultSet: ResultSet = statement.executeQuery(query)
      //      println("==================================== Got data from DB",resultSet)
      resultSet
    } catch {
      case e: SQLException => {
        println
        e.printStackTrace()
        val emptyResultSet: ResultSet = null
        //        println("In catch")
        emptyResultSet
      }
    } finally {
      //      println("In finally")
      if (connectionPool != null) connectionPool.close()
    }
  }

  def getDataFromDatabasePoolwithPredefinedModel(query: String): mutable.MutableList[String] = {
    var connectionPool: Connection = null
    var result = mutable.MutableList[String]()

    try {
      connectionPool = dataSource.getConnection()
      val statement = connectionPool.createStatement()
      val resultSet: ResultSet = statement.executeQuery(query)
      if (resultSet != null && resultSet.next()) {
        val org_id = resultSet.getString("org_id")
        val values = resultSet.getString("values")
        result += s"""{"org_id":$org_id,"values":$values}"""
      }
      result
    } catch {
      case e: SQLException => {
        println
        e.printStackTrace()
        result
      }
    } finally {
      if (connectionPool != null) connectionPool.close()
      result
    }
  }

}