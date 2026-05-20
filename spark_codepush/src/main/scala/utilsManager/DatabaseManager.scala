package shasta.telemetry.datapipeline
package utilsManager

import shasta.telemetry.datapipeline.configManager.AppConfig
import java.sql.{Connection, DriverManager, PreparedStatement, ResultSet}

class DatabaseManager extends AppConfig {
  Class.forName("org.postgresql.Driver")
  private val databaseConnection: Connection = DriverManager.getConnection(DATABASE_URL, DATABASE_USER, DATABASE_PASSWORD)

  private def generatePreparedStatement(query: String): PreparedStatement = {
    println("inside generate prepared statement")
    val preparedStatement: PreparedStatement = databaseConnection.prepareStatement(query)
    preparedStatement
  }
  def getDataFromDatabase(query: String): ResultSet = {
    val statement = databaseConnection.createStatement()
    val resultSet: ResultSet = statement.executeQuery(query)
    resultSet
  }

  def storeDataToDatabase(query: String): Int = {
    val preparedStatement: PreparedStatement = generatePreparedStatement(query)
    val resultQuery = preparedStatement.executeUpdate()
    1
  }
}
