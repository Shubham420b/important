"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    KibanaEvents AWS Lambda Codebase
- @language:    Python
"""

from psycopg2 import OperationalError, errorcodes, errors, InterfaceError
from utils.logger_manager import LoggerClass
from functools import wraps
import psycopg2.extensions
import time

logger = LoggerClass().get_logger(__name__, '/main/mainModule')

def retry(function):
   """
      Objective: Wrapper function to retry for database connection if the connection lost.
   """ 
   @wraps(function)
   def wrapper(self, query):
      for x in range(self.reconnectTries):
         # print(x, self.reconnectTries)
         try:
               return function(self, query)
         except (InterfaceError, OperationalError) as e:
            logger.error ("Database Connection Is Down. Retrying To Connect")
            time.sleep(self.reconnectIdle)
            self.createDatabaseConnection()

   return wrapper


class DBConnect:

   def __init__(self, connection_string):
      """
         Objective: Object Constructor
         Parameters: 
               # connection_string:  This is the string for database connection (postgres://username:dassword@host:port/db_name)
         Return value: 
               # database client , if successfully connected with database
               # None,             else
      """  
      self.reconnectTries = 3
      self.reconnectIdle = 1  # wait seconds before retying
      self.connection_string = connection_string
      self.connection = None
      self.cursor = None
      self.createDatabaseConnection()
      

   def createDatabaseConnection(self):
      """
         Objective: To create a database client.
         Parameters: 
               # connection_string:  None
         Return value: 
               # database client , if successfully connected with database
               # None,             else
      """   

      try:
         logger.debug("Attempting To Connect With Database Cluster ")
         self.connection = psycopg2.connect(self.connection_string)
         self.cursor = self.connection.cursor()
         logger.debug("Successfully Connected With Database Cluster")
      except OperationalError as opr_Error:
         logger.error(f"Database Operational Error While Creating Connection: {opr_Error} ")
         return None
      except InterfaceError as inf_Error:
         logger.error(f"Database Interface Error While Creating Connection: {inf_Error} ")
      except Exception as db_Error:
         logger.error(f"Database Connect Error While Creating Connection: {db_Error} ")
         return None
   
   @retry      
   def insert_query(self, query):
      """
         Objective: To Insert Data Into Database
         Parameters: 
               # query:  Query to be executed on database
         Return value: None
      """   
      try:
         self.cursor.execute(query)
         return 1
      except Exception as db_Error:
            logger.error(f"Database Error While Executing Insert Query: {db_Error}")
            self.connection.rollback()


   @retry
   def select_query(self, query):
      """
         Objective: To fetch data from database
         Parameters: 
               # query:  Query to be executed on database
         Return value: 
               # None: If query is unable to execute 
      """ 
      try:
         self.cursor.execute(query)
         data = self.cursor.fetchall()
         return data
      except Exception as db_Error:
            logger.error(f"Database Error While Executing Select Query: {db_Error}")
            return None

   def delete_query(self, query):
      """
         Objective: To Delete Data From Database
         Parameters: 
               # query:  Query to be executed on database
         Return value: None
      """   
      try:
         self.cursor.execute(query)
         return 1
      except Exception as db_Error:
            logger.error(f"Database Error While Executing Query: {db_Error} ")
            self.connection.rollback()

         
   def __del__(self):
      logger.debug("Script Closed. Closing Databse Connection.")
      for db_values in (self.cursor, self.connection):
         try:
               db_values.close()
         except:
               pass
