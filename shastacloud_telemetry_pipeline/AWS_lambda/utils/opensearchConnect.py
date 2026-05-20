"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    KibanaEvents AWS Lambda Codebase
- @language:    Python
"""

from opensearchpy import OpenSearch, RequestsHttpConnection, AWSV4SignerAuth
import boto3
from utils.logger_manager import LoggerClass
from opensearchpy.helpers import bulk

logger = LoggerClass().get_logger(__name__, '/main/mainModule')
credentials = boto3.Session().get_credentials()

class OpenSearchConnect():
    def __init__(self, host, port, username, password):
        self.client = None
        self.host = host
        self.port = port
        self.auth = (username, password)
        self.createOpenSearchConnection()
    
    def createOpenSearchConnection(self):
        try:
            logger.debug("Attempting To Connect With AWS OpenSearch")
            self.client = OpenSearch(
                hosts = [{'host': self.host, 'port': self.port}],
                http_compress = True, # enables gzip compression for request bodies
                http_auth = self.auth,
                use_ssl = True,
                verify_certs = True,
                connection_class = RequestsHttpConnection
                )
        except Exception as opsConnectErr:
            logger.error(f"OpenSearch connection error: {opsConnectErr}")
    
    def createIndex(self, index_name):
        try:
            logger.debug(f" Creating opensearch index: {index_name}")
            index_body = {
                'settings': {
                    'index': {
                    'number_of_shards': 4
                    }
                }
            }
            response_index = self.client.indices.create(index_name, body=index_body)
            logger.debug(f"Index creation response: {response_index} ")
            return True
        except Exception as indexErr:
            logger.error(f" Opensearch index create error: {indexErr}")
    
    def sendDocument(self, document, index_name):
        try:
            logger.debug(f"Sending document {document} to opensearch_index {index_name}")
            response_document = self.client.index(
                index = index_name,
                body = document,
                refresh = True
            )
            logger.debug(f"Document response: {response_document}")
        except Exception as documentErr:
            logger.error(f" Document Sending error: {documentErr}")
    
    def bulkSend(self, document):
        try:
            logger.debug(f"Sending bulk document {document} to opensearch")
            bulk(self.client, document)
            logger.debug(f"Successfully upload bulk document")
        except Exception as documentErr:
            logger.error(f" Bulk Document Sending error: {documentErr}")
