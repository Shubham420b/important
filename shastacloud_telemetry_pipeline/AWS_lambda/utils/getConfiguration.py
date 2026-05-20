"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    KibanaEvents AWS Lambda Codebase
- @language:    Python
"""

import boto3 
import json, os
from dotenv import load_dotenv
from utils.logger_manager import LoggerClass

logger = LoggerClass().get_logger(__name__, '/main/mainModule')
load_dotenv()

def getConfigValues():
    """
        Objective: Fetch configurations values from env files/Cloud secrets manager
        Parameters: None
        Return value: 
            # secrets_object , if successfully fetched configuration values
            # None,             else
    """ 
    environment = os.environ.get('ENV')
    if(environment == "LOCAL"):
        logger.debug("Local deployment detected. Fetching Configuration Values From env File.")
        return os.environ
    else:
        logger.debug("Fetching Configuration Values From AWS Secret Manager")
        try:
            boto_client = boto3.client("secretsmanager")
            response = boto_client.get_secret_value(
                SecretId = os.environ.get('AWS_SECRETS_NAME')
            )
            secrets_object = json.loads(response['SecretString'])
            return secrets_object
        except Exception as configError:
            logger.error(f"Unable To Get Secrets From AWS- {configError}")
            return None
