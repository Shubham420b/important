import os
import sys
import json
import boto3 
from dotenv import load_dotenv
load_dotenv()

from src.utils.logger import LoggerService
logger = LoggerService().get_logger(__name__, '/main/mainModule')
credentials = boto3.Session().get_credentials()

class EnvService():
    def __init__(
        self
    ) -> None:
        self.secrets = {}
        self.secrets_source = os.environ.get("ENV").lower()
        # self.get_secrets()
        logger.info(f"{self.secrets_source} cofiguration retrieved successfully")

    def get_secrets(
        self
    ) -> None:
        logger.debug(f"Connection attempt initiated for {self.secrets_source} configuration")
        if self.secrets_source == "local":
            self.secrets = os.environ
        else:
            try:
                boto_client = boto3.client("secretsmanager")
                response = boto_client.get_secret_value(
                    SecretId=os.environ.get('AWS_SECRETS_NAME')
                )
                self.secrets = json.loads(response['SecretString'])
            except Exception as configError:
                logger.error(f"AWS secrets_manager Err: {configError}")
                sys.exit(1)
    
    def set_file_logger_path(
        self
    ) -> None:
        base_dir = './logs'
        log_dirs = ['main', 'connection', 'healthcheck', 'state', 'events']
        
        if not os.path.exists(base_dir):
            os.mkdir(base_dir)
            
        for dir_name in log_dirs:
            dir_path = os.path.join(base_dir, dir_name)
            if not os.path.exists(dir_path):
                os.mkdir(dir_path)

# env_manager = EnvService()
