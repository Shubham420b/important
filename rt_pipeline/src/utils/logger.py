"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    Telemetry Pipeline Codebase
- @language:    Python
"""

import logging
import logging.handlers as handlers

from src.config.logger_config import COLOR_CODE, SET_LOG_LEVEL_TO, LOG_MESSAGE_FORMAT

class FormatterClass(logging.Formatter):
    FORMATS = {
        logging.DEBUG: COLOR_CODE["BLUE"] + LOG_MESSAGE_FORMAT + COLOR_CODE["RESET"],
        logging.INFO: COLOR_CODE["GREEN"] + LOG_MESSAGE_FORMAT + COLOR_CODE["RESET"],
        logging.WARNING: COLOR_CODE["YELLOW"] + LOG_MESSAGE_FORMAT + COLOR_CODE["RESET"],
        logging.ERROR: COLOR_CODE["BOLD_RED"] + LOG_MESSAGE_FORMAT + COLOR_CODE["RESET"],
        logging.CRITICAL: COLOR_CODE["MAGENTA"] + LOG_MESSAGE_FORMAT + COLOR_CODE["RESET"],
    }

    def format(self, record):
        log_fmt = self.FORMATS.get(record.levelno)
        formatter = logging.Formatter(log_fmt)
        return formatter.format(record)


class LoggerService(logging.Formatter):
    """
        Objective: Logger Class.
        Parameters: 
            # logging.Formatter: Formatter object of logging library
        Return value: formatted object
    """

    def get_logger(self, module_name, file_name):
        # Logger object initialization
        logger = logging.getLogger(module_name)                # Create Logger For Specific Module
        logger.propagate = False

        logger.setLevel(SET_LOG_LEVEL_TO)                      # Set Log Level 

        # file_handler = handlers.RotatingFileHandler('./logs'+file_name+'.log', maxBytes=100*1024*1024, backupCount=2)             # Handler - Console/File
        # file_handler.setLevel(logging.DEBUG) 

        # error_handler = handlers.RotatingFileHandler('./logs'+file_name+'-error.log', maxBytes=100*1024*1024, backupCount=2)             # Handler - Console/File
        # error_handler.setLevel(logging.ERROR)  

        console_handler = logging.StreamHandler()   
        console_handler.setFormatter(FormatterClass())  

        formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
        # file_handler.setFormatter(formatter)            # Set Formatting For Custom Logger
        # error_handler.setFormatter(formatter)            # Set Formatting For Custom Logger

        logger.addHandler(console_handler)
        # logger.addHandler(file_handler)                     # Adding Handler For Custom Logger
        # logger.addHandler(error_handler)                     # Adding Handler For Custom Logger

        return logger
