"""
- @author:      Vashudev
- @project:     Shasta
- @codebase:    KibanaEvents AWS Lambda Codebase
- @language:    Python
"""

import logging
import logging.handlers as handlers

class FormatterClass(logging.Formatter):
    grey = '\x1b[38;21m'
    blue = '\x1b[38;5;39m'
    yellow = '\x1b[38;5;226m'
    red = '\x1b[38;5;196m'
    bold_red = '\x1b[31;1m'
    reset = '\x1b[0m'
    magenta = '\x1b[35m'
    green = '\x1b[32m'

    # format = "%(asctime)s - %(name)s - %(levelname)s - %(message)s (%(filename)s:%(lineno)d)"
    format = "%(asctime)s | %(levelname)s | %(message)s "


    FORMATS = {
        logging.DEBUG: blue + format + reset,
        logging.INFO: green + format + reset,
        logging.WARNING: yellow + format + reset,
        logging.ERROR: bold_red + format + reset,
        logging.CRITICAL: magenta + format + reset,
    }

    def format(self, record):
        log_fmt = self.FORMATS.get(record.levelno)
        formatter = logging.Formatter(log_fmt)
        return formatter.format(record)



class LoggerClass(logging.Formatter):
    """
        Objective: Logger Class.
        Parameters: 
            # logging.Formatter: Formatter object of logging library
        Return value: formatted object
    """

    def getlogger(self, module_name, file_name):
        # Logger object initialization
        logger = logging.getLogger(module_name)                # Create Logger For Specific Module
        logger.propagate = False

        logger.setLevel('DEBUG')                            # Set Log Level 

        console_handler = logging.StreamHandler()   
        console_handler.setFormatter(FormatterClass())  
        logger.addHandler(console_handler)
        return logger
