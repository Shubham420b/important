import os
from typing import Dict


# Log level configuration
DEFAULT_LOG_LEVEL: str = "DEBUG"
SET_LOG_LEVEL_TO: str = os.environ.get("LOG_LEVEL", DEFAULT_LOG_LEVEL).upper()


# ANSI color codes for terminal output
COLOR_CODE: Dict[str, str] = {
    "GREY": "\x1b[38;21m",
    "BLUE": "\x1b[38;5;39m",
    "YELLOW": "\x1b[38;5;226m",
    "RED": "\x1b[38;5;196m",
    "BOLD_RED": "\x1b[31;1m",
    "RESET": "\x1b[0m",
    "MAGENTA": "\x1b[35m",
    "GREEN": "\x1b[32m"
}


# Log message formats
DEFAULT_LOG_FORMAT: str = "%(asctime)s | %(levelname)s | %(message)s"
VERBOSE_LOG_FORMAT: str = "%(asctime)s - %(name)s - %(levelname)s - %(message)s (%(filename)s:%(lineno)d)"

# Use the default format by default, can be overridden by environment variable
LOG_MESSAGE_FORMAT: str = os.environ.get("LOG_FORMAT", DEFAULT_LOG_FORMAT)
