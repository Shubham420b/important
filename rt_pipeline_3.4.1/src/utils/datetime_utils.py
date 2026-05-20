from datetime import datetime, timedelta
import pytz

from src.utils.logger import LoggerService
logger = LoggerService().get_logger(__name__, '/notifications/notificationModule')

def epoch_to_utc(
    epoch: int
) -> datetime:
    ts_str = str(epoch)
    ts_len = len(ts_str)

    if ts_len == 10:
        # 10-digit timestamp (seconds)
        dt_object = datetime.fromtimestamp(epoch, pytz.timezone("UTC"))
        return dt_object
    elif ts_len == 13:
        # 13-digit timestamp (milliseconds)
        seconds = epoch // 1000
        milliseconds = epoch % 1000
        dt_object = datetime.fromtimestamp(seconds, pytz.timezone("UTC"))
        return dt_object + timedelta(milliseconds=milliseconds)
    elif ts_len == 16:
        # 16-digit timestamp (microseconds)
        seconds = epoch // 1000000
        microseconds = epoch % 1000000
        dt_object = datetime.fromtimestamp(seconds, pytz.timezone("UTC"))
        return dt_object + timedelta(microseconds=microseconds)
    else:
        logger.error(f"Unsupported timestamp length: {ts_len} digits.")
        return None
