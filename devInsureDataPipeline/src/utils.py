import os
import logging
import datetime

import pandas as pd


def setup_logger():
    """
    Configure logger to write daily audit logs to file AND console.
    """
    today_str = datetime.datetime.now().strftime("%Y%m%d")
    log_folder = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\logs"
    os.makedirs(log_folder, exist_ok=True)

    log_file = os.path.join(log_folder, f"audit_{today_str}.log")

    # Create logger
    logger = logging.getLogger("AuditLogger")
    logger.setLevel(logging.INFO)

    # Avoid duplicate handlers if setup_logger is called multiple times
    if not logger.handlers:
        # File handler
        file_handler = logging.FileHandler(log_file)
        file_handler.setLevel(logging.INFO)

        # Console handler
        console_handler = logging.StreamHandler()
        console_handler.setLevel(logging.INFO)

        # Common format
        formatter = logging.Formatter(
            "%(asctime)s | %(levelname)s | %(message)s",
            datefmt="%Y-%m-%d %H:%M:%S"
        )
        file_handler.setFormatter(formatter)
        console_handler.setFormatter(formatter)

        # Add handlers
        logger.addHandler(file_handler)
        logger.addHandler(console_handler)

    return logger

# ✅ Initialize once
logger = setup_logger()

# -------------------------------
# Ingestion logging
# -------------------------------
def archilog_ingestion(source_file: str, status: str):

    log_message = f"[INGESTION] File={source_file} | Status={status}"

    logger.info(log_message)

    return log_message


# -------------------------------
# Preprocess logging
# -------------------------------
def log_preprocess(file_name: str, rows_in:int=None, rows_out:int=None, status: str=None):
    """
    Log preprocessing events.
    Parameters:
        file_name : str → file processed
        rows_in   : int → input rows
        rows_out  : int → output rows
        status    : str → success/failure
    """
    logger.info(f"[PREPROCESS] File={file_name} | RowsIn={rows_in} | RowsOut={rows_out} | Status={status}")


# -------------------------------
# Retention logging
# -------------------------------
def log_retention(file_name: str, archive_path: str, status: str):
    """
    Log retention/archive events.
    Parameters:
        file_name    : str → file archived
        archive_path : str → destination path
        status       : str → success/failure
    """
    logger.info(f"[RETENTION] File={file_name} | Archive={archive_path} | Status={status}")


# -------------------------------
# Example usage
# -------------------------------
if __name__ == "__main__":
    # Example ingestion log
    archilog_ingestion("claims_20260528.csv", "SUCCESS")

    # Example preprocess log
    log_preprocess("claims_20260528.csv", rows_in=1000, rows_out=950, status="SUCCESS")

    # Example retention log
    log_retention("claims_20260528.csv", "retention/archive/20260528/DataFiles.zip", "SUCCESS")

    print("✅ Audit logs written to logs/audit_YYYYMMDD.log")
