import os
import pandas as pd
import re
import json
import datetime
from devInsureDataPipeline.src.utils import archilog_ingestion, log_preprocess
def preprocess_file(path: str,
                    target_folder: str | None = None) -> pd.DataFrame:
    """
    Load a CSV file, clean duplicates, rename columns,
    add audit columns (file_date, ingestion_date),
    and optionally write to parquet in target_folder.
    """

    filename = os.path.basename(path)

    try:
        # Load the file
        df = pd.read_csv(path)
        archilog_ingestion(filename, "SUCCESS")   # log ingestion
    except Exception as e:
        archilog_ingestion(filename, f"FAILURE: {e}")
        raise

    # Column rename mapping
    rename_map = {
        "Age": "customers_Age",
        "City": "customers_City",
        "Start_Date": "policies_Start_Date"
    }
    df.rename(columns=rename_map, inplace=True)

    # Remove duplicate rows
    df.drop_duplicates(inplace=True)

    # Extract date from filename (format: yyyymmdd)
    match = re.search(r"(\d{8})", filename)
    if match:
        file_date = datetime.datetime.strptime(match.group(1), "%Y%m%d").date()
        df["file_date"] = pd.to_datetime(file_date)
    else:
        df["file_date"] = pd.NaT

    # Add ingestion_date (system date when pipeline runs)
    df["ingestion_date"] = pd.to_datetime(datetime.date.today())

    # Convert business date columns (if present)
    date_columns = ["Claim_Date", "Payment_Date", "policies_Start_Date"]
    for col in date_columns:
        if col in df.columns:
            df[col] = pd.to_datetime(df[col], errors="coerce", format="%Y-%m-%d")

    # Log preprocessing with row counts
    log_preprocess(filename, rows_in=len(df), rows_out=len(df.drop_duplicates()), status="SUCCESS")

    # If target_folder is provided, save parquet
    if target_folder:
        os.makedirs(target_folder, exist_ok=True)
        base_name = os.path.splitext(filename)[0] + ".parquet"
        parquet_file_path = os.path.join(target_folder, base_name)
        df.to_parquet(parquet_file_path, engine="pyarrow", index=False)
        print(f"Written to: {parquet_file_path}")

    return df

data_files_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\ingestion"
preprocessed_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\preprocessed"

for file in os.listdir(data_files_path):
    file_path = os.path.join(data_files_path, file)
    print("Reading:", file_path)
    preprocess_file(file_path, target_folder=preprocessed_path)


