import pandas as pd
import os
import json
import re

def validate_file(data_file: str, control_file: str) -> dict:
    """
    Validate a data file against rules defined in a control JSON file.

    Parameters:
        data_file (str): Path to the data file (CSV).
        control_file (str): Path to the control JSON file.

    Returns:
        dict: Validation results with pass/fail status for each check.
    """
    print("data files and control files validation started")
    # Load control file
    with open(control_file, "r") as f:
        control = json.load(f)

    results = {}

    # 1. Extension check
    results["extension_check"] = data_file.endswith(control["expected_extension"])

    # 2. Filename pattern check (replace yyyymmdd with regex)
    expected_pattern = control["file_name"].replace("yyyymmdd", r"\d{8}")
    if not re.match(f"^{expected_pattern}$", os.path.basename(data_file)):
        results["filename_check"] = False
    else:
        results["filename_check"] = True

    # 3. Load data
    try:
        df = pd.read_csv(data_file)
    except Exception as e:
        results["load_error"] = str(e)
        return results

    # 4. Column check
    missing_cols = [col for col in control["expected_columns"] if col not in df.columns]
    results["columns_check"] = (len(missing_cols) == 0)
    results["missing_columns"] = missing_cols

    # 5. Row count check
    results["row_count_check"] = (len(df) == control["expected_rows"])
    results["actual_rows"] = len(df)

    print("data files and control files validation completed")

    return results

# Paths
control_files_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\config\control_files"
data_files_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\ingestion"

# List files
control_files = os.listdir(control_files_path)
data_files = os.listdir(data_files_path)

# Pair files --> data file and control file
df_ctl_files = list(zip(data_files, control_files))
print("Pairs:", df_ctl_files)

# Validate each pair
for data_fname, control_fname in df_ctl_files:
    data_file_path = os.path.join(data_files_path, data_fname)
    control_file_path = os.path.join(control_files_path, control_fname)

    result = validate_file(data_file_path, control_file_path)
    print(f"\nValidation for {data_fname} vs {control_fname}:")
    for check, status in result.items():
        print(f"  {check}: {status}")
