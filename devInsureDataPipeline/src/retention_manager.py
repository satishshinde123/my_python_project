import os
import shutil
from datetime import datetime
from devInsureDataPipeline.src.utils import log_retention
import os
import shutil
from datetime import datetime

def archive_file(source_folder: str, archive_root: str, subfolder: str):
    """
    Archive processed files into retention/archive/YYYYMMDD/<subfolder>.zip

    Parameters
    ----------
    source_folder : str
        Path to the folder containing processed files.
    archive_root : str
        Root archive folder (e.g., retention/archive).
    subfolder : str
        Subfolder name under today's date (e.g., "DataFiles", "ControlFiles").
    """

    # Create today's date folder (YYYYMMDD)
    today_str = datetime.now().strftime("%Y%m%d")
    archive_date_folder = os.path.join(archive_root, today_str)
    os.makedirs(archive_date_folder, exist_ok=True)

    # Temporary folder to collect files before zipping
    temp_folder = os.path.join(archive_date_folder, subfolder)
    os.makedirs(temp_folder, exist_ok=True)

    # Move all files from source to temp_folder
    for file_name in os.listdir(source_folder):
        source_path = os.path.join(source_folder, file_name)

        # Skip subfolders, only archive files
        if not os.path.isfile(source_path):
            continue

        archive_path = os.path.join(temp_folder, file_name)
        shutil.move(source_path, archive_path)
        print(f"Moved: {file_name} → {archive_path}")

        #  Log retention after moving each file
        log_retention(file_name, archive_path, "SUCCESS")

    # Create zip archive of the subfolder
    zip_base = os.path.join(archive_date_folder, subfolder)
    shutil.make_archive(zip_base, 'zip', temp_folder)
    print(f"🗜️ Zipped folder: {zip_base}.zip")

    # Log retention for the zipped folder itself
    log_retention(f"{subfolder}.zip", f"{zip_base}.zip", "SUCCESS")

    # Remove temp folder after zipping (optional cleanup)
    shutil.rmtree(temp_folder)



# -------------------------------
# Example usage in pipeline
# -------------------------------

# Source folders (processed data + control files)
data_source    = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\ingestion"
control_source = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\config\control_files"

# Archive root folder
archive_root = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\retention\archive"

# Archive data files → retention/archive/YYYYMMDD/DataFiles.zip
archive_file(data_source, archive_root, subfolder="DataFiles")

# Archive control files → retention/archive/YYYYMMDD/ControlFiles.zip
archive_file(control_source, archive_root, subfolder="ControlFiles")
