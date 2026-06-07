from devInsureDataPipeline.src.ingestion_manager import validate_file
import os
import pandas as pd
from devInsureDataPipeline.src.preprocessing_engine import preprocess_file
from devInsureDataPipeline.src.transformation_engine import build_semantic, build_curated
from devInsureDataPipeline.src.retention_manager import log_retention
from devInsureDataPipeline.src.utils import archilog_ingestion, log_preprocess


def main():
    # Paths
    control_files_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\config\control_files"
    data_files_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\ingestion"
    preprocessed_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\preprocessed"
    curated_output_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\curated\claims_enriched.parquet"
    semantic_output_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\semantic"

    # Step 1: Validation
    control_files = os.listdir(control_files_path)
    data_files = os.listdir(data_files_path)
    df_ctl_files = list(zip(data_files, control_files))

    validation_passed = True
    for data_fname, control_fname in df_ctl_files:
        data_file_path = os.path.join(data_files_path, data_fname)
        control_file_path = os.path.join(control_files_path, control_fname)

        result = validate_file(data_file_path, control_file_path)
        print(f"\nValidation for {data_fname} vs {control_fname}: {result}")

        if not all([
            result.get("extension_check", False),
            result.get("filename_check", False),
            result.get("columns_check", False),
            result.get("row_count_check", False)
        ]):
            validation_passed = False
            archilog_ingestion(data_fname, "VALIDATION FAILED")
            break

    # Step 2: Run pipeline only if validation passed
    if validation_passed:
        archilog_ingestion("Validation", "SUCCESS")
        print(" Validation passed → starting pipeline...")

        # Preprocess
        for file in os.listdir(data_files_path):
            file_path = os.path.join(data_files_path, file)
            print("Reading:", file_path)
            df = preprocess_file(file_path, target_folder=preprocessed_path)
            log_preprocess(f"Preprocess {file}", rows_in=len(df), rows_out=len(df), status="SUCCESS")
        # Initialize paths
        # claims_path = policies_path = customers_path = payments_path =None
        # Curated
        for file in os.listdir(preprocessed_path):
            file_path = os.path.join(preprocessed_path, file)
            if file.split("_")[0] == "claims":
                claims_path = os.path.join(preprocessed_path, file)
            elif file.split("_")[0] == "policies":
                policies_path = os.path.join(preprocessed_path, file)
            elif file.split("_")[0] == "customers":
                customers_path = os.path.join(preprocessed_path, file)
            elif file.split("_")[0] == "payments":
                payments_path = os.path.join(preprocessed_path, file)

        curated_df = build_curated(claims_path, policies_path, customers_path, payments_path, curated_output_path)
        if curated_df is not None:
            log_preprocess("Curated Build", rows_in=len(curated_df), rows_out=len(curated_df), status="SUCCESS")

            # ----------------------------------------
            # Semantic Aggregations
            # ----------------------------------------

            # Path to curated input parquet
            curated_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\curated\claims_enriched.parquet"

            # 1. Policy Type Aggregation
            PolicyAgg_output_path = os.path.join(semantic_output_path, "PolicyTypeAgg.parquet")
            group_by_cols = ["policies_Type"]
            agg_rules = {
                "total_claims_amount": pd.NamedAgg(column="Claim_Amount", aggfunc="sum"),
                "count_claims": pd.NamedAgg(column="Claim_ID", aggfunc="count")
            }
            key_cols = ["policies_Type"]

            semantic_df = build_semantic(
                curated_path=curated_output_path,
                group_by_cols=group_by_cols,
                agg_rules=agg_rules,
                output_path=PolicyAgg_output_path,
                key_cols=key_cols
            )
            # log_preprocess("PolicyType Semantic Build", rows_in=len(curated_df), rows_out=len(semantic_df), status="SUCCESS")

            # 2. City Aggregation
            CityAgg_output_path = os.path.join(semantic_output_path, "CityAgg.parquet")
            group_by_cols = ["customers_City"]
            agg_rules = {
                "total_claims_amount": pd.NamedAgg(column="Claim_Amount", aggfunc="sum"),
                "count_claims": pd.NamedAgg(column="Claim_ID", aggfunc="count")
            }
            key_cols = ["customers_City"]

            semantic_df = build_semantic(
                curated_path=curated_path,
                group_by_cols=group_by_cols,
                agg_rules=agg_rules,
                output_path=CityAgg_output_path,
                key_cols=key_cols
            )
            # log_preprocess("City Semantic Build", rows_in=len(curated_df), rows_out=len(semantic_df), status="SUCCESS")

        else:
            archilog_ingestion("Curated Build", "NO CHANGES")


if __name__ == "__main__":
    main()
