from devInsureDataPipeline.src.utils import archilog_ingestion, log_preprocess

import pandas as pd
import os
# Show all columns
pd.set_option("display.max_columns", None)

# Show all rows
pd.set_option("display.max_rows", None)

# Show full column width
pd.set_option("display.max_colwidth", None)

# Adjust display width
pd.set_option("display.width", None)

# Prevent line wrapping
pd.set_option("display.expand_frame_repr", False)

import pandas as pd
import os
import datetime
import re

#
# curated_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\preprocessed"
# # print(os.listdir( curated_path))
# claims_path=r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\preprocessed\claims_20260525.parquet"
# policies_path=r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\preprocessed\policies_20260525.parquet"
# customers_path=r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\preprocessed\customers_20260525.parquet"
# payments_path=r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\preprocessed\payments_20260525.parquet"
# output_path=r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsure Daaaaaaasaaaaaaae   qwertyuuuiop[]
def build_curated(
    claims_path: str,
    policies_path: str,
    customers_path: str,
    payments_path: str,
    output_path: str,
    key_cols: list = ["Claim_ID", "Policy_ID"]
) -> pd.DataFrame | None:
    """
    Build curated enriched dataset with business logic and incremental load.
    - Joins claims, policies, customers, payments
    - Removes audit columns
    - Renames columns to standardized schema
    - Performs upsert (insert new, update changed, skip unchanged)
    - Returns None if no changes detected
    """

    # -----------------------------
    # Load source parquet files
    # -----------------------------
    try:
        claims_df = pd.read_parquet(claims_path)
        policies_df = pd.read_parquet(policies_path)
        customers_df = pd.read_parquet(customers_path)
        payments_df = pd.read_parquet(payments_path)

        # Log ingestion success
        print(archilog_ingestion(claims_path, "SUCCESS"))
        print(archilog_ingestion(policies_path, "SUCCESS"))
        print(archilog_ingestion(customers_path, "SUCCESS"))
        print(archilog_ingestion(payments_path, "SUCCESS"))
        print(" Parquet files loaded")

    except Exception as e:
        archilog_ingestion("Curated Load", f"FAILURE: {e}")
        raise

    print("Building Curated Layer Process Started:")

    # -----------------------------
    # Remove duplicate audit columns
    # -----------------------------
    for df in [claims_df, policies_df, customers_df, payments_df]:
        df.drop(columns=["ingestion_date", "file_date"], errors="ignore", inplace=True)

    # -----------------------------
    # Business logic joins
    # -----------------------------
    curated_df = (
        claims_df
        .merge(policies_df,  on="Policy_ID",   how="left", suffixes=("_claim", "_policy"))
        .merge(customers_df, on="Customer_ID", how="left")
        .merge(payments_df,  on="Policy_ID",   how="left", suffixes=("", "_payment"))
    )
    print("Business logic joins are applied on the PreProcessed Parquet files: completed")
    # -----------------------------
    # Column rename maps
    # -----------------------------
    rename_map = {
        "Policy_ID": "policies_ID",
        "Customer_ID": "customers_ID",
        "Policy_Type": "policies_Type",
        "Customer_Name": "customers_Name",
        "Payment_ID": "payments_ID",
        "Payment_Date": "payments_Date",
        "Payment_Amount": "payments_Amount"
    }
    rename_map_revert = {v: k for k, v in rename_map.items()}  # auto-reverse

    # -----------------------------
    # First run → full load
    # -----------------------------
    if not os.path.exists(output_path):
        curated_df["ingestion_date"] = pd.Timestamp.now()
        curated_df["load_type"] = "full"
        final_df = curated_df.drop_duplicates(subset=key_cols, keep="last")
        final_df.rename(columns=rename_map, inplace=True)
        print(log_preprocess("Read PreProcess Data and remove duplicate", rows_in=len(curated_df), rows_out=len(final_df), status="SUCCESS"))
        final_df.to_parquet(output_path, index=False)
        print(f"📦 Full load: {len(final_df)} unique rows written")
        return final_df

    # -----------------------------
    # Incremental load / upsert
    # -----------------------------
    existing_df = pd.read_parquet(output_path)
    print(archilog_ingestion(output_path, "SUCCESS"))
    existing_df.rename(columns=rename_map_revert, inplace=True)  # revert to source schema

    merged = curated_df.merge(
        existing_df,
        on=key_cols,
        how="outer",
        indicator=True,
        suffixes=("_new", "_old")
    )

    print(log_preprocess(f"join PreProcessed parquet Files Count-{len(curated_df)}, After Merging with Existing curated data {len(merged)}) ", rows_in=len(curated_df), rows_out=len(merged),status="SUCCESS"))

    # Map back to original column names
    col_map = {}
    for col in curated_df.columns:
        if col in key_cols:
            col_map[col] = col
        elif f"{col}_new" in merged.columns:
            col_map[col] = f"{col}_new"
        elif f"{col}_old" in merged.columns:
            col_map[col] = f"{col}_old"
        elif col in merged.columns:
            col_map[col] = col
        else:
            raise KeyError(f"{col} not found in merged DataFrame")

    # -----------------------------
    # New rows
    # -----------------------------
    new_rows = merged.loc[merged["_merge"] == "left_only", list(col_map.values())]
    new_rows.columns = curated_df.columns
    new_rows["load_type"] = "new"
    new_rows["ingestion_date"] = pd.Timestamp.now()

    # -----------------------------
    # Updated rows (exclude audit columns)
    # -----------------------------
    audit_cols = {"ingestion_date", "file_date", "load_type"}
    diff_mask = pd.Series(False, index=merged.index)   # FIX: initialize as Series
    diff_details = {}

    for col in curated_df.columns:
        if col in key_cols or col in audit_cols:
            continue
        new_col, old_col = f"{col}_new", f"{col}_old"
        if new_col in merged.columns and old_col in merged.columns:
            col_diff = merged[new_col] != merged[old_col]
            diff_mask = diff_mask | col_diff
            if col_diff.any():
                diff_details[col] = col_diff.sum()   # count how many rows differ in this column

    updated_rows = merged.loc[(merged["_merge"] == "both") & diff_mask, list(col_map.values())]
    updated_rows.columns = curated_df.columns
    updated_rows["load_type"] = "updated"
    updated_rows["ingestion_date"] = pd.Timestamp.now()

    # -----------------------------
    # Existing unchanged rows
    # -----------------------------
    existing_rows = existing_df.copy()
    existing_rows["load_type"] = "existing"

    # -----------------------------
    # Skip write if no changes
    # -----------------------------
    if new_rows.empty and updated_rows.empty:
        print(" No changes detected → parquet not updated")
        return None

    # -----------------------------
    # Combine and deduplicate
    # -----------------------------
    final_df = pd.concat([existing_rows, new_rows, updated_rows], ignore_index=True)
    final_df = final_df.drop_duplicates(subset=key_cols, keep="last")
    final_df.rename(columns=rename_map, inplace=True)  # apply target schema

    # -----------------------------
    # Save parquet + print summary
    # -----------------------------
    final_df.to_parquet(output_path, index=False)

    print(log_preprocess("Parquet file loaded into Curated layer", rows_in=len(curated_df), rows_out=len(final_df),status="SUCCESS"))

    # print("Load type summary:")
    # print(f"    New rows inserted   : {len(new_rows)}")
    # print(f"    Rows updated        : {len(updated_rows)}")
    # print(f"    Existing unchanged  : {len(existing_rows)}")
    # print(f"    Final dataset size  : {len(final_df)} rows written")

    # if diff_details:
    #     print("\n🔎 Column differences summary:")
    #     for col, count in diff_details.items():
    #         print(f"   • {col}: {count} row(s) changed")

    print("Building Curated Layer process has been sucesfully completed:")

    return final_df



# Example usage of build_curated
#
# claims_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\preprocessed\claims_20260525.parquet"
# policies_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\preprocessed\policies_20260525.parquet"
# customers_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\preprocessed\customers_20260525.parquet"
# payments_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\preprocessed\payments_20260525.parquet"
#
# output_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\curated\claims_enriched.parquet"
#
# # Define key columns for upsert
# key_cols = ["Claim_ID", "Policy_ID","Payment_ID","Customer_ID"]
#
# # Call the build_curated function
# curated_df = build_curated(
#     claims_path=claims_path,
#     policies_path=policies_path,
#     customers_path=customers_path,
#     payments_path=payments_path,
#     output_path=output_path,
#     key_cols=key_cols
# )
#
# # Check result
# if curated_df is not None:
#     print("Curated DataFrame shape:", curated_df.shape)
# else:
#     print("No changes detected, parquet not updated.")

def build_semantic(curated_path,
                   group_by_cols,
                   agg_rules,
                   output_path,
                   key_cols=None):
    """
    Build semantic aggregation with incremental load logic.
    - Aggregates curated data using group_by_cols + agg_rules
    - Performs upsert (insert new, update changed, skip unchanged)
    - Returns None if no changes detected
    """

    try:
        # -----------------------------
        # Step 1: Read curated parquet
        # -----------------------------
        print("Building Semantic Layer Process Started:")

        curated_df = pd.read_parquet(curated_path)
        # Log ingestion success
        print(archilog_ingestion(curated_path, "SUCCESS"))
        print(" Curated parquet loaded")

        # -----------------------------
        # Step 2: Build semantic aggregation
        # -----------------------------
        latest_df = (
            curated_df
            .groupby(group_by_cols)
            .agg(**agg_rules)
            .reset_index()
        )
        print(" Latest semantic aggregation created")

        # -----------------------------
        # Step 3: First run → full load
        # -----------------------------
        if not os.path.exists(output_path):
            latest_df["ingestion_date"] = pd.Timestamp.now()
            latest_df["load_type"] = "full"
            final_df = latest_df.drop_duplicates(subset=key_cols, keep="last")
            final_df.drop(columns=["ingestion_date", "load_type"], inplace=True)
            print(log_preprocess("Read Curated Data and remove duplicate", rows_in=len(curated_df),
                                 rows_out=len(final_df), status="SUCCESS"))

            final_df.to_parquet(output_path, index=False)
            print(f" Full load: {len(final_df)} rows written")
            return final_df

        # -----------------------------
        # Step 4: Incremental load / upsert
        # -----------------------------
        existing_df = pd.read_parquet(output_path)
        print(archilog_ingestion(curated_path, "SUCCESS"))
        print("Read Existing semantic data")

        merged = latest_df.merge(
            existing_df,
            on=key_cols,
            how="outer",
            indicator=True,
            suffixes=("_new", "_old")
        )

        # Map back to original column names
        col_map = {}
        for col in latest_df.columns:
            if col in key_cols:
                col_map[col] = col
            elif f"{col}_new" in merged.columns:
                col_map[col] = f"{col}_new"
            elif f"{col}_old" in merged.columns:
                col_map[col] = f"{col}_old"
            elif col in merged.columns:
                col_map[col] = col
            else:
                raise KeyError(f"{col} not found in merged DataFrame")

        # New rows
        new_rows = merged.loc[merged["_merge"] == "left_only", list(col_map.values())]
        new_rows.columns = latest_df.columns
        new_rows["load_type"] = "new"
        new_rows["ingestion_date"] = pd.Timestamp.now()

        # Updated rows (exclude audit columns)
        audit_cols = {"ingestion_date", "file_date", "load_type"}
        diff_mask = pd.Series(False, index=merged.index)
        diff_details = {}

        for col in latest_df.columns:
            if col in key_cols or col in audit_cols:
                continue
            new_col, old_col = f"{col}_new", f"{col}_old"
            if new_col in merged.columns and old_col in merged.columns:
                col_diff = merged[new_col] != merged[old_col]
                diff_mask = diff_mask | col_diff
                if col_diff.any():
                    diff_details[col] = col_diff.sum()

        updated_rows = merged.loc[(merged["_merge"] == "both") & diff_mask, list(col_map.values())]
        updated_rows.columns = latest_df.columns
        updated_rows["load_type"] = "updated"
        updated_rows["ingestion_date"] = pd.Timestamp.now()

        # Existing unchanged rows
        existing_rows = existing_df.copy()
        existing_rows["load_type"] = "existing"

        # Skip write if no changes
        if new_rows.empty and updated_rows.empty:
            print(" No changes detected → parquet not updated")
            return None

        # Combine and deduplicate
        final_df = pd.concat([existing_rows, new_rows, updated_rows], ignore_index=True)
        final_df = final_df.drop_duplicates(subset=key_cols, keep="last")
        final_df.drop(columns=["ingestion_date","load_type"], inplace=True)

        # Save parquet
        final_df.to_parquet(output_path, index=False)

        print(log_preprocess("Parquet file loaded into Semantic layer", rows_in=len(curated_df), rows_out=len(final_df),
                             status="SUCCESS"))
        print("Building Semantic Layer Process Ended:")

        return final_df

    except FileNotFoundError as error:
        print(f" File not found: {error}")
    except KeyError as error:
        print(f" Column not found: {error}")
    except Exception as error:
        print(f" Unexpected error: {error}")

# ----------------------------------------
# Call build_semantic for different aggregations
# ----------------------------------------
#
# Path to curated input parquet
curated_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\curated\claims_enriched.parquet"

# ----------------------------------------
# 1. Policy Type Aggregation
# ----------------------------------------

# Output path for PolicyType semantic parquet
PolicyAgg_output_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\semantic\PolicyTypeAgg.parquet"

# Group by column(s) → policies_Type
group_by_cols = ["policies_Type"]

# Aggregation rules → sum of Claim_Amount, count of Claim_ID
agg_rules = {
    "total_claims_amount": pd.NamedAgg(column="Claim_Amount", aggfunc="sum"),
    "count_claims": pd.NamedAgg(column="Claim_ID", aggfunc="count")
}

# Key column(s) for upsert logic
key_cols = ["policies_Type"]

# Call the semantic build function
semantic_df = build_semantic(
    curated_path=curated_path,
    group_by_cols=group_by_cols,
    agg_rules=agg_rules,
    output_path=PolicyAgg_output_path,
    key_cols=key_cols
)

# ----------------------------------------
# 2. City Aggregation
# ----------------------------------------

# Output path for City semantic parquet
CityAgg_output_path = r"C:\Users\Satish Shinde\PycharmProjects\InsureDataPipelineData\devInsureDataPipeline\data\semantic\CityAgg.parquet"

# Group by column(s) → customers_City
group_by_cols = ["customers_City"]

# Aggregation rules → same as above (sum + count)
agg_rules = {
    "total_claims_amount": pd.NamedAgg(column="Claim_Amount", aggfunc="sum"),
    "count_claims": pd.NamedAgg(column="Claim_ID", aggfunc="count")
}

# Key column(s) for upsert logic
key_cols = ["customers_City"]

# Call the semantic build function
semantic_df = build_semantic(
    curated_path=curated_path,
    group_by_cols=group_by_cols,
    agg_rules=agg_rules,
    output_path=CityAgg_output_path,
    key_cols=key_cols
)
