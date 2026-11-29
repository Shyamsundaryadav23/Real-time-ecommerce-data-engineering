
import pandas as pd

from ingestion.utils.logger import get_logger

logger = get_logger("customers_validator")


def validate_customers_dataset(raw_df, converted_df):

    if not isinstance(raw_df, pd.DataFrame):
        raise TypeError("raw_df must be a pandas DataFrame")

    if not isinstance(converted_df, pd.DataFrame):
        raise TypeError("converted_df must be a pandas DataFrame")

    if converted_df.empty:
        raise ValueError("Customers DataFrame is empty")

    original_df = raw_df.loc[converted_df.index].reset_index(drop=True)
    df = converted_df.reset_index(drop=True).copy()

    reasons = [[] for _ in range(len(df))]

    def add_reason(mask, message):
        for position in range(len(df)):
            if bool(mask.iloc[position]):
                reasons[position].append(message)

    # 1. Required column validation
    required_columns = [
        "customer_id",
        "customer_unique_id",
        "customer_zip_code_prefix",
        "customer_city",
        "customer_state"
    ]

    missing_columns = [
        col for col in required_columns if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(f"Missing columns: {missing_columns}")

    # 2. Required field validation
    for column in required_columns:
        missing_mask = (
            df[column].isna()
            | df[column].astype("string").str.strip().eq("")
        )
        add_reason(missing_mask, f"{column} is missing")

    # 3. Customer ID duplicate validation
    duplicate_mask = df["customer_id"].duplicated(keep=False)
    add_reason(duplicate_mask, "Duplicate customer_id")

    # 4. Customer ID format validation
    customer_id_pattern = r"^[a-fA-F0-9]{32}$"

    invalid_customer_id = ~original_df["customer_id"].astype(
        "string"
    ).str.strip().str.match(customer_id_pattern, na=False)

    add_reason(
        invalid_customer_id,
        "Invalid customer_id format"
    )

    # 5. Customer unique ID format validation
    invalid_unique_id = ~original_df["customer_unique_id"].astype(
        "string"
    ).str.strip().str.match(customer_id_pattern, na=False)

    add_reason(
        invalid_unique_id,
        "Invalid customer_unique_id format"
    )

    # 6. ZIP code validation: Olist uses 5-digit prefixes
    invalid_zip = ~original_df["customer_zip_code_prefix"].astype(
        "string"
    ).str.strip().str.match(r"^\d{5}$", na=False)

    add_reason(
        invalid_zip,
        "Invalid customer_zip_code_prefix format"
    )

    # 7. State validation: Brazilian state codes have 2 letters
    invalid_state = ~df["customer_state"].astype(
        "string"
    ).str.strip().str.match(r"^[A-Za-z]{2}$", na=False)

    add_reason(
        invalid_state,
        "Invalid customer_state format"
    )

    # 8. City validation
    invalid_city = (
        df["customer_city"].astype("string").str.strip().str.len() < 2
    )

    add_reason(
        invalid_city,
        "Invalid customer_city"
    )

    # 9. Split valid and rejected records
    rejected_mask = pd.Series(
        [len(reason_list) > 0 for reason_list in reasons]
    )

    valid_df = df.loc[~rejected_mask.values].copy()

    rejected_df = df.loc[rejected_mask.values].copy()

    rejected_df["rejection_reason"] = [
        "; ".join(reasons[index])
        for index in range(len(reasons))
        if reasons[index]
    ]

    summary = {
        "total_records": len(df),
        "valid_records": len(valid_df),
        "rejected_records": len(rejected_df),
        "duplicate_customer_ids": int(duplicate_mask.sum()),
        "invalid_customer_ids": int(invalid_customer_id.sum()),
        "invalid_unique_ids": int(invalid_unique_id.sum()),
        "invalid_zip_codes": int(invalid_zip.sum()),
        "invalid_states": int(invalid_state.sum()),
        "invalid_cities": int(invalid_city.sum())
    }

    logger.info(
        "Customers validation completed | "
        f"Total: {summary['total_records']} | "
        f"Valid: {summary['valid_records']} | "
        f"Rejected: {summary['rejected_records']}"
    )

    return valid_df, rejected_df, summary
