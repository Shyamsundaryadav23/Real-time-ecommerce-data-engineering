
import pandas as pd

from ingestion.utils.logger import get_logger

logger = get_logger("sellers_validator")


def validate_sellers_dataset(raw_df, converted_df):

    if not isinstance(raw_df, pd.DataFrame):
        raise TypeError("raw_df must be a pandas DataFrame")

    if not isinstance(converted_df, pd.DataFrame):
        raise TypeError("converted_df must be a pandas DataFrame")

    original_df = raw_df.loc[converted_df.index].reset_index(drop=True)
    df = converted_df.reset_index(drop=True).copy()

    required_columns = [
        "seller_id",
        "seller_zip_code_prefix",
        "seller_city",
        "seller_state"
    ]

    missing_columns = [
        col for col in required_columns if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(f"Missing columns: {missing_columns}")

    reasons = [[] for _ in range(len(df))]

    def add_reason(mask, message):
        for position in range(len(df)):
            if bool(mask.iloc[position]):
                reasons[position].append(message)

    # 1. Required fields
    for column in required_columns:
        missing_mask = (
            df[column].isna()
            | df[column].astype("string").str.strip().eq("")
        )
        add_reason(missing_mask, f"{column} is missing")

    # 2. Seller ID format
    invalid_seller_id = ~original_df["seller_id"].astype(
        "string"
    ).str.strip().str.match(r"^[a-fA-F0-9]{32}$", na=False)

    add_reason(invalid_seller_id, "Invalid seller_id format")

    # 3. Duplicate seller IDs
    duplicate_seller_id = df["seller_id"].duplicated(keep=False)

    add_reason(duplicate_seller_id, "Duplicate seller_id")

    # 4. ZIP code format
    invalid_zip = ~original_df["seller_zip_code_prefix"].astype(
        "string"
    ).str.strip().str.match(r"^\d{5}$", na=False)

    add_reason(invalid_zip, "Invalid seller ZIP code")

    # 5. State format
    invalid_state = ~df["seller_state"].astype(
        "string"
    ).str.strip().str.match(r"^[A-Za-z]{2}$", na=False)

    add_reason(invalid_state, "Invalid seller state")

    # 6. City format
    invalid_city = (
        df["seller_city"].astype("string").str.strip().str.len() < 2
    )

    add_reason(invalid_city, "Invalid seller city")

    # 7. Split records
    rejected_mask = pd.Series(
        [bool(items) for items in reasons]
    )

    valid_df = df.loc[~rejected_mask.values].copy()
    rejected_df = df.loc[rejected_mask.values].copy()

    if not rejected_df.empty:
        rejected_df["rejection_reason"] = [
            "; ".join(reasons[index])
            for index in range(len(reasons))
            if reasons[index]
        ]

    summary = {
        "total_records": len(df),
        "valid_records": len(valid_df),
        "rejected_records": len(rejected_df),
        "duplicate_seller_ids": int(duplicate_seller_id.sum()),
        "invalid_seller_ids": int(invalid_seller_id.sum()),
        "invalid_zip_codes": int(invalid_zip.sum()),
        "invalid_states": int(invalid_state.sum()),
        "invalid_cities": int(invalid_city.sum())
    }

    logger.info(
        "Sellers validation completed | "
        f"Total: {summary['total_records']} | "
        f"Valid: {summary['valid_records']} | "
        f"Rejected: {summary['rejected_records']}"
    )

    return valid_df, rejected_df, summary
