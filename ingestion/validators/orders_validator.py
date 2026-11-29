
import pandas as pd

from ingestion.utils.logger import get_logger

logger = get_logger("orders_validator")


def validate_orders_dataset(raw_df, converted_df):
    """
    Validate Olist orders using required fields, statuses,
    timestamp parsing, and timestamp chronology.

    raw_df: Original DataFrame before cleaning/type conversion.
    converted_df: Cleaned and type-converted DataFrame.
    """

    if not isinstance(raw_df, pd.DataFrame):
        raise TypeError("raw_df must be a Pandas DataFrame")

    if not isinstance(converted_df, pd.DataFrame):
        raise TypeError("converted_df must be a Pandas DataFrame")

    if len(raw_df) == 0 or len(converted_df) == 0:
        raise ValueError("Input DataFrames cannot be empty")

    # Align original records with processed records.
    original_df = raw_df.loc[converted_df.index].reset_index(drop=True)
    df = converted_df.reset_index(drop=True).copy()

    reasons = [[] for _ in range(len(df))]

    def add_reason(mask, message):
        for position in range(len(df)):
            if bool(mask.iloc[position]):
                reasons[position].append(message)

    # 1. Required fields
    required_columns = [
        "order_id",
        "customer_id",
        "order_status",
        "order_purchase_timestamp"
    ]

    for column in required_columns:
        if column not in df.columns:
            raise ValueError(f"Required column missing: {column}")

        missing_mask = (
            df[column].isna() |
            df[column].astype("string").str.strip().eq("").fillna(False)
        )

        add_reason(
            missing_mask,
            f"{column}: required value missing"
        )

    # 2. Valid order statuses
    valid_statuses = {
        "delivered",
        "shipped",
        "canceled",
        "unavailable",
        "invoiced",
        "processing",
        "created",
        "approved"
    }

    status_values = (
        df["order_status"]
        .astype("string")
        .str.strip()
        .str.lower()
    )

    invalid_status_mask = ~status_values.isin(valid_statuses)

    add_reason(
        invalid_status_mask,
        "order_status: invalid status"
    )

    # 3. Timestamp parsing checks
    timestamp_columns = [
        "order_purchase_timestamp",
        "order_approved_at",
        "order_delivered_carrier_date",
        "order_delivered_customer_date",
        "order_estimated_delivery_date"
    ]

    for column in timestamp_columns:

        if column not in df.columns:
            raise ValueError(f"Timestamp column missing: {column}")

        original_values = (
            original_df[column]
            .astype("string")
            .str.strip()
        )

        # Empty original values are allowed for optional timestamps.
        non_empty_original = (
            original_values.notna() &
            original_values.ne("")
        )

        invalid_timestamp_mask = (
            non_empty_original &
            df[column].isna()
        )

        add_reason(
            invalid_timestamp_mask,
            f"{column}: invalid timestamp format"
        )

    # 4. Timestamp chronology
    chronology_rules = [
        (
            "order_purchase_timestamp",
            "order_approved_at"
        ),
        (
            "order_approved_at",
            "order_delivered_carrier_date"
        ),
        (
            "order_delivered_carrier_date",
            "order_delivered_customer_date"
        )
    ]

    for earlier, later in chronology_rules:

        invalid_order_mask = (
            df[earlier].notna() &
            df[later].notna() &
            (df[later] < df[earlier])
        )

        add_reason(
            invalid_order_mask,
            f"{later}: earlier than {earlier}"
        )

    # 5. Split valid and rejected records
    rejected_positions = [
        i for i, row_reasons in enumerate(reasons)
        if row_reasons
    ]

    valid_positions = [
        i for i, row_reasons in enumerate(reasons)
        if not row_reasons
    ]

    valid_df = df.iloc[valid_positions].copy()
    rejected_df = df.iloc[rejected_positions].copy()

    if not rejected_df.empty:
        rejected_df["rejection_reason"] = [
            "; ".join(reasons[i])
            for i in rejected_positions
        ]

    summary = {
        "total_records": len(df),
        "valid_records": len(valid_df),
        "rejected_records": len(rejected_df),
        "passed": len(rejected_df) == 0
    }

    logger.info(
        f"Orders validation completed | "
        f"Total: {summary['total_records']} | "
        f"Valid: {summary['valid_records']} | "
        f"Rejected: {summary['rejected_records']}"
    )

    return valid_df, rejected_df, summary
