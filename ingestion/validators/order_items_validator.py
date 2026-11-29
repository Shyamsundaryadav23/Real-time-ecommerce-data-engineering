
import pandas as pd

from ingestion.utils.logger import get_logger

logger = get_logger("order_items_validator")


def validate_order_items_dataset(
    raw_df,
    converted_df,
    orders_df,
    products_df,
    sellers_df
):
    if not isinstance(raw_df, pd.DataFrame):
        raise TypeError("raw_df must be a Pandas DataFrame")

    if not isinstance(converted_df, pd.DataFrame):
        raise TypeError("converted_df must be a Pandas DataFrame")

    if raw_df.empty or converted_df.empty:
        raise ValueError("Input DataFrames cannot be empty")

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
        "order_item_id",
        "product_id",
        "seller_id",
        "shipping_limit_date",
        "price",
        "freight_value"
    ]

    for column in required_columns:
        if column not in df.columns:
            raise ValueError(f"Required column missing: {column}")

        missing_mask = (
            df[column].isna()
            | df[column].astype("string").str.strip().eq("").fillna(False)
        )

        add_reason(
            missing_mask,
            f"{column}: required value missing"
        )

    # 2. Numeric conversion validation
    numeric_columns = [
        "order_item_id",
        "price",
        "freight_value"
    ]

    for column in numeric_columns:
        original_values = (
            original_df[column].astype("string").str.strip()
        )

        non_empty_original = (
            original_values.notna()
            & original_values.ne("")
        )

        invalid_numeric = (
            non_empty_original
            & df[column].isna()
        )

        add_reason(
            invalid_numeric,
            f"{column}: invalid numeric value"
        )

    # 3. Timestamp conversion validation
    original_dates = (
        original_df["shipping_limit_date"]
        .astype("string")
        .str.strip()
    )

    non_empty_dates = (
        original_dates.notna()
        & original_dates.ne("")
    )

    invalid_dates = (
        non_empty_dates
        & df["shipping_limit_date"].isna()
    )

    add_reason(
        invalid_dates,
        "shipping_limit_date: invalid timestamp"
    )

    # 4. Order item ID must be positive
    invalid_item_id = (
        df["order_item_id"].notna()
        & (df["order_item_id"] < 1)
    )

    add_reason(
        invalid_item_id,
        "order_item_id: must be at least 1"
    )

    # 5. Price must be positive
    invalid_price = (
        df["price"].notna()
        & (df["price"] <= 0)
    )

    add_reason(
        invalid_price,
        "price: must be greater than 0"
    )

    # 6. Freight must be non-negative
    invalid_freight = (
        df["freight_value"].notna()
        & (df["freight_value"] < 0)
    )

    add_reason(
        invalid_freight,
        "freight_value: cannot be negative"
    )

    # 7. Foreign key validation
    reference_rules = [
        ("order_id", orders_df, "order_id", "order_id"),
        ("product_id", products_df, "product_id", "product_id"),
        ("seller_id", sellers_df, "seller_id", "seller_id")
    ]

    for child_column, parent_df, parent_column, label in reference_rules:

        if child_column not in df.columns:
            raise ValueError(f"Child column missing: {child_column}")

        if parent_column not in parent_df.columns:
            raise ValueError(f"Parent column missing: {parent_column}")

        parent_values = set(
            parent_df[parent_column]
            .dropna()
            .astype("string")
            .str.strip()
        )

        child_values = (
            df[child_column]
            .astype("string")
            .str.strip()
        )

        unmatched_mask = (
            df[child_column].notna()
            & ~child_values.isin(parent_values)
        )

        add_reason(
            unmatched_mask,
            f"{label}: reference not found"
        )

    # 8. Separate valid and rejected records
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
        f"Order items validation completed | "
        f"Total: {summary['total_records']} | "
        f"Valid: {summary['valid_records']} | "
        f"Rejected: {summary['rejected_records']}"
    )

    return valid_df, rejected_df, summary
