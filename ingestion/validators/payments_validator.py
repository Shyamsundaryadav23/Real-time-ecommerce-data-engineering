
import pandas as pd

from ingestion.utils.logger import get_logger

logger = get_logger("payments_validator")

VALID_PAYMENT_TYPES = {
    "credit_card",
    "debit_card",
    "voucher",
    "boleto",
    "not_defined"
}


def validate_payments_dataset(raw_df, converted_df):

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

    # 1. Required field validation
    required_columns = [
        "order_id",
        "payment_sequential",
        "payment_type",
        "payment_installments",
        "payment_value"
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

    # 2. Payment type validation
    payment_types = (
        df["payment_type"]
        .astype("string")
        .str.strip()
        .str.lower()
    )

    invalid_type_mask = ~payment_types.isin(VALID_PAYMENT_TYPES)

    add_reason(
        invalid_type_mask,
        "payment_type: invalid payment type"
    )

    # 3. Numeric conversion validation
    numeric_columns = [
        "payment_sequential",
        "payment_installments",
        "payment_value"
    ]

    for column in numeric_columns:

        original_values = (
            original_df[column]
            .astype("string")
            .str.strip()
        )

        non_empty_original = (
            original_values.notna()
            & original_values.ne("")
        )

        invalid_numeric_mask = (
            non_empty_original
            & df[column].isna()
        )

        add_reason(
            invalid_numeric_mask,
            f"{column}: invalid numeric value"
        )

    # 4. Positive payment sequential
    invalid_sequential = (
        df["payment_sequential"].notna()
        & (df["payment_sequential"] < 1)
    )

    add_reason(
        invalid_sequential,
        "payment_sequential: must be at least 1"
    )

    # 5. Positive installments
    invalid_installments = (
        df["payment_installments"].notna()
        & (df["payment_installments"] < 1)
    )

    add_reason(
        invalid_installments,
        "payment_installments: must be at least 1"
    )

    # 6. Non-negative payment value
    invalid_payment_value = (
        df["payment_value"].notna()
        & (df["payment_value"] < 0)
    )

    add_reason(
        invalid_payment_value,
        "payment_value: cannot be negative"
    )

    # Split valid and rejected records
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
        f"Payments validation completed | "
        f"Total: {summary['total_records']} | "
        f"Valid: {summary['valid_records']} | "
        f"Rejected: {summary['rejected_records']}"
    )

    return valid_df, rejected_df, summary
