
import pandas as pd

from ingestion.utils.logger import get_logger

logger = get_logger("reviews_validator")


def validate_reviews_dataset(raw_df, converted_df, orders_df):

    if not isinstance(raw_df, pd.DataFrame):
        raise TypeError("raw_df must be a pandas DataFrame")

    if not isinstance(converted_df, pd.DataFrame):
        raise TypeError("converted_df must be a pandas DataFrame")

    if not isinstance(orders_df, pd.DataFrame):
        raise TypeError("orders_df must be a pandas DataFrame")

    required_columns = [
        "review_id",
        "order_id",
        "review_score",
        "review_creation_date",
        "review_answer_timestamp"
    ]

    missing_columns = [
        col for col in required_columns if col not in converted_df.columns
    ]

    if missing_columns:
        raise ValueError(f"Missing review columns: {missing_columns}")

    original_df = raw_df.loc[converted_df.index].reset_index(drop=True)
    df = converted_df.reset_index(drop=True).copy()

    reasons = [[] for _ in range(len(df))]
    review_flags = [[] for _ in range(len(df))]

    def add_reason(mask, message):
        for position in range(len(df)):
            if bool(mask.iloc[position]):
                reasons[position].append(message)

    def add_flag(mask, message):
        for position in range(len(df)):
            if bool(mask.iloc[position]):
                review_flags[position].append(message)

    # 1. Required field validation
    for column in [
        "review_id",
        "order_id",
        "review_score",
        "review_creation_date"
    ]:
        missing_mask = (
            df[column].isna()
            | df[column].astype("string").str.strip().eq("")
        )

        add_reason(missing_mask, f"{column} is missing")

    # 2. Review ID format
    invalid_review_id = ~original_df["review_id"].astype(
        "string"
    ).str.strip().str.match(r"^[a-fA-F0-9]{32}$", na=False)

    add_reason(invalid_review_id, "Invalid review_id format")

    # 3. Review score validation
    invalid_score = (
        df["review_score"].notna()
        & ~df["review_score"].isin([1, 2, 3, 4, 5])
    )

    add_reason(invalid_score, "review_score must be between 1 and 5")

    # 4. Numeric conversion failure
    invalid_score_conversion = (
        original_df["review_score"].notna()
        & original_df["review_score"].astype("string").str.strip().ne("")
        & df["review_score"].isna()
    )

    add_reason(
        invalid_score_conversion,
        "Invalid review_score numeric value"
    )

    # 5. Duplicate review IDs: flag, do not reject
    duplicate_review_id = df["review_id"].duplicated(keep=False)

    add_flag(
        duplicate_review_id,
        "Repeated review_id - investigate"
    )

    # 6. Order foreign-key validation
    valid_order_ids = set(
        orders_df["order_id"]
        .dropna()
        .astype("string")
        .str.strip()
    )

    unmatched_order = ~df["order_id"].astype(
        "string"
    ).str.strip().isin(valid_order_ids)

    add_reason(
        unmatched_order,
        "order_id not found in orders dataset"
    )

    # 7. Timestamp conversion failures
    for column in [
        "review_creation_date",
        "review_answer_timestamp"
    ]:
        invalid_timestamp = (
            original_df[column].notna()
            & original_df[column].astype("string").str.strip().ne("")
            & df[column].isna()
        )

        add_reason(
            invalid_timestamp,
            f"Invalid {column} timestamp"
        )

    # 8. Chronology check
    invalid_chronology = (
        df["review_creation_date"].notna()
        & df["review_answer_timestamp"].notna()
        & (
            df["review_answer_timestamp"]
            < df["review_creation_date"]
        )
    )

    add_flag(
        invalid_chronology,
        "Review answer timestamp precedes creation timestamp"
    )

    # 9. Split valid and rejected records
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

    valid_positions = [
        index for index in range(len(df))
        if not reasons[index]
    ]

    valid_df["review_quality_flag"] = [
        "; ".join(review_flags[index])
        if review_flags[index]
        else "PASS"
        for index in valid_positions
    ]

    summary = {
        "total_records": len(df),
        "valid_records": len(valid_df),
        "rejected_records": len(rejected_df),
        "repeated_review_id_records": int(duplicate_review_id.sum()),
        "unmatched_order_records": int(unmatched_order.sum()),
        "invalid_review_scores": int(
            (invalid_score | invalid_score_conversion).sum()
        ),
        "chronology_warning_records": int(invalid_chronology.sum())
    }

    logger.info(
        "Reviews validation completed | "
        f"Total: {summary['total_records']} | "
        f"Valid: {summary['valid_records']} | "
        f"Rejected: {summary['rejected_records']}"
    )

    return valid_df, rejected_df, summary
