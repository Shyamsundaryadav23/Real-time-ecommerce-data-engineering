
import pandas as pd

from ingestion.utils.logger import get_logger

logger = get_logger("category_translation_validator")


def validate_category_translation_dataset(raw_df, converted_df):

    df = converted_df.copy()

    required_columns = [
        "product_category_name",
        "product_category_name_english"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(f"Missing columns: {missing_columns}")

    reasons = pd.Series("", index=df.index, dtype="string")

    for column in required_columns:

        missing = (
            df[column].isna()
            | df[column].astype("string").str.strip().eq("")
        )

        reasons.loc[missing] += (
            column + " is missing; "
        )

    duplicate_source = df[
        "product_category_name"
    ].duplicated(keep=False)

    reasons.loc[duplicate_source] += (
        "Duplicate source category; "
    )

    duplicate_translation = df[
        "product_category_name_english"
    ].duplicated(keep=False)

    reasons.loc[duplicate_translation] += (
        "Duplicate English translation; "
    )

    rejected_mask = reasons.ne("")

    valid_df = df.loc[~rejected_mask].copy()
    rejected_df = df.loc[rejected_mask].copy()

    if not rejected_df.empty:
        rejected_df["rejection_reason"] = reasons.loc[
            rejected_mask
        ]

    summary = {
        "total_records": len(df),
        "valid_records": len(valid_df),
        "rejected_records": len(rejected_df),
        "duplicate_source_categories": int(
            duplicate_source.sum()
        ),
        "duplicate_english_translations": int(
            duplicate_translation.sum()
        ),
        "missing_source_categories": int(
            df["product_category_name"].isna().sum()
        ),
        "missing_english_translations": int(
            df["product_category_name_english"].isna().sum()
        )
    }

    logger.info(
        "Category translation validation completed | "
        f"Total: {len(df)} | "
        f"Valid: {len(valid_df)} | "
        f"Rejected: {len(rejected_df)}"
    )

    return valid_df, rejected_df, summary
