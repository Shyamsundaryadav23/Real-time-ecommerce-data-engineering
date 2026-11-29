
import pandas as pd

from ingestion.utils.logger import get_logger

logger = get_logger("products_validator")


def validate_products_dataset(
    raw_df,
    converted_df,
    category_df
):
    if not isinstance(raw_df, pd.DataFrame):
        raise TypeError("raw_df must be a pandas DataFrame")

    if not isinstance(converted_df, pd.DataFrame):
        raise TypeError("converted_df must be a pandas DataFrame")

    if not isinstance(category_df, pd.DataFrame):
        raise TypeError("category_df must be a pandas DataFrame")

    required_columns = [
        "product_id",
        "product_category_name",
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in converted_df.columns
    ]

    if missing_columns:
        raise ValueError(f"Missing product columns: {missing_columns}")

    if "product_category_name" not in category_df.columns:
        raise ValueError(
            "Category translation DataFrame must contain "
            "product_category_name"
        )

    original_df = raw_df.loc[converted_df.index].reset_index(drop=True)
    df = converted_df.reset_index(drop=True).copy()

    reasons = [[] for _ in range(len(df))]
    review_reasons = [[] for _ in range(len(df))]

    def add_reason(mask, message):
        for position in range(len(df)):
            if bool(mask.iloc[position]):
                reasons[position].append(message)

    def add_review(mask, message):
        for position in range(len(df)):
            if bool(mask.iloc[position]):
                review_reasons[position].append(message)

    # 1. Required product ID
    missing_product_id = (
        df["product_id"].isna()
        | df["product_id"].astype("string").str.strip().eq("")
    )

    add_reason(missing_product_id, "product_id is missing")

    # 2. Product ID format
    product_id_pattern = r"^[a-fA-F0-9]{32}$"

    invalid_product_id = ~original_df["product_id"].astype(
        "string"
    ).str.strip().str.match(product_id_pattern, na=False)

    add_reason(invalid_product_id, "Invalid product_id format")

    # 3. Duplicate product IDs
    duplicate_product_id = df["product_id"].duplicated(keep=False)

    add_reason(duplicate_product_id, "Duplicate product_id")

    # 4. Numeric conversion validation
    numeric_columns = [
        "product_name_lenght",
        "product_description_lenght",
        "product_photos_qty",
        "product_weight_g",
        "product_length_cm",
        "product_height_cm",
        "product_width_cm"
    ]

    for column in numeric_columns:
        invalid_numeric = (
            original_df[column].notna()
            & original_df[column].astype("string").str.strip().ne("")
            & df[column].isna()
        )

        add_reason(
            invalid_numeric,
            f"{column} contains an invalid numeric value"
        )

    # 5. Numeric range validation
    range_rules = {
        "product_name_lenght": 0,
        "product_description_lenght": 0,
        "product_photos_qty": 0,
        "product_weight_g": 0,
        "product_length_cm": 0,
        "product_height_cm": 0,
        "product_width_cm": 0
    }

    for column, minimum in range_rules.items():
        invalid_range = (
            df[column].notna()
            & (df[column] < minimum)
        )

        add_reason(
            invalid_range,
            f"{column} must be >= {minimum}"
        )

    # 6. Category reference matching
    valid_categories = set(
        category_df["product_category_name"]
        .dropna()
        .astype("string")
        .str.strip()
    )

    product_categories = (
        df["product_category_name"]
        .astype("string")
        .str.strip()
    )

    missing_category = (
        product_categories.isna()
        | product_categories.eq("")
    )

    unmatched_category = (
        ~missing_category
        & ~product_categories.isin(valid_categories)
    )

    add_review(
        missing_category,
        "Product category is missing"
    )

    add_review(
        unmatched_category,
        "Product category not found in translation reference"
    )

    # 7. Create valid and rejected DataFrames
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

    # 8. Attach category review information to valid records
    valid_positions = [
        index for index in range(len(df))
        if not reasons[index]
    ]

    valid_review_reasons = [
        "; ".join(review_reasons[index])
        if review_reasons[index]
        else "none"
        for index in valid_positions
    ]

    valid_df["category_review_status"] = [
        "REVIEW" if reason != "none" else "PASS"
        for reason in valid_review_reasons
    ]

    valid_df["category_review_reason"] = valid_review_reasons

    # 9. Summary
    summary = {
        "total_records": len(df),
        "valid_records": len(valid_df),
        "rejected_records": len(rejected_df),
        "duplicate_product_ids": int(duplicate_product_id.sum()),
        "invalid_product_ids": int(invalid_product_id.sum()),
        "missing_categories": int(missing_category.sum()),
        "unmatched_categories": int(unmatched_category.sum()),
        "category_review_records": int(
            (missing_category | unmatched_category).sum()
        )
    }

    logger.info(
        "Products validation completed | "
        f"Total: {summary['total_records']} | "
        f"Valid: {summary['valid_records']} | "
        f"Rejected: {summary['rejected_records']} | "
        f"Category review: {summary['category_review_records']}"
    )

    return valid_df, rejected_df, summary
