
import numpy as np
import pandas as pd

from ingestion.utils.logger import get_logger
from ingestion.utils.rejection_handler import save_rejected_records

logger = get_logger("quality_processor")


def process_numeric_quality(
    df,
    dataset_name,
    range_rules,
    source_file=None,
    output_dir=None
):
    """
    Split a DataFrame into valid and rejected records
    using numeric range rules.
    
    Rule example:
    {
        "amount": {"min": 0, "max": 100000},
        "review_score": {"min": 1, "max": 5}
    }
    """

    if not isinstance(df, pd.DataFrame):
        raise TypeError("Input must be a Pandas DataFrame")

    if df.empty:
        raise ValueError("Input DataFrame is empty")

    if not range_rules:
        raise ValueError("At least one numeric range rule is required")

    working_df = df.copy().reset_index(drop=True)

    # Each row can have multiple rejection reasons.
    row_reasons = [[] for _ in range(len(working_df))]

    for column, rule in range_rules.items():

        if column not in working_df.columns:
            raise ValueError(f"Column not found: {column}")

        if not isinstance(rule, dict):
            raise ValueError(f"Invalid rule for column: {column}")

        minimum = rule.get("min")
        maximum = rule.get("max")
        allow_null = rule.get("allow_null", False)

        if minimum is None and maximum is None:
            raise ValueError(
                f"Rule for {column} must define min or max"
            )

        numeric_values = pd.to_numeric(
            working_df[column],
            errors="coerce"
        )

        invalid_mask = pd.Series(
            False, index=working_df.index
        )

        # Missing or non-numeric values
        if not allow_null:
            missing_mask = numeric_values.isna()
            invalid_mask |= missing_mask

            for position in np.flatnonzero(missing_mask.to_numpy()):
                row_reasons[position].append(
                    f"{column}: missing or non-numeric value"
                )

        # Minimum value check
        if minimum is not None:
            below_minimum = (
                numeric_values.notna() &
                (numeric_values < minimum)
            )
            invalid_mask |= below_minimum

            for position in np.flatnonzero(below_minimum.to_numpy()):
                row_reasons[position].append(
                    f"{column}: below minimum {minimum}"
                )

        # Maximum value check
        if maximum is not None:
            above_maximum = (
                numeric_values.notna() &
                (numeric_values > maximum)
            )
            invalid_mask |= above_maximum

            for position in np.flatnonzero(above_maximum.to_numpy()):
                row_reasons[position].append(
                    f"{column}: above maximum {maximum}"
                )

        logger.info(
            f"Validated {column} | "
            f"Invalid rows: {int(invalid_mask.sum())}"
        )

    rejected_positions = [
        i for i, reasons in enumerate(row_reasons) if reasons
    ]

    valid_positions = [
        i for i, reasons in enumerate(row_reasons) if not reasons
    ]

    valid_df = working_df.iloc[valid_positions].copy()
    rejected_df = working_df.iloc[rejected_positions].copy()

    if not rejected_df.empty:
        rejected_df["rejection_reason"] = [
            "; ".join(row_reasons[i])
            for i in rejected_positions
        ]

        rejection_file = save_rejected_records(
            df=rejected_df,
            dataset_name=dataset_name,
            rejection_reason="Numeric quality validation failed",
            source_file=source_file,
            output_dir=output_dir
        )
    else:
        rejection_file = None
        logger.info(f"No rejected records for {dataset_name}")

    logger.info(
        f"Quality processing completed | "
        f"Dataset: {dataset_name} | "
        f"Valid: {len(valid_df)} | "
        f"Rejected: {len(rejected_df)}"
    )

    return valid_df, rejected_df, rejection_file
