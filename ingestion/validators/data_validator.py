
import pandas as pd


def validate_required_columns(df, required_columns):
    """Check whether all required columns exist."""

    missing_columns = [
        column
        for column in required_columns
        if column not in df.columns
    ]

    return {
        "check": "required_columns",
        "passed": len(missing_columns) == 0,
        "missing_columns": missing_columns
    }


def validate_nulls(df, required_columns):
    """Find missing values in required columns."""

    null_counts = {}

    for column in required_columns:

        if column not in df.columns:
            raise ValueError(
                f"Column not found: {column}"
            )

        count = int(df[column].isna().sum())

        if count > 0:
            null_counts[column] = count

    return {
        "check": "null_validation",
        "passed": len(null_counts) == 0,
        "null_counts": null_counts
    }


def validate_unique(df, unique_columns):
    """Check whether specified columns contain duplicates."""

    duplicate_counts = {}

    for column in unique_columns:

        if column not in df.columns:
            raise ValueError(
                f"Column not found: {column}"
            )

        count = int(
            df[column].duplicated(keep=False).sum()
        )

        if count > 0:
            duplicate_counts[column] = count

    return {
        "check": "unique_validation",
        "passed": len(duplicate_counts) == 0,
        "duplicate_counts": duplicate_counts
    }


def validate_dataframe(
    df,
    required_columns=None,
    unique_columns=None
):
    """Run the available data quality checks."""

    if not isinstance(df, pd.DataFrame):
        raise TypeError(
            "Input must be a Pandas DataFrame"
        )

    if df.empty:
        raise ValueError(
            "Cannot validate an empty DataFrame"
        )

    required_columns = required_columns or []
    unique_columns = unique_columns or []

    results = []

    # Required column validation
    if required_columns:

        results.append(
            validate_required_columns(
                df,
                required_columns
            )
        )

    # Run null validation only when required columns exist
    if required_columns:

        existing_required = [
            column
            for column in required_columns
            if column in df.columns
        ]

        if existing_required:
            results.append(
                validate_nulls(
                    df,
                    existing_required
                )
            )

    # Unique column validation
    if unique_columns:

        existing_unique = [
            column
            for column in unique_columns
            if column in df.columns
        ]

        if existing_unique:
            results.append(
                validate_unique(
                    df,
                    existing_unique
                )
            )

    return {
        "overall_passed": all(
            result["passed"] for result in results
        ),
        "total_checks": len(results),
        "failed_checks": sum(
            not result["passed"] for result in results
        ),
        "results": results
    }


def validate_numeric_ranges(df, range_rules):
    """
    Validate numeric columns against minimum and maximum values.

    Example:
    {
        "review_score": {"min": 1, "max": 5},
        "payment_installments": {"min": 1},
        "price": {"min": 0}
    }
    """

    violations = {}

    for column, limits in range_rules.items():

        if column not in df.columns:
            raise ValueError(
                f"Column not found: {column}"
            )

        values = pd.to_numeric(
            df[column],
            errors="coerce"
        )

        invalid_mask = values.isna()

        if "min" in limits:
            invalid_mask |= values < limits["min"]

        if "max" in limits:
            invalid_mask |= values > limits["max"]

        invalid_count = int(invalid_mask.sum())

        if invalid_count > 0:
            violations[column] = {
                "invalid_count": invalid_count,
                "minimum_allowed": limits.get("min"),
                "maximum_allowed": limits.get("max")
            }

    return {
        "check": "numeric_range_validation",
        "passed": len(violations) == 0,
        "violations": violations
    }



def validate_foreign_key(
    child_df,
    parent_df,
    child_column,
    parent_column
):
    """
    Check whether child-table keys exist
    in the parent table.
    """

    if child_column not in child_df.columns:
        raise ValueError(
            f"Child column not found: {child_column}"
        )

    if parent_column not in parent_df.columns:
        raise ValueError(
            f"Parent column not found: {parent_column}"
        )

    # Ignore null values here.
    # Null validation is handled separately.
    child_values = set(
        child_df[child_column].dropna()
    )

    parent_values = set(
        parent_df[parent_column].dropna()
    )

    unmatched_values = child_values - parent_values

    unmatched_mask = (
        child_df[child_column].notna()
        & ~child_df[child_column].isin(parent_values)
    )

    unmatched_rows = child_df.loc[
        unmatched_mask
    ].copy()

    return {
        "check": "foreign_key_validation",
        "passed": len(unmatched_rows) == 0,
        "child_column": child_column,
        "parent_column": parent_column,
        "unmatched_distinct_values": len(
            unmatched_values
        ),
        "unmatched_rows": len(unmatched_rows),
        "unmatched_records": unmatched_rows
    }


def validate_timestamp_order(
    df,
    earlier_column,
    later_column
):
    """
    Check whether later_column occurs before earlier_column.

    Null timestamps are excluded because they may be
    legitimate for orders that have not reached that stage.
    """

    if earlier_column not in df.columns:
        raise ValueError(
            f"Column not found: {earlier_column}"
        )

    if later_column not in df.columns:
        raise ValueError(
            f"Column not found: {later_column}"
        )

    earlier = pd.to_datetime(
        df[earlier_column],
        errors="coerce"
    )

    later = pd.to_datetime(
        df[later_column],
        errors="coerce"
    )

    comparable = earlier.notna() & later.notna()

    invalid_mask = (
        comparable
        & (later < earlier)
    )

    invalid_records = df.loc[
        invalid_mask
    ].copy()

    return {
        "check": "timestamp_chronology",
        "passed": len(invalid_records) == 0,
        "earlier_column": earlier_column,
        "later_column": later_column,
        "invalid_rows": len(invalid_records),
        "invalid_records": invalid_records
    }
