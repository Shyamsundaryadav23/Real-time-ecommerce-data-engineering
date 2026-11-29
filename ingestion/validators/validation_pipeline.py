
from ingestion.validators.data_validator import (
    validate_dataframe,
    validate_numeric_ranges,
    validate_foreign_key,
    validate_timestamp_order
)


def run_quality_checks(
    df,
    required_columns=None,
    unique_columns=None,
    range_rules=None,
    foreign_key_rules=None,
    timestamp_rules=None
):
    """
    Execute multiple data quality checks.

    Returns a consolidated validation report.
    """

    results = []

    # 1. Required columns, nulls and uniqueness
    base_report = validate_dataframe(
        df,
        required_columns=required_columns,
        unique_columns=unique_columns
    )

    results.extend(base_report["results"])

    # 2. Numeric range validation
    if range_rules:
        results.append(
            validate_numeric_ranges(
                df,
                range_rules
            )
        )

    # 3. Foreign key validation
    if foreign_key_rules:

        for rule in foreign_key_rules:

            results.append(
                validate_foreign_key(
                    child_df=df,
                    parent_df=rule["parent_df"],
                    child_column=rule["child_column"],
                    parent_column=rule["parent_column"]
                )
            )

    # 4. Timestamp chronology
    if timestamp_rules:

        for rule in timestamp_rules:

            results.append(
                validate_timestamp_order(
                    df,
                    earlier_column=rule["earlier_column"],
                    later_column=rule["later_column"]
                )
            )

    total_checks = len(results)

    failed_checks = sum(
        not result["passed"]
        for result in results
    )

    return {
        "overall_passed": failed_checks == 0,
        "total_checks": total_checks,
        "passed_checks": total_checks - failed_checks,
        "failed_checks": failed_checks,
        "results": results
    }
