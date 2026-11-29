
import pandas as pd


def convert_column_types(df, schema):
    """
    Convert DataFrame columns according to a supplied schema.

    Supported types:
        string
        integer
        float
        datetime

    Invalid conversions become missing values.
    Original DataFrame remains unchanged.
    """

    if not isinstance(df, pd.DataFrame):
        raise TypeError("Input must be a Pandas DataFrame")

    converted_df = df.copy()

    conversion_report = {}

    for column, target_type in schema.items():

        if column not in converted_df.columns:
            raise ValueError(
                f"Column not found: {column}"
            )

        original_values = converted_df[column].copy()

        if target_type == "string":

            converted_df[column] = (
                converted_df[column].astype("string")
            )

        elif target_type == "integer":

            converted_df[column] = pd.to_numeric(
                original_values,
                errors="coerce"
            ).astype("Int64")

        elif target_type == "float":

            converted_df[column] = pd.to_numeric(
                original_values,
                errors="coerce"
            ).astype("Float64")

        elif target_type == "datetime":

            converted_df[column] = pd.to_datetime(
                original_values,
                errors="coerce"
            )

        else:
            raise ValueError(
                f"Unsupported target type: {target_type}"
            )

        failed_count = int(
            original_values.notna().sum()
            - converted_df[column].notna().sum()
        )

        conversion_report[column] = {
            "target_type": target_type,
            "failed_conversions": failed_count
        }

    return converted_df, conversion_report
