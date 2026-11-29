
from ingestion.processors.cleaner import clean_dataframe
from ingestion.processors.type_converter import convert_column_types


def process_dataframe(df, schema=None):
    """
    Run the basic data processing pipeline.

    Steps:
        1. Clean column names and values.
        2. Identify exact duplicate records.
        3. Convert selected column types.

    Returns:
        processed_df
        duplicate_df
        processing_report
    """

    # Step 1: Basic cleaning
    cleaned_df, duplicate_df, cleaning_report = (
        clean_dataframe(df)
    )

    # Step 2: Type conversion
    if schema:

        processed_df, conversion_report = (
            convert_column_types(
                cleaned_df,
                schema
            )
        )

    else:
        processed_df = cleaned_df.copy()
        conversion_report = {}

    # Step 3: Combine reports
    processing_report = {
        "cleaning": cleaning_report,
        "type_conversion": conversion_report
    }

    return (
        processed_df,
        duplicate_df,
        processing_report
    )
