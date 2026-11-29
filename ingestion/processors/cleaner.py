
import pandas as pd


def clean_dataframe(df):
    """
    Perform basic, reusable data cleaning.

    Returns:
        cleaned_df: Cleaned records.
        duplicate_df: Exact duplicate records.
        cleaning_report: Summary of cleaning operations.
    """

    if not isinstance(df, pd.DataFrame):
        raise TypeError("Input must be a Pandas DataFrame")

    if df.empty:
        raise ValueError("Input DataFrame is empty")

    original_rows = len(df)

    # Work on a copy; never modify the input
    cleaned_df = df.copy()

    # 1. Standardize column names
    cleaned_df.columns = (
        cleaned_df.columns
        .str.strip()
        .str.lower()
        .str.replace(" ", "_", regex=False)
    )

    # 2. Trim whitespace from string values
    for column in cleaned_df.select_dtypes(
        include=["object", "string"]
    ).columns:

        cleaned_df[column] = cleaned_df[column].str.strip()

    # 3. Convert blank strings into missing values
    cleaned_df = cleaned_df.replace(
        r"^\s*$",
        pd.NA,
        regex=True
    )

    # 4. Identify exact duplicate rows
    duplicate_mask = cleaned_df.duplicated(
        keep="first"
    )

    duplicate_df = cleaned_df.loc[
        duplicate_mask
    ].copy()

    # 5. Keep first occurrence of exact duplicate rows
    cleaned_df = cleaned_df.drop_duplicates(
        keep="first"
    )

    # 6. Create cleaning report
    cleaning_report = {
        "original_rows": original_rows,
        "cleaned_rows": len(cleaned_df),
        "duplicate_rows": len(duplicate_df),
        "removed_rows": original_rows - len(cleaned_df),
        "missing_values_after_cleaning": int(
            cleaned_df.isna().sum().sum()
        )
    }

    return cleaned_df, duplicate_df, cleaning_report
