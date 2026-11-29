
from pathlib import Path

import pandas as pd


def read_csv_file(
    file_path,
    encoding="utf-8-sig",
    preserve_raw=True
):
    """
    Read a CSV file into a Pandas DataFrame.

    Parameters:
        file_path: Path of the CSV file.
        encoding: File encoding.
        preserve_raw: Read all columns as strings when True.

    Returns:
        pandas.DataFrame
    """

    file_path = Path(file_path)

    # 1. Check whether the file exists
    if not file_path.exists():
        raise FileNotFoundError(
            f"CSV file not found: {file_path}"
        )

    # 2. Check whether the path points to a file
    if not file_path.is_file():
        raise ValueError(
            f"Provided path is not a file: {file_path}"
        )

    # 3. Check file extension
    if file_path.suffix.lower() != ".csv":
        raise ValueError(
            f"Expected a CSV file, received: {file_path.suffix}"
        )

    # 4. Check whether the file is empty
    if file_path.stat().st_size == 0:
        raise ValueError(
            f"CSV file is empty: {file_path}"
        )

    try:
        # 5. Read CSV
        if preserve_raw:
            dataframe = pd.read_csv(
                file_path,
                encoding=encoding,
                dtype="string",
                keep_default_na=False,
                low_memory=False
            )
        else:
            dataframe = pd.read_csv(
                file_path,
                encoding=encoding,
                low_memory=False
            )

        # 6. Check whether the CSV contains columns
        if len(dataframe.columns) == 0:
            raise ValueError(
                f"CSV file contains no columns: {file_path}"
            )

        return dataframe

    except UnicodeDecodeError as error:
        raise ValueError(
            f"Unable to decode CSV file: {file_path}. "
            "Check its encoding."
        ) from error

    except pd.errors.EmptyDataError as error:
        raise ValueError(
            f"CSV file contains no readable data: {file_path}"
        ) from error

    except pd.errors.ParserError as error:
        raise ValueError(
            f"CSV parsing failed: {file_path}. "
            "Check the file structure."
        ) from error
