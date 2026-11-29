
from pathlib import Path
import json

import pandas as pd


def read_json_file(file_path, lines=False):
    """
    Read JSON or NDJSON files into a Pandas DataFrame.

    Parameters:
        file_path: JSON file location.
        lines: True for newline-delimited JSON.

    Returns:
        pandas.DataFrame
    """

    file_path = Path(file_path)

    if not file_path.exists():
        raise FileNotFoundError(
            f"JSON file not found: {file_path}"
        )

    if not file_path.is_file():
        raise ValueError(
            f"Path is not a file: {file_path}"
        )

    if file_path.suffix.lower() not in [".json", ".ndjson"]:
        raise ValueError(
            "Expected .json or .ndjson file"
        )

    if file_path.stat().st_size == 0:
        raise ValueError(
            "JSON file is empty"
        )

    try:
        df = pd.read_json(
            file_path,
            lines=lines,
            dtype=False
        )

        if df.empty:
            raise ValueError(
                "JSON file contains no records"
            )

        return df

    except (ValueError, json.JSONDecodeError) as error:
        raise ValueError(
            f"Unable to parse JSON file: {file_path}. "
            f"Details: {error}"
        ) from error


if __name__ == "__main__":

    print("JSON reader module is ready.")
