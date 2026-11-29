
from pathlib import Path

from ingestion.readers.csv_reader import read_csv_file
from ingestion.readers.json_reader import read_json_file

from ingestion.utils.logger import get_logger
from ingestion.utils.exceptions import (
    IngestionError,
    FileValidationError,
    DataProcessingError
)


logger = get_logger("ingestion_manager")



def ingest_file(file_path):

    file_path = Path(file_path)

    logger.info(f"Starting ingestion: {file_path.name}")

    # Step 1: Validate extension first
    extension = file_path.suffix.lower()

    supported_extensions = [
        ".csv",
        ".json",
        ".ndjson"
    ]

    if extension not in supported_extensions:

        logger.error(
            f"Unsupported file format: {extension}"
        )

        raise FileValidationError(
            f"Unsupported file format: {extension}"
        )

    # Step 2: Check file existence
    if not file_path.exists():

        logger.error(f"File not found: {file_path}")

        raise FileValidationError(
            f"File not found: {file_path}"
        )

    if not file_path.is_file():

        raise FileValidationError(
            f"Provided path is not a file: {file_path}"
        )

    # Keep the remaining try-except and file-reading
    # logic from your existing implementation.


    extension = file_path.suffix.lower()

    # Step 2: Read file
    try:

        if extension == ".csv":

            dataframe = read_csv_file(file_path)

        elif extension == ".json":

            dataframe = read_json_file(
                file_path,
                lines=False
            )

        elif extension == ".ndjson":

            dataframe = read_json_file(
                file_path,
                lines=True
            )

        else:

            raise FileValidationError(
                f"Unsupported file format: {extension}"
            )

        logger.info(
            f"Successfully ingested {file_path.name} | "
            f"Rows: {len(dataframe)} | "
            f"Columns: {len(dataframe.columns)}"
        )

        return dataframe

    except IngestionError:
        raise

    except Exception as error:

        logger.exception(
            f"Unexpected ingestion failure: {file_path.name}"
        )

        raise DataProcessingError(
            f"Failed to ingest {file_path.name}: {error}"
        ) from error
