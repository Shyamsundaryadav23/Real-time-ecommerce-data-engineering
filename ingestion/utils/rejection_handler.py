
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd

from ingestion.utils.logger import get_logger

logger = get_logger("rejection_handler")

PROJECT_ROOT = Path(__file__).resolve().parents[2]
REJECTED_DIR = PROJECT_ROOT / "data" / "rejected"


def save_rejected_records(
    df,
    dataset_name,
    rejection_reason,
    source_file=None,
    output_dir=None
):
    """
    Save rejected records into a separate CSV file.
    """

    if not isinstance(df, pd.DataFrame):
        raise TypeError("Rejected records must be a Pandas DataFrame")

    if df.empty:
        logger.warning(
            f"No rejected records to save for dataset: {dataset_name}"
        )
        return None

    if not dataset_name or not rejection_reason:
        raise ValueError(
            "Dataset name and rejection reason are required"
        )

    destination = Path(output_dir) if output_dir else REJECTED_DIR
    destination.mkdir(parents=True, exist_ok=True)

    rejected_df = df.copy()

    rejected_df["dataset_name"] = dataset_name
    if "rejection_reason" not in rejected_df.columns:
        rejected_df["rejection_reason"] = rejection_reason
    rejected_df["source_file"] = source_file
    rejected_df["rejected_at"] = datetime.now(
        timezone.utc
    ).isoformat()

    timestamp = datetime.now(timezone.utc).strftime(
        "%Y%m%d_%H%M%S_%f"
    )

    output_file = (
        destination /
        f"{dataset_name}_rejected_{timestamp}.csv"
    )

    rejected_df.to_csv(output_file, index=False)

    logger.warning(
        f"Saved {len(rejected_df)} rejected records | "
        f"Dataset: {dataset_name} | "
        f"File: {output_file}"
    )

    return output_file
