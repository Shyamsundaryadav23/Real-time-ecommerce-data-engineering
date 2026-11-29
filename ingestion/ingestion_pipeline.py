
import json
import time
from pathlib import Path
from datetime import datetime, timezone

import pandas as pd

from ingestion.ingestion_manager import ingest_file
from ingestion.processors.pipeline import process_dataframe
from ingestion.processors.quality_processor import process_numeric_quality
from ingestion.utils.rejection_handler import save_rejected_records
from ingestion.utils.logger import get_logger


logger = get_logger("ingestion_pipeline")

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def run_ingestion_pipeline(
    file_path,
    dataset_name=None,
    schema=None,
    range_rules=None,
    processed_dir=None,
    rejected_dir=None,
    custom_validator=None,
    custom_validator_kwargs=None
):
    """
    Execute the complete ingestion workflow.

    Steps:
    1. Read source file.
    2. Clean data and separate exact duplicates.
    3. Convert column types.
    4. Save duplicate records separately.
    5. Validate numeric ranges.
    6. Save valid records.
    7. Generate execution report.
    """

    start_time = time.perf_counter()

    file_path = Path(file_path)
    dataset_name = dataset_name or file_path.stem

    processed_path = (
        Path(processed_dir)
        if processed_dir
        else PROJECT_ROOT / "data" / "processed"
    )

    rejected_path = (
        Path(rejected_dir)
        if rejected_dir
        else PROJECT_ROOT / "data" / "rejected"
    )

    processed_path.mkdir(parents=True, exist_ok=True)
    rejected_path.mkdir(parents=True, exist_ok=True)

    timestamp = datetime.now(timezone.utc).strftime(
        "%Y%m%d_%H%M%S_%f"
    )

    logger.info("=" * 50)
    logger.info(f"Starting pipeline for dataset: {dataset_name}")

    try:
        # STEP 1: Read source file
        raw_df = ingest_file(file_path)

        input_rows = len(raw_df)

        logger.info(f"Input records: {input_rows}")

        # STEP 2 and 3: Clean and convert data types
        processed_df, duplicate_df, processing_report = (
            process_dataframe(
                raw_df,
                schema=schema
            )
        )

        duplicate_count = len(duplicate_df)

        logger.info(
            f"Exact duplicate records: {duplicate_count}"
        )

        # STEP 4: Save duplicate records separately
        duplicate_file = None

        if not duplicate_df.empty:

            duplicate_file = save_rejected_records(
                df=duplicate_df,
                dataset_name=dataset_name,
                rejection_reason="Exact duplicate row",
                source_file=file_path.name,
                output_dir=rejected_path
            )
        # STEP 5: Run optional dataset-specific validation

        custom_rejected_df = pd.DataFrame()
        custom_rejection_file = None
        custom_validation_summary = None

        valid_df = processed_df.copy()

        if custom_validator:

            valid_df, custom_rejected_df, custom_validation_summary = (
                custom_validator(
                    raw_df=raw_df,
                    converted_df=processed_df,
                    **(custom_validator_kwargs or {})
                )
            )

            if not custom_rejected_df.empty:

                custom_rejection_file = save_rejected_records(
                    df=custom_rejected_df,
                    dataset_name=dataset_name,
                    rejection_reason="Dataset-specific validation failed",
                    source_file=file_path.name,
                    output_dir=rejected_path
                )

            logger.info(
                f"Custom validation completed | "
                f"Valid: {len(valid_df)} | "
                f"Rejected: {len(custom_rejected_df)}"
            )

        # STEP 6: Validate numeric ranges

        numeric_rejected_df = pd.DataFrame(
            columns=valid_df.columns
        )

        numeric_rejection_file = None

        if range_rules:

            valid_df, numeric_rejected_df, numeric_rejection_file = (
                process_numeric_quality(
                    df=valid_df,
                    dataset_name=dataset_name,
                    range_rules=range_rules,
                    source_file=file_path.name,
                    output_dir=rejected_path
                )
            )

        else:
            logger.info(
                "No numeric range rules supplied. "
                "Skipping numeric validation."
            )

        # STEP 6: Save valid records
        valid_file = (
            processed_path /
            f"{dataset_name}_processed_{timestamp}.csv"
        )

        valid_df.to_csv(valid_file, index=False)

        # Combine rejected records for the returned result
        duplicate_records = duplicate_df.copy()

        if not duplicate_records.empty:
            duplicate_records["rejection_reason"] = (
                "Exact duplicate row"
            )

        all_rejected_df = pd.concat(
            [duplicate_records, custom_rejected_df, numeric_rejected_df],
            ignore_index=True
        )

        # STEP 7: Generate execution report
        duration = round(
            time.perf_counter() - start_time, 3
        )

        report = {
            "dataset_name": dataset_name,
            "source_file": file_path.name,
            "execution_timestamp": datetime.now(
                timezone.utc
            ).isoformat(),
            "status": (
                "completed_with_rejections"
                if len(all_rejected_df) > 0
                else "success"
            ),
            "input_rows": input_rows,
            "duplicate_rows": duplicate_count,
            "rows_after_deduplication": len(processed_df),
            "numeric_rejected_rows": len(numeric_rejected_df),
            "total_rejected_rows": len(all_rejected_df),
            "custom_rejected_rows": len(custom_rejected_df),
            "custom_validation_summary": custom_validation_summary,
            "valid_rows": len(valid_df),
            "duration_seconds": duration,
            "valid_file": str(valid_file),
            "duplicate_rejection_file": (
                str(duplicate_file) if duplicate_file else None
            ),
            "numeric_rejection_file": (
                str(numeric_rejection_file)
                if numeric_rejection_file else None
            ),
            "processing_details": processing_report,
        }

        report_file = (
            processed_path /
            f"{dataset_name}_report_{timestamp}.json"
        )

        with open(report_file, "w", encoding="utf-8") as file:
            json.dump(report, file, indent=4, default=str)

        logger.info("-" * 50)
        logger.info(f"Pipeline completed: {dataset_name}")
        logger.info(f"Input rows: {input_rows}")
        logger.info(f"Duplicate rows: {duplicate_count}")
        logger.info(
            f"Numeric rejected rows: {len(numeric_rejected_df)}"
        )
        logger.info(f"Valid rows: {len(valid_df)}")
        logger.info(f"Total rejected rows: {len(all_rejected_df)}")
        logger.info(f"Duration: {duration} seconds")
        logger.info(f"Report: {report_file}")
        logger.info("=" * 50)

        return {
            "valid_df": valid_df,
            "rejected_df": all_rejected_df,
            "duplicate_df": duplicate_df,
            "numeric_rejected_df": numeric_rejected_df,
            "report": report,
            "valid_file": valid_file,
            "report_file": report_file,
            "custom_rejected_df": custom_rejected_df,
        }

    except Exception:
        logger.exception(
            f"Pipeline failed for dataset: {dataset_name}"
        )
        raise
