
import subprocess
import sys
import time

PIPELINES = [
    "ingestion.run_customers_pipeline",
    "ingestion.run_orders_pipeline",
    "ingestion.run_order_items_pipeline",
    "ingestion.run_payments_pipeline",
    "ingestion.run_products_pipeline",
    "ingestion.run_sellers_pipeline",
    "ingestion.run_reviews_pipeline",
    "ingestion.run_geolocation_pipeline",
    "ingestion.run_category_translation_pipeline"
]


def main():

    print("\nOLIST MASTER INGESTION RUNNER")
    print("=============================")

    results = []

    overall_start = time.time()

    for pipeline in PIPELINES:

        print("\n" + "=" * 60)
        print("RUNNING:", pipeline)
        print("=" * 60)

        start = time.time()

        process = subprocess.run(
            [sys.executable, "-m", pipeline],
            capture_output=False,
            text=True
        )

        duration = round(time.time() - start, 2)

        status = (
            "SUCCESS"
            if process.returncode == 0
            else "FAILED"
        )

        results.append({
            "pipeline": pipeline,
            "status": status,
            "duration_seconds": duration
        })

    total_duration = round(time.time() - overall_start, 2)

    print("\n\nMASTER EXECUTION SUMMARY")
    print("========================")

    for result in results:

        print(
            f"{result['pipeline']} | "
            f"{result['status']} | "
            f"{result['duration_seconds']} seconds"
        )

    successful = sum(
        result["status"] == "SUCCESS"
        for result in results
    )

    failed = len(results) - successful

    print("\nTotal pipelines:", len(results))
    print("Successful:", successful)
    print("Failed:", failed)
    print("Total duration:", total_duration, "seconds")

    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
