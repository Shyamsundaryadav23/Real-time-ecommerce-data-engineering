
import csv
from pathlib import Path
from collections import defaultdict
from datetime import datetime


PROJECT_ROOT = Path(__file__).resolve().parents[2]

PROCESSED_DIR = PROJECT_ROOT / "data" / "processed"

OUTPUT_DIR = (
    PROJECT_ROOT
    / "data"
    / "incremental"
    / "source_batches"
)

BATCH_COUNT = 4

DATASETS = {
    "orders": "order_id",
    "order_items": "order_id",
    "payments": "order_id",
    "reviews": "order_id"
}


def get_latest_processed_file(dataset):

    files = sorted(
        PROCESSED_DIR.glob(f"{dataset}_processed_*.csv")
    )

    if not files:
        raise FileNotFoundError(
            f"No processed CSV found for {dataset}"
        )

    return files[-1]


def read_csv(file_path):

    with open(
        file_path,
        "r",
        encoding="utf-8-sig",
        newline=""
    ) as file:

        reader = csv.DictReader(file)

        rows = list(reader)

        return reader.fieldnames, rows


def write_csv(file_path, columns, rows):

    file_path.parent.mkdir(
        parents=True,
        exist_ok=True
    )

    with open(
        file_path,
        "w",
        encoding="utf-8",
        newline=""
    ) as file:

        writer = csv.DictWriter(
            file,
            fieldnames=columns
        )

        writer.writeheader()
        writer.writerows(rows)


def generate_batches():

    print("\nINCREMENTAL BATCH GENERATION")
    print("=" * 55)

    # Load the latest processed files.
    datasets = {}

    for dataset in DATASETS:

        file_path = get_latest_processed_file(dataset)

        columns, rows = read_csv(file_path)

        datasets[dataset] = {
            "columns": columns,
            "rows": rows
        }

        print(
            f"Loaded {dataset:15} | "
            f"{len(rows):,} rows | {file_path.name}"
        )

    orders = datasets["orders"]["rows"]

    # Sort orders by purchase timestamp.
    orders.sort(
        key=lambda row: row["order_purchase_timestamp"]
    )

    # Divide chronologically into four balanced batches.
    total_orders = len(orders)

    batch_size = (
        total_orders + BATCH_COUNT - 1
    ) // BATCH_COUNT

    order_batches = []

    for index in range(BATCH_COUNT):

        start = index * batch_size
        end = min(start + batch_size, total_orders)

        batch_orders = orders[start:end]

        if batch_orders:
            order_batches.append(batch_orders)

    # Build order-to-batch mapping.
    order_to_batch = {}

    for batch_index, batch_orders in enumerate(
        order_batches,
        start=1
    ):

        for order in batch_orders:
            order_to_batch[order["order_id"]] = batch_index

    # Group child records according to their parent order.
    grouped_records = {
        dataset: defaultdict(list)
        for dataset in ("order_items", "payments", "reviews")
    }

    for dataset in grouped_records:

        for row in datasets[dataset]["rows"]:

            order_id = row["order_id"]

            batch_index = order_to_batch.get(order_id)

            if batch_index is not None:
                grouped_records[dataset][batch_index].append(row)

    # Write each batch.
    for batch_index, batch_orders in enumerate(
        order_batches,
        start=1
    ):

        batch_name = f"batch_{batch_index:02d}"

        print(f"\n{batch_name.upper()}")

        order_ids = {
            row["order_id"]
            for row in batch_orders
        }

        orders_file = (
            OUTPUT_DIR
            / "orders"
            / f"{batch_name}.csv"
        )

        write_csv(
            orders_file,
            datasets["orders"]["columns"],
            batch_orders
        )

        print(f"Orders: {len(batch_orders):,}")

        for dataset in ("order_items", "payments", "reviews"):

            batch_rows = grouped_records[dataset][batch_index]

            output_file = (
                OUTPUT_DIR
                / dataset
                / f"{batch_name}.csv"
            )

            write_csv(
                output_file,
                datasets[dataset]["columns"],
                batch_rows
            )

            print(
                f"{dataset}: {len(batch_rows):,}"
            )

        first_timestamp = batch_orders[0][
            "order_purchase_timestamp"
        ]

        last_timestamp = batch_orders[-1][
            "order_purchase_timestamp"
        ]

        print("Start:", first_timestamp)
        print("End:  ", last_timestamp)

    print("\nBATCH GENERATION COMPLETED")


if __name__ == "__main__":
    generate_batches()
