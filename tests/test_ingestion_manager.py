
from ingestion.ingestion_manager import ingest_file


def test_unified_ingestion():

    json_df = ingest_file(
        "data/raw/sample_orders.json"
    )

    ndjson_df = ingest_file(
        "data/raw/sample_orders.ndjson"
    )

    csv_df = ingest_file(
        "data/raw/orders.csv"
    )

    assert len(json_df) == 3
    assert len(ndjson_df) == 4
    assert len(csv_df) == 99441

    print("\n================================")
    print("UNIFIED INGESTION TEST PASSED")
    print("================================")


if __name__ == "__main__":
    test_unified_ingestion()
