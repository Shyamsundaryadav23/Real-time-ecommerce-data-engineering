
from ingestion.utils.logger import get_logger, LOG_FILE

def test_logger():

    logger = get_logger("test_ingestion")

    logger.info("Ingestion process started")

    logger.warning("Missing values detected")

    logger.error("Failed to process sample dataset")

    print("\nLOGGER TEST")
    print("-----------")

    print(f"Log file location: {LOG_FILE}")

    assert LOG_FILE.exists()

    with open(LOG_FILE, "r", encoding="utf-8") as file:
        content = file.read()

    assert "Ingestion process started" in content
    assert "Missing values detected" in content
    assert "Failed to process sample dataset" in content

    print("\nLogging test passed!")

if __name__ == "__main__":
    test_logger()