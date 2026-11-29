
import logging

from pyspark.sql import SparkSession

from ingestion.silver.silver_reader import SilverDataReader
from ingestion.gold.gold_transformer import GoldTransformer
from ingestion.gold.gold_writer import GoldDataWriter


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("gold_pipeline")


def main():
    spark = (
        SparkSession.builder
        .appName("EcommerceGoldPipeline")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        logger.info("Starting Gold pipeline")

        # Step 1: Read Silver datasets
        reader = SilverDataReader(spark)
        silver_data = reader.get_all_datasets()

        logger.info("Loaded %s Silver datasets", len(silver_data))

        # Step 2: Build Gold tables
        transformer = GoldTransformer(silver_data)
        gold_tables = transformer.build_all()

        # Step 3: Validate and display counts
        logger.info("Gold transformation summary")

        for name, df in gold_tables.items():
            count = df.count()
            logger.info("%s: %s rows", name, count)

        # Step 4: Write Gold tables
        writer = GoldDataWriter()

        for name, df in gold_tables.items():
            writer.write_dataset(df, name)

        logger.info("Gold pipeline completed successfully")

    except Exception:
        logger.exception("Gold pipeline failed")
        raise

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
