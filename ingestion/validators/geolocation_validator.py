
import pandas as pd

from ingestion.utils.logger import get_logger

logger = get_logger("geolocation_validator")

def validate_geolocation_dataset(raw_df, converted_df):

    if not isinstance(raw_df, pd.DataFrame):
        raise TypeError("raw_df must be a pandas DataFrame")

    if not isinstance(converted_df, pd.DataFrame):
        raise TypeError("converted_df must be a pandas DataFrame")

    required_columns = [
        "geolocation_zip_code_prefix",
        "geolocation_lat",
        "geolocation_lng",
        "geolocation_city",
        "geolocation_state"
    ]

    missing_columns = [
        col for col in required_columns if col not in converted_df.columns
    ]

    if missing_columns:
        raise ValueError(f"Missing columns: {missing_columns}")

    original_df = raw_df.loc[converted_df.index].reset_index(drop=True)
    df = converted_df.reset_index(drop=True).copy()

    reasons = [[] for _ in range(len(df))]

    def add_reason(mask, message):
        for position in range(len(df)):
            if bool(mask.iloc[position]):
                reasons[position].append(message)

    # 1. ZIP code validation
    invalid_zip = ~original_df[
        "geolocation_zip_code_prefix"
    ].astype("string").str.strip().str.match(
        r"^\d{5}$",
        na=False
    )

    add_reason(invalid_zip, "Invalid ZIP code prefix")

    # 2. Missing coordinates
    missing_lat = df["geolocation_lat"].isna()
    missing_lng = df["geolocation_lng"].isna()

    add_reason(missing_lat, "Latitude is missing or invalid")
    add_reason(missing_lng, "Longitude is missing or invalid")

    # 3. Numeric conversion failures
    invalid_lat_conversion = (
        original_df["geolocation_lat"].notna()
        & original_df["geolocation_lat"].astype("string").str.strip().ne("")
        & df["geolocation_lat"].isna()
    )

    invalid_lng_conversion = (
        original_df["geolocation_lng"].notna()
        & original_df["geolocation_lng"].astype("string").str.strip().ne("")
        & df["geolocation_lng"].isna()
    )

    add_reason(
        invalid_lat_conversion,
        "Invalid latitude numeric value"
    )

    add_reason(
        invalid_lng_conversion,
        "Invalid longitude numeric value"
    )

    # 4. Coordinate range validation
    invalid_lat_range = (
        df["geolocation_lat"].notna()
        & ~df["geolocation_lat"].between(-90, 90)
    )

    invalid_lng_range = (
        df["geolocation_lng"].notna()
        & ~df["geolocation_lng"].between(-180, 180)
    )

    add_reason(
        invalid_lat_range,
        "Latitude must be between -90 and 90"
    )

    add_reason(
        invalid_lng_range,
        "Longitude must be between -180 and 180"
    )

    # 5. State validation
    invalid_state = ~df["geolocation_state"].astype(
        "string"
    ).str.strip().str.match(
        r"^[A-Za-z]{2}$",
        na=False
    )

    add_reason(invalid_state, "Invalid state code")

    # 6. City validation
    invalid_city = (
        df["geolocation_city"].isna()
        | df["geolocation_city"].astype("string").str.strip().eq("")
    )

    add_reason(invalid_city, "City is missing")

    # 7. Split valid and rejected records
    rejected_mask = pd.Series(
        [bool(items) for items in reasons]
    )

    valid_df = df.loc[~rejected_mask.values].copy()
    rejected_df = df.loc[rejected_mask.values].copy()

    if not rejected_df.empty:
        rejected_df["rejection_reason"] = [
            "; ".join(reasons[index])
            for index in range(len(reasons))
            if reasons[index]
        ]

    summary = {
        "total_records": len(df),
        "valid_records": len(valid_df),
        "rejected_records": len(rejected_df),
        "invalid_zip_codes": int(invalid_zip.sum()),
        "missing_latitudes": int(missing_lat.sum()),
        "missing_longitudes": int(missing_lng.sum()),
        "invalid_latitude_ranges": int(invalid_lat_range.sum()),
        "invalid_longitude_ranges": int(invalid_lng_range.sum()),
        "invalid_states": int(invalid_state.sum()),
        "missing_cities": int(invalid_city.sum())
    }

    logger.info(
        "Geolocation validation completed | "
        f"Total: {summary['total_records']} | "
        f"Valid: {summary['valid_records']} | "
        f"Rejected: {summary['rejected_records']}"
    )

    return valid_df, rejected_df, summary