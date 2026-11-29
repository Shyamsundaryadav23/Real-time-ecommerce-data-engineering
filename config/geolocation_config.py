
GEOLOCATION_SCHEMA = {
    "geolocation_zip_code_prefix": "string",
    "geolocation_lat": "float",
    "geolocation_lng": "float",
    "geolocation_city": "string",
    "geolocation_state": "string"
}

GEOLOCATION_REQUIRED_COLUMNS = [
    "geolocation_zip_code_prefix",
    "geolocation_lat",
    "geolocation_lng"
]

GEOLOCATION_RANGE_RULES = {
    "geolocation_lat": {
        "min": -90,
        "max": 90
    },
    "geolocation_lng": {
        "min": -180,
        "max": 180
    }
}