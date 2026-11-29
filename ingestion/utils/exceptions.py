
class IngestionError(Exception):
    """Base exception for ingestion failures."""
    pass


class FileValidationError(IngestionError):
    """Raised when an input file is invalid."""
    pass


class DataProcessingError(IngestionError):
    """Raised when data processing fails."""
    pass
