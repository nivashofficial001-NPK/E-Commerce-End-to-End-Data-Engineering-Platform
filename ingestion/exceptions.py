"""Custom exceptions for the E-Commerce Data Engineering Platform."""


class PipelineError(Exception):
    """Base exception for all pipeline errors."""


class DataValidationError(PipelineError):
    """Raised when source files fail existence, schema, or isolation validation."""


class DatabaseConnectionError(PipelineError):
    """Raised when establishing a database connection fails."""


class IngestionError(PipelineError):
    """Raised during Bronze extraction or loading."""


class TransformationError(PipelineError):
    """Raised during Silver or Gold transformation."""


class DataQualityError(PipelineError):
    """Raised when critical data quality assertions fail."""
