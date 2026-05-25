"""Framework exception types."""


class CircuitBreakerException(Exception):
    """Raised when rejection rate exceeds a configured threshold."""


class SchemaEvolutionException(Exception):
    """Raised when breaking schema changes are detected."""


class DataQualityException(Exception):
    """Raised when data quality validation fails with fail severity."""

