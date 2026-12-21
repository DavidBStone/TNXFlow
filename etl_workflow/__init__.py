"""Stage contracts, artifact validation, and state records for the ETL workflow."""


class WorkflowError(ValueError):
    """An invalid contract, artifact, or state operation."""
