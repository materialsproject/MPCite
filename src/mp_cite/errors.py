from elinkapi.exceptions import (
    BadRequestException,
    ConflictException,
    ForbiddenException,
)

__all__ = [
    "OstiError",
    "OstiReleasePending",
    "OstiReleaseFailed",
    "OstiDoiMissing",
    "OstiUnknownStatus",
    "BadRequestException",
    "ConflictException",
    "ForbiddenException",
]


class OstiError(Exception):
    """Base class for mp_cite's own E-Link workflow errors."""


class OstiReleasePending(OstiError):
    """The record has not been released yet; poll again later.

    Attributes:
        osti_id: OSTI ID of the record.
        status: The record's current ``workflow_status`` (``SA``, ``SR``, ``SO`` or ``SV``).
    """

    def __init__(self, osti_id: int, status: str) -> None:
        self.osti_id = osti_id
        self.status = status
        super().__init__(
            f"Record {osti_id} is not released yet (workflow_status {status!r})."
        )


class OstiReleaseFailed(OstiError):
    """The record reached a terminal failure state and will not be released.

    Attributes:
        osti_id: OSTI ID of the record.
        status: ``SF`` (failed validation) or ``SX`` (failed release).
        message: E-Link's audit-log text explaining the failure, when available.
    """

    def __init__(self, osti_id: int, status: str, message: str | None = None) -> None:
        self.osti_id = osti_id
        self.status = status
        self.message = message
        detail = f": {message}" if message else ""
        super().__init__(
            f"Record {osti_id} is in terminal failure state {status!r}{detail}"
        )


class OstiDoiMissing(OstiError):
    """The record is released (``R``) but carries no ``doi`` value.

    Attributes:
        osti_id: OSTI ID of the record.
    """

    def __init__(self, osti_id: int) -> None:
        self.osti_id = osti_id
        super().__init__(f"Record {osti_id} is released but has no DOI.")


class OstiUnknownStatus(OstiError):
    """The record's ``workflow_status`` is not one mp_cite knows how to interpret.

    Attributes:
        osti_id: OSTI ID of the record.
        status: The unrecognized ``workflow_status``.
    """

    def __init__(self, osti_id: int, status: str | None) -> None:
        self.osti_id = osti_id
        self.status = status
        super().__init__(
            f"Record {osti_id} has unrecognized workflow_status {status!r}."
        )
