from __future__ import annotations

import time
from typing import TYPE_CHECKING, Any, Literal, TypeAlias
from urllib.parse import quote

import requests
from elinkapi.exceptions import ConflictException
from elinkapi.record import RecordResponse, WorkflowStatus
from pydantic import TypeAdapter
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from mp_cite.errors import (
    OstiDoiMissing,
    OstiReleaseFailed,
    OstiReleasePending,
    OstiUnknownStatus,
)
from mp_cite.models import (
    OrganizationAuthority,
    validate_site_unique_id,
)
from mp_cite.settings import get_elink_client

if TYPE_CHECKING:
    from elinkapi import Elink, Record
    from elinkapi.query import Query

    from mp_cite.settings import ElinkSettings

OstiID: TypeAlias = int

# Workflow states in which OSTI is actively processing a release, so starting a new
# revision would race that processing.
_TRANSIENT_STATUSES: frozenset[str] = frozenset(
    {
        WorkflowStatus.SubmitReleasing.value,  # "SR"
        WorkflowStatus.SubmitOSTI.value,  # "SO"
    }
)


# Statuses from which a record may still be released; ``release_status`` reports them as pending.
_PENDING_STATUSES: frozenset[str] = frozenset(
    {
        WorkflowStatus.Saved.value,  # "SA"
        WorkflowStatus.SubmitReleasing.value,  # "SR"
        WorkflowStatus.SubmitOSTI.value,  # "SO"
        WorkflowStatus.Validated.value,  # "SV"
    }
)
_FAILED_STATUSES: frozenset[str] = frozenset(
    {
        WorkflowStatus.FailedValidation.value,  # "SF"
        WorkflowStatus.FailedRelease.value,  # "SX"
    }
)

_AUTHORITY_LIST = TypeAdapter(list[OrganizationAuthority])


def _authority_session() -> requests.Session:
    """A session for the read-only authority endpoints, retrying like elinkapi's own."""
    session = requests.Session()
    adapter = HTTPAdapter(
        max_retries=Retry(
            total=5, backoff_factor=1, status_forcelist=[408, 500, 502, 503, 504]
        )
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


_AUTHORITY_SESSION = _authority_session()


def _as_response(record: Record) -> RecordResponse:
    """Return ``record`` as a ``RecordResponse`` (it usually already is one)."""
    if isinstance(record, RecordResponse):
        return record
    return RecordResponse.model_validate(record.model_dump(exclude_unset=True))


class OstiClient:
    """Single client for the Materials Project DOI workflow.

    A thin wrapper over `elinkapi.Elink` that holds the Materials Project conventions.
    It owns no state store: where minted DOIs are persisted is left to each pipeline.

    Attributes:
        elink: The wrapped E-Link client.
    """

    def __init__(self, elink: Elink) -> None:
        """Wrap an already-constructed E-Link client.

        Args:
            elink: The `elinkapi.Elink` client to operate through. Prefer `for_review`
            or `for_production` unless you need to supply a custom client (e.g. in tests).
        """
        self.elink: Elink = elink

    @classmethod
    def for_review(cls, settings: ElinkSettings | None = None) -> "OstiClient":
        """Build a client whose E-Link side targets the review environment.

        Args:
            settings: Pre-loaded :class:`ElinkSettings` to read the review token and
                endpoint from. Defaults to a fresh :class:`ElinkSettings` loaded from
                the environment.

        Returns:
            An :class:`OstiClient` whose E-Link side is pointed at the review environment.
        """
        return cls(get_elink_client(review=True, settings=settings))

    @classmethod
    def for_production(cls, settings: ElinkSettings | None = None) -> "OstiClient":
        """Build a client whose E-Link side targets the production environment.

        Args:
            settings: Pre-loaded :class:`ElinkSettings` to read the production token and
                endpoint from. Defaults to a fresh :class:`ElinkSettings` loaded from
                the environment.

        Returns:
            An :class:`OstiClient` whose E-Link side is pointed at production.
        """
        return cls(get_elink_client(review=False, settings=settings))

    @property
    def target(self) -> str:
        return self.elink.target

    def query_records(self, **params: Any) -> Query:
        """Query E-Link for records matching the given search parameters.

        Args:
            **params: E-Link query parameters (e.g. ``title=...``, ``product_type=...``).
                See the E-Link ``getRecords`` operation for the allowed set. With none,
                iterates all accessible records.

        Returns:
            An iterable :class:`elinkapi.query.Query` yielding a page of
            :class:`~elinkapi.record.RecordResponse` values at a time.
        """
        return self.elink.query_records(**params)

    def get_record(self, osti_id: OstiID) -> Record:
        """Fetch a single record by its OSTI ID.

        Args:
            osti_id: OSTI ID of the record to fetch.

        Returns:
            The record as currently held by E-Link.
        """
        return self.elink.get_single_record(osti_id)

    def submit_new_record(
        self, record: Record, state: str = "submit"
    ) -> RecordResponse:
        """Submit an already-templated record to E-Link.

        Args:
            record: A fully constructed :class:`elinkapi.Record` (or subclass) ready for
                submission.
            state: The state to submit the record in. Defaults to ``"submit"``; pass
                ``"save"`` to only draft it. The default reflects the assumption that a
                new record is sent to OSTI only once it is ready for submission.

        Returns:
            The record response after submission.
        """
        return self.elink.post_new_record(record, state)

    def find_or_create(self, record: Record, state: str = "submit") -> RecordResponse:
        """Return the existing record for ``record``'s ``site_unique_id``, or create it.

        Looks E-Link up by the record's ``site_unique_id`` and, only if nothing is there,
        submits the record. ``site_unique_id`` is expected to be namespaced per system
        (e.g. ``core-sub:{submission_uuid}``, ``contribs:{project_id}``, or a plain ``mp-id``)
        so lookups cannot collide across the systems sharing the OSTI account.

        Args:
            record: A fully constructed `elinkapi.Record` whose ``site_unique_id``
                is set. Submitted verbatim when no existing record is found.
            state: State to submit a newly created record in, forwarded to
                `submit_new_record`. Defaults to ``"submit"``; ignored when an
                existing record is found.

        Returns:
            The existing record if exactly one matches ``site_unique_id``, otherwise the
            response for the record just created.

        Raises:
            ValueError: If ``record.site_unique_id`` is unset, empty, or not a
                well-formed namespaced id (see :func:`mp_cite.site_id.validate_site_unique_id`).
            RuntimeError: If more than one record already matches ``site_unique_id`` (the
                namespacing scheme is meant to make this impossible, so it signals a data
                problem rather than a normal outcome).
        """
        # TODO: remove when elinkapi is updated
        if record.site_unique_id is None:
            raise ValueError("Record must have `site_unique_id` defined")

        site_unique_id = validate_site_unique_id(record.site_unique_id)

        matches = self._exact_matches(site_unique_id)
        if len(matches) > 1:
            raise RuntimeError(
                f"{len(matches)} records already match site_unique_id {site_unique_id!r}; "
                "expected at most one. Resolve the duplicates in E-Link before minting."
            )
        if matches:
            return matches[0]

        try:
            return self.submit_new_record(record, state=state)
        except ConflictException:
            # if site_unique_id is already taken, adopt it instead of trying to create another record
            adopted = self._exact_matches(site_unique_id)
            if len(adopted) == 1:
                return adopted[0]
            raise RuntimeError(
                f"POST for site_unique_id {site_unique_id!r} returned 409, but the follow-up "
                f"lookup found {len(adopted)} exact matches (expected exactly one). Resolve "
                "the state in E-Link before retrying."
            ) from None

    def _exact_matches(self, site_unique_id: str) -> list[RecordResponse]:
        """Return records whose ``site_unique_id`` equals ``site_unique_id`` exactly.

        E-Link's ``site_unique_id`` query parameter can match substrings (ProgramBook F.10,
        assumption A5), so the server-side result is filtered client-side for exact equality.
        Iteration stops after the second exact match -- enough to detect a duplicate, which is
        all the caller needs to know. The query is scoped to the account's own records and a
        specific namespaced id substring-matches only a small set, so scanning the rest is cheap.

        Args:
            site_unique_id: The exact id to match. Assumed already validated.

        Returns:
            Up to two exactly-matching records.
        """
        matches: list[RecordResponse] = []
        for record in self.query_records(site_unique_id=site_unique_id):
            if getattr(record, "site_unique_id", None) == site_unique_id:
                matches.append(record)
                if len(matches) >= 2:
                    break
        return matches

    def _raise_if_transient(self, osti_id: OstiID, status: str) -> None:
        """Reject an update when the record is mid-release.

        The pre-check shared by `update_record_fields` and `update_state`.
        A record may be revised from any settled state (draft, released, or a failed
        state), but not while OSTI is actively releasing it.

        Args:
            osti_id: OSTI ID of the record, for the error message.
            status: The record's current ``workflow_status``.

        Raises:
            RuntimeError: If ``status`` is a transient release state (``SR``/``SO``).
        """
        if status in _TRANSIENT_STATUSES:
            raise RuntimeError(
                f"Record {osti_id} is mid-release (workflow_status {status!r}); "
                "wait for it to settle (e.g. with wait_for_release) before revising."
            )

    def update_record_fields(
        self,
        osti_id: OstiID,
        new_values: dict[str, Any],
        *,
        state: Literal["save", "submit"] = "save",
        edit_reason: str | None = None,
    ) -> RecordResponse:
        """Partially update an existing record, identified by its OSTI ID.

        With ``state="save"`` the revision is left as a draft; with ``state="submit"``
        it is sent on for release (required to make a revision of a released record go
        live again).

        Args:
            osti_id: OSTI ID of the record that ought to be updated.
            new_values: Mapping of E-Link record field names to their new
                (JSON-serializable) values. Only these fields are changed.
            state: Workflow state for the resulting revision — ``"save"`` (the default)
                to draft it, or ``"submit"`` to send it on for release.
            edit_reason: Optional revision reason (the pipeline's publish id). When set, it is
                recorded on the revision and drives the idempotent-skip described above.

        Returns:
            The record response for the new revision, or the already-current record.

        Raises:
            RuntimeError: If the record is mid-release.
        """
        # One fetch feeds both guards; only skip it when neither needs the record.
        record = self.get_record(osti_id) if edit_reason is not None else None

        if record is not None:
            # TODO: remove when elinkapi is updated
            if record.workflow_status is None:
                raise ValueError("Record must have `workflow_status` defined")
            self._raise_if_transient(osti_id, record.workflow_status)

        if (
            edit_reason is not None
            and record is not None
            and self._revision_already_applied(record, new_values, edit_reason)
        ):
            return RecordResponse(**record.model_dump())

        patch_operations = [
            {"op": "add", "path": f"/{field}", "value": value}
            for field, value in new_values.items()
        ]
        if edit_reason is not None:
            patch_operations.append(
                {"op": "add", "path": "/edit_reason", "value": edit_reason}
            )

        return self.elink.patch_json(osti_id, patch_operations, state=state)

    @staticmethod
    def _revision_already_applied(
        record: Record, new_values: dict[str, Any], edit_reason: str
    ) -> bool:
        """Whether ``record`` already reflects this revision (for the idempotent skip).

        True iff the record's current ``edit_reason`` equals ``edit_reason`` *and* every field
        in ``new_values`` already holds the desired value. The ``edit_reason`` clause makes sure
        it was *this* revision that set the values, not a coincidental match.

        Args:
            record: The record as currently held by E-Link.
            new_values: The field/value mapping the caller intends to write.
            edit_reason: The revision reason (publish id) expected on an already-applied revision.

        Returns:
            Whether the PATCH can be safely skipped.
        """
        if getattr(record, "edit_reason", None) != edit_reason:
            return False
        dumped = record.model_dump(mode="json")
        return all(dumped.get(field) == value for field, value in new_values.items())

    def update_state(
        self, osti_id: OstiID, new_state: Literal["save", "submit"]
    ) -> RecordResponse:
        """Update the state of a record to either ``"save"`` or ``"submit"``.

        Re-``submit`` of a released record produces a new revision, like
        `update_record_fields`. The same mid-release pre-check applies: the record
        it fetches is rejected when caught in a transient release state (``SR``/``SO``).

        Args:
            osti_id: OSTI ID of the record whose state should be updated.
            new_state: The new state, one of the two valid values ``"save"`` or
                ``"submit"``.

        Returns:
            The record response after updating the state.

        Raises:
            RuntimeError: If the record is mid-release when fetched.
        """
        record = self.get_record(osti_id)
        # TODO: remove when elinkapi is updated
        if record.workflow_status is None:
            raise ValueError("Record must have `workflow_status` defined")
        self._raise_if_transient(osti_id, record.workflow_status)
        return self.elink.update_record(osti_id, record, new_state)

    def release_status(self, osti_id: OstiID) -> RecordResponse:
        """Check once whether a record is released, without waiting.

        For orchestrators that poll from a sensor or with retries rather than blocking:
        catch `OstiReleasePending` to retry later, and treat the other errors as failures.

        Args:
            osti_id: OSTI ID of the record.

        Returns:
            The released record (``workflow_status`` ``R``, with a ``doi``).

        Raises:
            OstiReleasePending: The record is ``SA``, ``SR``, ``SO`` or ``SV``.
            OstiReleaseFailed: The record is ``SF`` or ``SX``; ``message`` carries E-Link's
                latest audit-log text.
            OstiDoiMissing: The record is released but has no ``doi``.
            OstiUnknownStatus: Any other ``workflow_status``.
        """
        record = self.get_record(osti_id)
        status = record.workflow_status
        if status == WorkflowStatus.Released.value:
            if not getattr(record, "doi", None):
                raise OstiDoiMissing(osti_id)
            return _as_response(record)
        if status in _PENDING_STATUSES:
            raise OstiReleasePending(osti_id, status)
        if status in _FAILED_STATUSES:
            raise OstiReleaseFailed(osti_id, status, _latest_audit_message(record))
        raise OstiUnknownStatus(osti_id, status)

    def wait_for_release(
        self, osti_id: OstiID, *, timeout: float = 300.0, interval: float = 10.0
    ) -> RecordResponse:
        """Block until a record is released, polling `release_status`.

        For scripts and tests. In an orchestrator, call `release_status` from a sensor or
        a retried step instead of sleeping here.

        Args:
            osti_id: OSTI ID of the record to wait on.
            timeout: Maximum number of seconds to wait. Defaults to ``300``.
            interval: Seconds to sleep between polls. Defaults to ``10``.

        Returns:
            The released record, as `release_status` returns it.

        Raises:
            OstiReleaseFailed, OstiDoiMissing, OstiUnknownStatus: As `release_status`.
            TimeoutError: If the record is still pending after ``timeout`` seconds.
        """
        deadline = time.monotonic() + timeout
        while True:
            try:
                return self.release_status(osti_id)
            except OstiReleasePending as pending:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"Record {osti_id} was not released within {timeout}s "
                        f"(last workflow_status {pending.status!r})."
                    ) from None
            time.sleep(interval)

    def delete_record(self, osti_id: OstiID, reason: str) -> None:
        """Delete a record by its OSTI ID.

        Args:
            osti_id: OSTI ID of the record that ought to be deleted.
            reason: Human-readable explanation of why the record is being deleted
                (required by E-Link and recorded in the record's history).
        """
        self.elink.delete_record(osti_id, reason)

    def _authority_get(self, path: str, *, timeout: float = 30.0) -> requests.Response:
        """GET a read-only E-Link authority/validation endpoint relative to ``self.target``.

        Args:
            path: Path under the E-Link API base (e.g. ``"validation/contract/<value>"``),
                without a leading slash.
            timeout: Per-request timeout in seconds.

        Returns:
            The raw :class:`requests.Response` (callers interpret the status/body, since the
            authority endpoints each have their own shape).
        """
        url = f"{self.target.rstrip('/')}/{path}"
        return _AUTHORITY_SESSION.get(url, timeout=timeout)

    def validate_contract_number(self, value: str) -> str:
        """Validate a DOE contract/award number against E-Link and return its canonical form.

        Calls ``GET /validation/contract/{value}``. E-Link normalizes the ``DE-`` prefix away,
        so ``DE-AC02-05CH11231`` validates to the canonical ``AC02-05CH11231``. A ``400`` means
        the number is not recognized.

        This applies to ``CN_DOE`` values only. It must not be run on non-DOE award numbers
        (``CN_NONDOE``, e.g. the ``EDCBEE`` platform award), which the contract validator
        rejects with ``400`` by design.

        Args:
            value: The contract/award number, with or without the ``DE-`` prefix.

        Returns:
            The canonical contract number (the ``DE-`` prefix removed).

        Raises:
            ValueError: If E-Link does not recognize the number (HTTP ``400``).
            requests.HTTPError: For other non-success responses.
        """
        response = self._authority_get(f"validation/contract/{quote(value, safe='')}")
        if response.status_code == requests.codes.bad_request:
            raise ValueError(
                f"OSTI does not recognize contract number {value!r} (400 from the contract "
                "validator). Note CN_NONDOE awards such as EDCBEE are rejected here by design."
            )
        response.raise_for_status()
        # The one documented normalization is dropping a leading ``DE-``; apply it so the
        # returned value is the canonical contract number to write on the record.
        canonical = value[3:] if value[:3].upper() == "DE-" else value
        return canonical

    def resolve_sponsor_organization(self, name: str) -> str:
        """Confirm a SPONSOR organization name against E-Link's sponsor authority.

        Calls ``GET /authority/sponsororganizations`` and matches ``name`` (case-insensitively)
        against the authoritative names, returning the canonical spelling.

        Args:
            name: The sponsor organization name to resolve.

        Returns:
            The canonical organization name as E-Link spells it.

        Raises:
            ValueError: If no authoritative sponsor organization matches ``name``.
            requests.HTTPError: For a non-success response.
        """
        return self._resolve_organization(
            "authority/sponsororganizations", name, "sponsor"
        )

    def resolve_research_organization(self, name: str) -> str:
        """Confirm a RESEARCHING organization name against E-Link's research authority.

        Calls ``GET /authority/researchorganizations`` and matches ``name`` (case-insensitively)
        against the authoritative names, returning the canonical spelling.

        Args:
            name: The research organization name to resolve.

        Returns:
            The canonical organization name as E-Link spells it.

        Raises:
            ValueError: If no authoritative research organization matches ``name``.
            requests.HTTPError: For a non-success response.
        """
        return self._resolve_organization(
            "authority/researchorganizations", name, "research"
        )

    def _resolve_organization(self, path: str, name: str, kind: str) -> str:
        """Resolve an organization ``name`` against an E-Link authority list endpoint.

        Args:
            path: Authority endpoint path under the API base.
            name: The organization name to resolve.
            kind: Human-readable organization kind for the error message.

        Returns:
            The canonical authoritative name.

        Raises:
            ValueError: If nothing matches, or the match is ambiguous.
        """
        response = self._authority_get(path)
        response.raise_for_status()
        candidates = [
            org.name for org in _AUTHORITY_LIST.validate_python(response.json())
        ]
        wanted = name.strip().casefold()

        exact = [c for c in candidates if c.strip().casefold() == wanted]
        if len(exact) > 1:
            raise ValueError(
                f"{name!r} matches {len(exact)} E-Link {kind} organizations exactly; the "
                "authority list has a duplicate entry. Resolve it before relying on this name."
            )
        if exact:
            return exact[0]

        for predicate in (
            lambda c: c.strip().casefold().startswith(wanted),
            lambda c: wanted in c.strip().casefold(),
        ):
            hits = [c for c in candidates if predicate(c)]
            if len(hits) == 1:
                return hits[0]
            if len(hits) > 1:
                raise ValueError(
                    f"{name!r} is ambiguous among E-Link {kind} organizations; it matches "
                    f"{len(hits)} names (e.g. {hits[0]!r}). Supply a more specific name."
                )

        raise ValueError(
            f"No E-Link {kind} organization matches {name!r} "
            f"(checked {len(candidates)} authoritative names)."
        )


def _latest_audit_message(record: Record) -> str | None:
    """E-Link's most recent audit-log text for ``record``, if it has any."""
    logs = getattr(record, "audit_logs", None) or []
    if not logs:
        return None
    latest = max(logs, key=lambda log: log.audit_date)
    return "; ".join(latest.messages) or None
