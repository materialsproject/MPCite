from __future__ import annotations
import http

import threading
import time
from typing import TYPE_CHECKING, Any, Literal, TypeAlias
from urllib.parse import quote

import niquests
import structlog
from elinkapi.exceptions import ConflictException
from elinkapi.record import RecordResponse, WorkflowStatus
from pydantic import TypeAdapter, validate_call
from niquests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from mp_cite.errors import (
    OstiDoiMissing,
    OstiReleaseFailed,
    OstiReleasePending,
    OstiUnknownStatus,
)
from mp_cite.models import (
    OrganizationAuthority,
    RecordAppend,
    RecordUpdate,
    validate_site_unique_id,
)
from mp_cite.settings import get_elink_client

if TYPE_CHECKING:
    from elinkapi import Elink, Record
    from elinkapi.query import Query

    from mp_cite.settings import ElinkSettings

OstiID: TypeAlias = int

log = structlog.get_logger(__name__)

# Workflow states in which OSTI is actively processing a release, so starting a new
# revision would race that processing.
_TRANSIENT_STATUSES: frozenset[str] = frozenset(
    {
        WorkflowStatus.SubmitReleasing.value,  # "SR"
        WorkflowStatus.SubmitOSTI.value,  # "SO"
    }
)

# Settled statuses in which a record is already where ``state`` would put it. A failed record
# ("SF"/"SX") satisfies neither, so it is resubmitted, unless this exact publish already failed.
_STATE_REACHED: dict[str, frozenset[str]] = {
    "save": frozenset({WorkflowStatus.Saved.value}),  # "SA"
    "submit": frozenset(
        {
            WorkflowStatus.Validated.value,  # "SV"
            WorkflowStatus.Released.value,  # "R"
        }
    ),
}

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


def _authority_session() -> niquests.Session:
    """A session for the read-only authority endpoints, with retries.

    Retries the same statuses, as many times, as elinkapi's own session. Unlike elinkapi's,
    it returns the last response once retries run out (``raise_on_status=False``) instead of
    raising ``niquests.exceptions.RetryError``, so callers see the real HTTP status.
    """
    session = niquests.Session()
    adapter = HTTPAdapter(
        max_retries=Retry(
            total=5,
            backoff_factor=1,
            status_forcelist=[408, 500, 502, 503, 504],
            raise_on_status=False,
        )
    )
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


_authority_local = threading.local()


def _get_authority_session() -> niquests.Session:
    """Return the calling thread's authority session, built lazily on first use.

    Each thread gets its own :class:`niquests.Session`, so a
    single :class:`OstiClient` shared across threads under concurrency never has two threads
    touch one session concurrently -- which ``niquests`` does not guarantee is safe. The
    authority GETs are stateless and read-only, so nothing is lost by not sharing one session
    across threads. Retry configuration is identical in every thread (see ``_authority_session``).
    """
    session = getattr(_authority_local, "session", None)
    if session is None:
        session = _authority_session()
        _authority_local.session = session
    return session


def _canonical_orcid(value: Any) -> Any:
    """ORCID iD as E-Link stores it: no ``https://orcid.org/`` prefix and no hyphens."""
    if not isinstance(value, str):
        return value
    return value.strip().removeprefix("https://orcid.org/").replace("-", "").upper()


def _canonical_ror(value: Any) -> Any:
    """ROR id as E-Link stores it: the bare id, without ``https://ror.org/``."""
    if not isinstance(value, str):
        return value
    return value.strip().removeprefix("https://ror.org/")


# E-Link rewrites these values on write (observed in the review environment), so they are
# compared in canonical form; otherwise a retried revision would never look applied.
_CANONICAL: dict[str, Any] = {"orcid": _canonical_orcid, "ror_id": _canonical_ror}


def _matches(current: Any, desired: Any) -> bool:
    """Whether ``current`` (as stored by E-Link) already holds ``desired``.

    Both are JSON-compatible values. Dicts match when every key of ``desired`` matches in
    ``current`` (keys E-Link fills in that the caller did not set are ignored); lists match
    item by item and must have the same length; anything else compares by equality. Values
    E-Link rewrites on write (``orcid``, ``ror_id``) are compared in canonical form.
    """
    if isinstance(desired, dict):
        if not isinstance(current, dict):
            return False
        for key, value in desired.items():
            canonical = _CANONICAL.get(key)
            if canonical is not None:
                if canonical(current.get(key)) != canonical(value):
                    return False
            elif not _matches(current.get(key), value):
                return False
        return True
    if isinstance(desired, list):
        return (
            isinstance(current, list)
            and len(current) == len(desired)
            and all(_matches(c, d) for c, d in zip(current, desired))
        )
    return current == desired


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
        # Store authority names for the duration of the client so we can avoid repeated requests
        self._authority_names_cache: dict[str, list[str]] = {}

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
        """Base URL of the E-Link API this client talks to."""
        return self.elink.target

    def query_records(self, **params: Any) -> Query:
        """Query E-Link for records matching the given search parameters.

        Args:
            **params: E-Link query parameters (e.g. ``title=...``, ``product_type=...``).
                See the E-Link ``getRecords`` operation for the allowed set. With none,
                iterates all accessible records.

        Returns:
            An iterable :class:`elinkapi.query.Query` yielding one
            :class:`~elinkapi.record.RecordResponse` at a time, fetching further pages as
            needed.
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
        submits the record. ``site_unique_id`` must be namespaced per system
        (``core-sub:<base32>``, ``contribs:<base32>``, or a bare material id such as
        ``mp-149``) so lookups cannot collide across the systems sharing the OSTI account.
        Build it with `core_submission_site_id`, `contribs_site_id` or `material_site_id`.

        If the submission is rejected with a ``409`` because another writer created the
        record first, that record is looked up and returned instead.

        Args:
            record: A fully constructed `elinkapi.Record` whose ``site_unique_id``
                is set. Submitted verbatim when no existing record is found.
            state: State to submit a newly created record in, forwarded to
                `submit_new_record`. Defaults to ``"submit"``; ignored when an
                existing record is found.

        Returns:
            The existing record if exactly one matches ``site_unique_id`` (including one
            found after a ``409``), otherwise the response for the record just created.

        Raises:
            ValueError: If ``record.site_unique_id`` is unset, empty, or not a
                well-formed namespaced id (see :func:`mp_cite.models.validate_site_unique_id`).
            RuntimeError: If more than one record already matches ``site_unique_id`` (the
                namespacing scheme is meant to make this impossible, so it signals a data
                problem rather than a normal outcome), or if the submission returned ``409``
                but the follow-up lookup did not find exactly one match.
        """
        # TODO: remove when elinkapi is updated
        if record.site_unique_id is None:
            raise ValueError("Record must have `site_unique_id` defined")

        site_unique_id = validate_site_unique_id(record.site_unique_id)

        matches = self._exact_matches(site_unique_id)
        if len(matches) > 1:
            log.warning(
                "find_or_create.duplicate_matches",
                site_unique_id=site_unique_id,
                match_count=len(matches),
                osti_ids=[getattr(m, "osti_id", None) for m in matches],
            )
            raise RuntimeError(
                f"{len(matches)} records already match site_unique_id {site_unique_id!r}; "
                "expected at most one. Resolve the duplicates in E-Link before minting."
            )
        if matches:
            log.info(
                "find_or_create.found_existing",
                site_unique_id=site_unique_id,
                osti_id=getattr(matches[0], "osti_id", None),
            )
            return matches[0]

        try:
            created = self.submit_new_record(record, state=state)
        except ConflictException:
            # if site_unique_id is already taken, adopt it instead of trying to create another record
            adopted = self._exact_matches(site_unique_id)
            if len(adopted) == 1:
                # Another writer created the record between our lookup and POST; adopt theirs.
                log.info(
                    "find_or_create.adopted_on_conflict",
                    site_unique_id=site_unique_id,
                    osti_id=getattr(adopted[0], "osti_id", None),
                )
                return adopted[0]
            log.warning(
                "find_or_create.conflict_unresolved",
                site_unique_id=site_unique_id,
                match_count=len(adopted),
            )
            raise RuntimeError(
                f"POST for site_unique_id {site_unique_id!r} returned 409, but the follow-up "
                f"lookup found {len(adopted)} exact matches (expected exactly one). Resolve "
                "the state in E-Link before retrying."
            ) from None
        log.info(
            "find_or_create.created",
            site_unique_id=site_unique_id,
            osti_id=getattr(created, "osti_id", None),
            state=state,
        )
        return created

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

        The pre-check `update_record` runs on every call. A record may be revised from any
        settled state, but not while OSTI is actively releasing it.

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

    @validate_call
    def update_record(
        self,
        osti_id: OstiID,
        changes: RecordUpdate | None = None,
        *,
        append: RecordAppend | None = None,
        state: Literal["save", "submit"],
        edit_reason: str | None = None,
    ) -> RecordResponse:
        """Revise an existing record: set fields, append to lists, and/or change its state.

        Args:
            osti_id: OSTI ID of the record to revise.
            changes: Fields to set. A list field set here replaces the whole list.
            append: Items to add to the end of list fields.
            state: ``"submit"`` or ``"save"``; keyword-only and required.
            edit_reason: Revision reason recorded on the revision, e.g. the pipeline's
                publish id. Changes when the PATCH is skipped, as described above.

        Returns:
            The record response for the new revision, or the current record when the
            PATCH was skipped.

        Raises:
            pydantic.ValidationError: If an argument is missing or does not match its
                annotation, e.g. a ``state`` other than ``"save"``/``"submit"``. A
                ``ValueError`` subclass, raised before any request is made.
            ValueError: If ``state="save"`` is used on a released record, a field is in
                both ``changes`` and ``append``, or E-Link returns the record without a
                ``workflow_status``.
            RuntimeError: If the record is mid-release (``SR``/``SO``).
            OstiReleaseFailed: If the record already failed (``SF``/``SX``) and this exact
                submission -- the same applied content and an ``edit_reason`` already recorded
                on some revision -- already ran, so resubmitting it would just fail again.
        """
        to_set = changes.model_dump(mode="json", exclude_unset=True) if changes else {}
        to_append = (
            {
                k: v
                for k, v in append.model_dump(mode="json", exclude_none=True).items()
                if v
            }
            if append
            else {}
        )
        overlap = set(to_set) & set(to_append)
        if overlap:
            raise ValueError(
                f"Fields {sorted(overlap)} are in both `changes` and `append`; set a "
                "field or append to it, not both."
            )

        record = self.get_record(osti_id)

        # TODO: remove when elinkapi is updated
        if record.workflow_status is None:
            raise ValueError("Record must have `workflow_status` defined")
        self._raise_if_transient(osti_id, record.workflow_status)
        if state == "save" and record.workflow_status == WorkflowStatus.Released.value:
            raise ValueError(
                f"Record {osti_id} is released; a 'save' revision of a released record is "
                "unsafe (ProgramBook A7). Use state='submit'."
            )

        current = record.model_dump(mode="json", include={*to_set, *to_append})

        # Drop appended items the record already holds.
        new_items: dict[str, list[Any]] = {}
        for field, items in to_append.items():
            held = current[field] or []
            fresh = [
                item
                for item in items
                if not any(_matches(existing, item) for existing in held)
            ]
            if fresh:
                new_items[field] = fresh

        content_requested = bool(to_set or to_append)
        content_applied = not new_items and all(
            _matches(current[field], value) for field, value in to_set.items()
        )
        state_reached = record.workflow_status in _STATE_REACHED[state]
        if (
            state_reached
            and content_applied
            and (content_requested or edit_reason is not None)
        ):
            if edit_reason is None or self._has_edit_reason(
                osti_id, record, edit_reason
            ):
                # Idempotent no-op: the record is already in ``state`` with this content
                # (and ``edit_reason``), so skipping avoids stacking a redundant revision.
                log.info(
                    "update_record.skipped",
                    osti_id=osti_id,
                    state=state,
                    workflow_status=record.workflow_status,
                    edit_reason=edit_reason,
                )
                return _as_response(record)

        # Raise if failed record (with the same edit_reason) gets resubmitted
        if (
            record.workflow_status in _FAILED_STATUSES
            and content_applied
            and edit_reason is not None
            and self._has_edit_reason(osti_id, record, edit_reason)
        ):
            log.warning(
                "update_record.resubmit_failed",
                osti_id=osti_id,
                workflow_status=record.workflow_status,
                edit_reason=edit_reason,
            )
            raise OstiReleaseFailed(
                osti_id, record.workflow_status, _latest_audit_message(record)
            )

        operations: list[dict[str, Any]] = [
            {"op": "add", "path": f"/{field}", "value": value}
            for field, value in to_set.items()
        ]
        for field, items in new_items.items():
            if current[field]:
                # RFC 6902 append-to-end: the server appends, so items another writer
                # added since our fetch are kept.
                operations.extend(
                    {"op": "add", "path": f"/{field}/-", "value": item}
                    for item in items
                )
            else:
                # ``/-`` needs an existing array; create it.
                operations.append({"op": "add", "path": f"/{field}", "value": items})
        if edit_reason is not None:
            operations.append(
                {"op": "add", "path": "/edit_reason", "value": edit_reason}
            )

        log.info(
            "update_record.patched",
            osti_id=osti_id,
            state=state,
            workflow_status=record.workflow_status,
            edit_reason=edit_reason,
            set_fields=sorted(to_set),
            append_fields=sorted(new_items),
            operations=len(operations),
        )
        return self.elink.patch_json(osti_id, operations, state=state)

    def append_to_record(
        self,
        osti_id: OstiID,
        append: RecordAppend,
        *,
        state: Literal["save", "submit"],
        edit_reason: str | None = None,
    ) -> RecordResponse:
        """Add items to the end of a record's lists; shorthand for `update_record`.

        Example, adding the ``IsDescribedBy`` relation in a publish run::

            client.append_to_record(
                osti_id,
                RecordAppend(related_identifiers=[RelatedIdentifier(
                    type="URL", relation="IsDescribedBy", value=isaac_url)]),
                state="submit",
                edit_reason=publish_id,
            )

        Args:
            osti_id: OSTI ID of the record to revise.
            append: Items to add. Items the record already holds are skipped.
            state: ``"submit"`` or ``"save"``; keyword-only and required.
            edit_reason: Revision reason, as in `update_record`.

        Returns:
            As `update_record`.

        Raises:
            pydantic.ValidationError, ValueError, RuntimeError: As `update_record`.
        """
        return self.update_record(
            osti_id, append=append, state=state, edit_reason=edit_reason
        )

    def _has_edit_reason(
        self, osti_id: OstiID, record: Record, edit_reason: str
    ) -> bool:
        """Whether the current revision or an earlier one carries ``edit_reason``.

        Args:
            osti_id: OSTI ID of the record.
            record: The record as currently held by E-Link.
            edit_reason: The revision reason to look for.

        Returns:
            Whether any revision carries ``edit_reason``.
        """
        if getattr(record, "edit_reason", None) == edit_reason:
            log.debug(
                "update_record.revision_walk",
                osti_id=osti_id,
                edit_reason=edit_reason,
                found=True,
                revisions_fetched=0,
                source="current",
            )
            return True
        current_revision = getattr(record, "revision", None)
        numbers = sorted(
            {rev.revision for rev in self.elink.get_all_revisions(osti_id)},
            reverse=True,
        )
        fetched = 0
        found = False
        for number in numbers:
            if number == current_revision:
                continue  # already checked above
            fetched += 1
            past = self.elink.get_revision_by_number(osti_id, number)
            if getattr(past, "edit_reason", None) == edit_reason:
                found = True
                break
        log.debug(
            "update_record.revision_walk",
            osti_id=osti_id,
            edit_reason=edit_reason,
            found=found,
            revisions_fetched=fetched,
            revisions_total=len(numbers),
            source="history",
        )
        return found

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
                log.warning(
                    "release_status.doi_missing",
                    osti_id=osti_id,
                    workflow_status=status,
                )
                raise OstiDoiMissing(osti_id)
            log.info(
                "release_status.released",
                osti_id=osti_id,
                doi=getattr(record, "doi", None),
            )
            return _as_response(record)
        if status in _PENDING_STATUSES:
            # Logged at debug: a polling caller hits this on every attempt until release.
            log.debug("release_status.pending", osti_id=osti_id, workflow_status=status)
            raise OstiReleasePending(osti_id, status)
        if status in _FAILED_STATUSES:
            log.warning(
                "release_status.failed", osti_id=osti_id, workflow_status=status
            )
            raise OstiReleaseFailed(osti_id, status, _latest_audit_message(record))
        log.warning("release_status.unknown", osti_id=osti_id, workflow_status=status)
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

    def _authority_get(self, path: str, *, timeout: float = 30.0) -> niquests.Response:
        """GET a read-only E-Link authority/validation endpoint relative to ``self.target``.

        Retries ``408``, ``500``, ``502``, ``503`` and ``504`` responses and connection
        failures up to 5 times, with backoff.

        Args:
            path: Path under the E-Link API base (e.g. ``"validation/contract/<value>"``),
                without a leading slash.
            timeout: Timeout in seconds for each attempt.

        Returns:
            The raw :class:`niquests.Response`, including a retried status that persists after
            the last retry.

        Raises:
            niquests.ConnectionError: If E-Link stays unreachable after the last retry.
        """
        url = f"{self.target.rstrip('/')}/{path}"
        return _get_authority_session().get(url, timeout=timeout)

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
            niquests.HTTPError: For other non-success responses, including a retried status
                that persists after the last retry.
            niquests.ConnectionError: If E-Link stays unreachable after the last retry.
        """
        response = self._authority_get(f"validation/contract/{quote(value, safe='')}")
        if response.status_code == http.HTTPStatus.BAD_REQUEST:
            raise ValueError(
                f"OSTI does not recognize contract number {value!r} (400 from the contract "
                "validator). Note CN_NONDOE awards such as EDCBEE are rejected here by design."
            )
        response.raise_for_status()
        # The one documented normalization is dropping a leading ``DE-``; apply it so the
        # returned value is the canonical contract number to write on the record.
        canonical = value[3:] if value[:3].upper() == "DE-" else value
        return canonical

    def _authority_names(self, kind: Literal["sponsor", "research"]) -> list[str]:
        """Canonical organization names for an E-Link authority list, cached per client.

        ``kind`` selects the endpoint: ``"sponsor"`` fetches
        ``GET /authority/sponsororganizations`` and ``"research"`` fetches
        ``GET /authority/researchorganizations``.

        Raises:
            niquests.HTTPError: For a non-success response, including a retried status that
                persists after the last retry.
            niquests.ConnectionError: If E-Link stays unreachable after the last retry.
            pydantic.ValidationError: If the response is not a list of ``{code, name}`` entries.
        """
        cached = self._authority_names_cache.get(kind)
        if cached is not None:
            return cached
        path = {
            "sponsor": "authority/sponsororganizations",
            "research": "authority/researchorganizations",
        }[kind]
        response = self._authority_get(path)
        response.raise_for_status()
        names = [org.name for org in _AUTHORITY_LIST.validate_python(response.json())]
        self._authority_names_cache[kind] = names
        return names

    def resolve_organization(
        self, name: str, kind: Literal["sponsor", "research"]
    ) -> str:
        """Confirm an organization ``name`` against an E-Link authority list.

        ``kind`` selects the authority: ``"sponsor"`` queries
        ``GET /authority/sponsororganizations`` (a SPONSOR org) and ``"research"`` queries
        ``GET /authority/researchorganizations`` (a RESEARCHING org). Matching ignores case
        and surrounding whitespace, and tries three rules in order: an exact match, a name
        that starts with ``name``, then a name that contains it. The first rule with any match
        decides; if it matches more than one name, that is an error rather than a reason to try
        the next rule.

        Args:
            name: The organization name to resolve.
            kind: Which authority to resolve against.

        Returns:
            The canonical organization name as E-Link spells it.

        Raises:
            ValueError: If no authoritative organization matches ``name``, or more than one
                does.
            pydantic.ValidationError: If the response is not a list of ``{code, name}``
                entries. A ``ValueError`` subclass.
            niquests.HTTPError: For a non-success response, including a retried status that
                persists after the last retry.
            niquests.ConnectionError: If E-Link stays unreachable after the last retry.
        """
        candidates = self._authority_names(kind)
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
