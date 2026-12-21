"""Offline tests for core.py logic, using tiny in-memory fakes (no network dep)."""

from datetime import datetime
from types import SimpleNamespace

import pytest
from elinkapi import Organization, Person, Record, RelatedIdentifier
from elinkapi.auditlogs import AuditLog
from elinkapi.exceptions import ConflictException
from elinkapi.record import RecordResponse
from pydantic import ValidationError

from mp_cite import (
    OstiClient,
    OstiDoiMissing,
    OstiReleaseFailed,
    OstiReleasePending,
    OstiUnknownStatus,
    RecordAppend,
    RecordUpdate,
    contribs_site_id,
)
from mp_cite.settings import PROD_ENDPOINT, REVIEW_ENDPOINT, ElinkSettings


def _rec(site_unique_id, **extra):
    """A record stand-in carrying a site_unique_id (what find_or_create filters on)."""
    return SimpleNamespace(site_unique_id=site_unique_id, **extra)


class _FakeQuery:
    """Stand-in for elinkapi.query.Query: an iterable over the records in the result page.

    find_or_create iterates the query and filters client-side for an exact site_unique_id
    match (the real query parameter can substring-match), so the fake only needs to be
    iterable over records that carry a ``site_unique_id``.
    """

    def __init__(self, data):
        self.data = list(data)

    def __iter__(self):
        return iter(self.data)


class _FakeElink:
    """Minimal fake of the elinkapi.Elink surface OstiClient calls."""

    def __init__(
        self,
        *,
        statuses=None,
        query_result=None,
        query_results=None,
        created=None,
        post_raises=None,
        single_record=None,
        revisions=None,
    ):
        # release_status / wait_for_release: a queue of workflow_status values, in order.
        self._statuses = list(statuses or [])
        # update_record: a prebuilt record get_single_record returns every call.
        self._single_record = single_record
        # Revision history: {revision_number: record}, for the edit_reason walk.
        self._revisions = dict(revisions or {})
        # find_or_create: the Query returned per call. ``query_results`` is a sequence consumed
        # one per query_records call (clamped at the last), for flows that look up twice (e.g.
        # the 409 adopt path); ``query_result`` is a single Query returned every call.
        self._query_results = list(query_results) if query_results is not None else None
        self._query_result = query_result
        self._created = created
        # When set, the first post_new_record raises this (e.g. a 409 ConflictException).
        self._post_raises = post_raises
        self.post_calls = []
        self.query_calls = []
        self.patch_calls = []
        self.revision_fetches = []

    def get_single_record(self, osti_id):
        if self._single_record is not None:
            return self._single_record
        status = self._statuses.pop(0)
        return _real_record(
            osti_id=osti_id,
            workflow_status=status,
            doi="10.17188/mpcontribs/1" if status == "R" else None,
        )

    def get_all_revisions(self, osti_id):
        return [SimpleNamespace(revision=n) for n in self._revisions]

    def get_revision_by_number(self, osti_id, number):
        self.revision_fetches.append(number)
        return self._revisions[number]

    def query_records(self, **kwargs):
        self.query_calls.append(kwargs)
        if self._query_results is not None:
            result = self._query_results[0]
            if len(self._query_results) > 1:
                self._query_results.pop(0)
            return result
        return self._query_result

    def post_new_record(self, record, state):
        self.post_calls.append((record, state))
        if self._post_raises is not None:
            exc, self._post_raises = self._post_raises, None
            raise exc
        return self._created

    def patch_json(self, osti_id, jsonpatch, state):
        self.patch_calls.append((osti_id, jsonpatch, state))
        return SimpleNamespace(osti_id=osti_id)


def _real_record(*, edit_reason=None, workflow_status="R", osti_id=7, **fields):
    """A real RecordResponse, as E-Link returns it."""
    return RecordResponse(
        osti_id=osti_id,
        product_type="DA",
        title="T",
        edit_reason=edit_reason,
        workflow_status=workflow_status,
        **fields,
    )


# --- release_status / wait_for_release --------------------------------------------


def test_release_status_returns_released_record():
    osti = OstiClient(_FakeElink(statuses=["R"]))

    record = osti.release_status(999)

    assert isinstance(record, RecordResponse)
    assert record.doi == "10.17188/mpcontribs/1"


@pytest.mark.parametrize("pending", ["SA", "SR", "SO", "SV"])
def test_release_status_pending(pending):
    osti = OstiClient(_FakeElink(statuses=[pending]))

    with pytest.raises(OstiReleasePending) as exc:
        osti.release_status(999)
    assert exc.value.status == pending


@pytest.mark.parametrize("failure", ["SF", "SX"])
def test_release_status_failed_carries_audit_message(failure):
    record = _real_record(
        workflow_status=failure,
        audit_logs=[
            AuditLog(
                messages=["old"], status="F", type="V", audit_date=datetime(2026, 1, 1)
            ),
            AuditLog(
                messages=["bad sponsor", "missing email"],
                status="F",
                type="V",
                audit_date=datetime(2026, 2, 1),
            ),
        ],
    )
    osti = OstiClient(_FakeElink(single_record=record))

    with pytest.raises(OstiReleaseFailed) as exc:
        osti.release_status(7)
    assert exc.value.status == failure
    assert exc.value.message == "bad sponsor; missing email"  # the latest log only


def test_release_status_released_without_doi():
    osti = OstiClient(_FakeElink(single_record=_real_record(workflow_status="R")))

    with pytest.raises(OstiDoiMissing):
        osti.release_status(7)


def test_release_status_unknown_status():
    osti = OstiClient(_FakeElink(single_record=_real_record(workflow_status="ZZ")))

    with pytest.raises(OstiUnknownStatus):
        osti.release_status(7)


def test_wait_for_release_returns_when_released(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda *_: None)
    osti = OstiClient(_FakeElink(statuses=["SV", "SR", "R"]))

    record = osti.wait_for_release(999, interval=0.0)

    assert record.workflow_status == "R"
    assert record.osti_id == 999


@pytest.mark.parametrize("failure", ["SF", "SX"])
def test_wait_for_release_raises_on_terminal_failure(monkeypatch, failure):
    monkeypatch.setattr("time.sleep", lambda *_: None)
    osti = OstiClient(_FakeElink(statuses=["SV", failure]))

    with pytest.raises(OstiReleaseFailed):
        osti.wait_for_release(999, interval=0.0)


def test_wait_for_release_times_out(monkeypatch):
    monkeypatch.setattr("time.sleep", lambda *_: None)
    # never reaches "R"; timeout=0 trips the deadline on the first poll
    osti = OstiClient(_FakeElink(statuses=["SV", "SV", "SV"]))

    with pytest.raises(TimeoutError):
        osti.wait_for_release(999, timeout=0.0, interval=0.0)


# --- find_or_create ----------------------------------------------------------------

_SID = contribs_site_id("proj_a")


def test_find_or_create_creates_when_absent():
    created = _rec(_SID, osti_id=1)
    elink = _FakeElink(query_result=_FakeQuery([]), created=created)
    osti = OstiClient(elink)
    record = _rec(_SID)

    result = osti.find_or_create(record, state="save")

    assert result is created
    assert elink.post_calls == [(record, "save")]
    assert elink.query_calls == [{"site_unique_id": _SID}]


def test_find_or_create_returns_existing_without_posting():
    existing = _rec(_SID, osti_id=42)
    elink = _FakeElink(query_result=_FakeQuery([existing]))
    osti = OstiClient(elink)

    result = osti.find_or_create(_rec(_SID))

    assert result is existing
    assert elink.post_calls == []  # no write when a record already exists


def test_find_or_create_ignores_substring_matches():
    # The site_unique_id query can substring-match; only an *exact* match counts, so near
    # matches must not be adopted -- the record is created (ProgramBook F.10, assumption A5).
    near_misses = _FakeQuery([_rec(_SID + "x", osti_id=7), _rec("x" + _SID, osti_id=8)])
    created = _rec(_SID, osti_id=1)
    elink = _FakeElink(query_result=near_misses, created=created)
    osti = OstiClient(elink)

    result = osti.find_or_create(_rec(_SID))

    assert result is created
    assert len(elink.post_calls) == 1  # created, because no exact match existed


def test_find_or_create_raises_on_duplicate_matches():
    dupes = [_rec(_SID, osti_id=1), _rec(_SID, osti_id=2)]
    elink = _FakeElink(query_result=_FakeQuery(dupes))
    osti = OstiClient(elink)

    with pytest.raises(RuntimeError):
        osti.find_or_create(_rec(_SID))
    assert elink.post_calls == []


def test_find_or_create_adopts_existing_on_conflict():
    # First lookup finds nothing, so it POSTs; the POST 409s (id already taken by a racing
    # create), so the follow-up lookup adopts the now-existing record (idempotent creation).
    existing = _rec(_SID, osti_id=99)
    elink = _FakeElink(
        query_results=[_FakeQuery([]), _FakeQuery([existing])],
        post_raises=ConflictException("duplicate site_unique_id"),
    )
    osti = OstiClient(elink)

    result = osti.find_or_create(_rec(_SID))

    assert result is existing
    assert len(elink.post_calls) == 1  # the POST that 409'd
    assert len(elink.query_calls) == 2  # initial lookup + adopt lookup


def test_find_or_create_conflict_without_match_raises():
    # A 409 whose follow-up lookup still finds nothing is an unresolved inconsistency.
    elink = _FakeElink(
        query_results=[_FakeQuery([]), _FakeQuery([])],
        post_raises=ConflictException("duplicate site_unique_id"),
    )
    osti = OstiClient(elink)

    with pytest.raises(RuntimeError):
        osti.find_or_create(_rec(_SID))


def test_find_or_create_requires_site_unique_id():
    elink = _FakeElink(query_result=_FakeQuery([]))
    osti = OstiClient(elink)

    with pytest.raises(ValueError):
        osti.find_or_create(_rec(None))
    assert elink.query_calls == []  # fails before any lookup


# --- update_record: state, guards, op building -----------------------------------


@pytest.mark.parametrize("settled", ["SA", "SV", "R", "SF", "SX"])
def test_update_record_patches_from_any_settled_state(settled):
    # A released ("R") record revises the same way a draft does: one PATCH, new revision.
    elink = _FakeElink(statuses=[settled])
    osti = OstiClient(elink)

    osti.update_record(42, RecordUpdate(title="New"), state="submit")

    assert elink.patch_calls == [
        (42, [{"op": "add", "path": "/title", "value": "New"}], "submit")
    ]


@pytest.mark.parametrize("transient", ["SR", "SO"])
def test_update_record_rejected_mid_release(transient):
    elink = _FakeElink(statuses=[transient])
    osti = OstiClient(elink)

    with pytest.raises(RuntimeError):
        osti.update_record(42, RecordUpdate(title="New"), state="submit")
    assert elink.patch_calls == []  # never patched while mid-release


def test_update_record_state_is_required():
    osti = OstiClient(_FakeElink(statuses=["SA"]))

    with pytest.raises(ValidationError, match="state"):
        osti.update_record(42, RecordUpdate(title="New"))  # type: ignore[call-arg]


def test_update_record_rejects_unknown_state():
    elink = _FakeElink(statuses=["SA"])

    with pytest.raises(ValidationError, match="state"):
        OstiClient(elink).update_record(42, state="release")  # type: ignore[arg-type]
    assert elink.patch_calls == []


def test_update_record_refuses_save_on_released_record():
    elink = _FakeElink(statuses=["R"])

    with pytest.raises(ValueError, match="released"):
        OstiClient(elink).update_record(42, RecordUpdate(title="New"), state="save")
    assert elink.patch_calls == []


def test_update_record_allows_save_on_draft():
    elink = _FakeElink(statuses=["SA"])

    OstiClient(elink).update_record(42, RecordUpdate(title="New"), state="save")

    assert elink.patch_calls[0][2] == "save"


def test_update_record_state_only_sends_empty_patch():
    # No content and no edit_reason: an empty patch at the state URL only moves the state.
    elink = _FakeElink(statuses=["SA"])

    OstiClient(elink).update_record(42, state="submit")

    assert elink.patch_calls == [(42, [], "submit")]


def test_update_record_dumps_nested_models():
    elink = _FakeElink(statuses=["SA"])
    rel = RelatedIdentifier(type="DOI", relation="IsSupplementTo", value="10.1/x")

    OstiClient(elink).update_record(
        42, RecordUpdate(related_identifiers=[rel]), state="submit"
    )

    (_id, ops, _state) = elink.patch_calls[0]
    assert ops == [
        {
            "op": "add",
            "path": "/related_identifiers",
            "value": [{"type": "DOI", "relation": "IsSupplementTo", "value": "10.1/x"}],
        }
    ]


@pytest.mark.parametrize("model", [RecordUpdate, RecordAppend])
def test_update_models_reject_unknown_fields(model):
    with pytest.raises(ValidationError):
        model(titel="typo")


def test_record_append_has_only_list_fields():
    with pytest.raises(ValidationError):
        RecordAppend(title="not a list field")


# --- update_record: append ----------------------------------------------------------


def _rel(value):
    return RelatedIdentifier(type="DOI", relation="IsSupplementTo", value=value)


def test_append_uses_dash_path_for_new_items_only():
    record = _real_record(
        workflow_status="SA", keywords=["a"], related_identifiers=[_rel("10.1/a")]
    )
    elink = _FakeElink(single_record=record)

    OstiClient(elink).append_to_record(
        7,
        RecordAppend(keywords=["a", "b"], related_identifiers=[_rel("10.1/b")]),
        state="submit",
    )

    (_id, ops, _state) = elink.patch_calls[0]
    assert ops == [
        {"op": "add", "path": "/keywords/-", "value": "b"},  # "a" already held
        {
            "op": "add",
            "path": "/related_identifiers/-",
            "value": {"type": "DOI", "relation": "IsSupplementTo", "value": "10.1/b"},
        },
    ]


def test_append_creates_list_when_absent():
    # ``/-`` needs an existing array, so an empty field is created whole.
    elink = _FakeElink(single_record=_real_record(workflow_status="SA"))

    OstiClient(elink).append_to_record(
        7, RecordAppend(keywords=["a", "b"]), state="submit"
    )

    (_id, ops, _state) = elink.patch_calls[0]
    assert ops == [{"op": "add", "path": "/keywords", "value": ["a", "b"]}]


def test_append_matches_items_ignoring_server_filled_fields():
    # E-Link may fill keys the caller never set (e.g. contributor_type on a person); an
    # item matches when every key the caller set matches.
    held = Person(type="AUTHOR", last_name="Doe", contributor_type="Researcher")
    elink = _FakeElink(single_record=_real_record(workflow_status="SA", persons=[held]))

    OstiClient(elink).append_to_record(
        7,
        RecordAppend(persons=[Person(type="AUTHOR", last_name="Doe")]),
        state="save",
    )

    assert elink.patch_calls == []  # nothing new to append; no empty revision


def test_append_and_changes_on_same_field_raises():
    elink = _FakeElink(statuses=["SA"])

    with pytest.raises(ValueError, match="both"):
        OstiClient(elink).update_record(
            7,
            RecordUpdate(keywords=["x"]),
            append=RecordAppend(keywords=["y"]),
            state="submit",
        )
    assert elink.patch_calls == []


def test_set_and_append_go_out_in_one_patch():
    record = _real_record(workflow_status="R", keywords=["a"], description="OLD")
    elink = _FakeElink(single_record=record)

    OstiClient(elink).update_record(
        7,
        RecordUpdate(description="NEW"),
        append=RecordAppend(keywords=["b"]),
        state="submit",
        edit_reason="pub-1",
    )

    assert len(elink.patch_calls) == 1  # one revision
    (_id, ops, _state) = elink.patch_calls[0]
    assert ops == [
        {"op": "add", "path": "/description", "value": "NEW"},
        {"op": "add", "path": "/keywords/-", "value": "b"},
        {"op": "add", "path": "/edit_reason", "value": "pub-1"},
    ]


# --- update_record: idempotent pre-check (edit_reason) -----------------------------


def test_skips_when_current_revision_has_edit_reason_and_values():
    record = _real_record(edit_reason="pub-1", description="X", revision=3)
    elink = _FakeElink(single_record=record, revisions={1: None, 2: None, 3: record})

    result = OstiClient(elink).update_record(
        7, RecordUpdate(description="X"), state="submit", edit_reason="pub-1"
    )

    assert result is record
    assert elink.patch_calls == []
    assert elink.revision_fetches == []  # settled by the current record alone


def test_patches_when_values_differ_even_with_same_edit_reason():
    record = _real_record(edit_reason="pub-1", description="OLD")
    elink = _FakeElink(single_record=record)

    OstiClient(elink).update_record(
        7, RecordUpdate(description="NEW"), state="submit", edit_reason="pub-1"
    )

    assert len(elink.patch_calls) == 1


def test_walks_older_revisions_for_edit_reason():
    # Values already match, the current revision has another reason (a later edit), but an
    # older revision carries pub-1 -> already applied, skip. Walk is newest-first.
    current = _real_record(edit_reason="manual fix", description="X", revision=3)
    elink = _FakeElink(
        single_record=current,
        revisions={
            1: _real_record(edit_reason="create"),
            2: _real_record(edit_reason="pub-1"),
            3: current,
        },
    )

    OstiClient(elink).update_record(
        7, RecordUpdate(description="X"), state="submit", edit_reason="pub-1"
    )

    assert elink.patch_calls == []
    assert elink.revision_fetches == [2]  # skipped current (3), stopped at the match


def test_patches_when_no_revision_has_edit_reason():
    # Values match but this publish never made a revision -> PATCH, so the publish id
    # lands in OSTI's history.
    current = _real_record(edit_reason="pub-0", description="X", revision=2)
    elink = _FakeElink(
        single_record=current,
        revisions={1: _real_record(edit_reason="create"), 2: current},
    )

    OstiClient(elink).update_record(
        7, RecordUpdate(description="X"), state="submit", edit_reason="pub-1"
    )

    (_id, ops, _state) = elink.patch_calls[0]
    assert {"op": "add", "path": "/edit_reason", "value": "pub-1"} in ops
    assert elink.revision_fetches == [1]


def test_without_edit_reason_patches_changes_and_sends_no_reason():
    elink = _FakeElink(statuses=["R"])

    OstiClient(elink).update_record(7, RecordUpdate(description="NEW"), state="submit")

    (_id, ops, _state) = elink.patch_calls[0]
    assert ops == [{"op": "add", "path": "/description", "value": "NEW"}]


def test_without_edit_reason_skips_when_values_already_held():
    record = _real_record(description="X")
    elink = _FakeElink(single_record=record)

    OstiClient(elink).update_record(7, RecordUpdate(description="X"), state="submit")

    assert elink.patch_calls == []  # nothing to change; no duplicate revision


@pytest.mark.parametrize(
    ("status", "state", "edit_reason"),
    [
        ("SA", "submit", None),  # a draft is submitted
        ("SA", "submit", "pub-1"),
        ("SF", "submit", None),  # a failed record with no publish id is resubmitted
        ("SX", "submit", None),
        ("SV", "save", None),
        ("SV", "save", "pub-1"),
    ],
)
def test_patches_when_only_the_state_differs(status, state, edit_reason):
    # Values and edit_reason are already on the record, but it is not in the requested
    # state: skipping would silently ignore ``state``. (A failed record whose exact publish
    # already ran is handled separately -- see test_failed_record_unchanged_raises.)
    record = _real_record(
        workflow_status=status, description="X", edit_reason="pub-1", revision=1
    )
    elink = _FakeElink(single_record=record, revisions={1: record})

    OstiClient(elink).update_record(
        7, RecordUpdate(description="X"), state=state, edit_reason=edit_reason
    )

    assert [call[2] for call in elink.patch_calls] == [state]


@pytest.mark.parametrize("status", ["SF", "SX"])
def test_failed_record_unchanged_raises(status):
    # The exact publish already ran and failed: content already applied and this edit_reason
    # is on a revision. Resubmitting the identical record would only reproduce the failure, so
    # raise rather than make another doomed revision on every retry.
    record = _real_record(
        workflow_status=status,
        description="X",
        edit_reason="pub-1",
        revision=1,
        audit_logs=[
            AuditLog(
                messages=["bad sponsor"],
                status="F",
                type="V",
                audit_date=datetime(2026, 2, 1),
            ),
        ],
    )
    elink = _FakeElink(single_record=record, revisions={1: record})

    with pytest.raises(OstiReleaseFailed) as exc:
        OstiClient(elink).update_record(
            7, RecordUpdate(description="X"), state="submit", edit_reason="pub-1"
        )

    assert exc.value.status == status
    assert exc.value.message == "bad sponsor"  # carries E-Link's latest audit text
    assert elink.patch_calls == []  # no revision attempted


@pytest.mark.parametrize("status", ["SF", "SX"])
def test_failed_record_resubmitted_when_content_changed(status):
    # A genuine fix: the record failed, but the new value is not yet applied. Resubmit it.
    record = _real_record(
        workflow_status=status, description="old", edit_reason="pub-1", revision=1
    )
    elink = _FakeElink(single_record=record, revisions={1: record})

    OstiClient(elink).update_record(
        7, RecordUpdate(description="new"), state="submit", edit_reason="pub-1"
    )

    assert [call[2] for call in elink.patch_calls] == ["submit"]


@pytest.mark.parametrize("status", ["SF", "SX"])
def test_failed_record_resubmitted_for_new_publish(status):
    # Same content, but a publish id not yet on any revision -> a fresh attempt, so resubmit.
    record = _real_record(
        workflow_status=status, description="X", edit_reason="pub-1", revision=1
    )
    elink = _FakeElink(single_record=record, revisions={1: record})

    OstiClient(elink).update_record(
        7, RecordUpdate(description="X"), state="submit", edit_reason="pub-2"
    )

    assert [call[2] for call in elink.patch_calls] == ["submit"]


def test_edit_reason_only_submits_draft_already_carrying_it():
    record = _real_record(workflow_status="SA", edit_reason="pub-1")
    elink = _FakeElink(single_record=record)

    OstiClient(elink).update_record(7, state="submit", edit_reason="pub-1")

    assert [call[2] for call in elink.patch_calls] == ["submit"]


def test_append_of_held_item_submits_draft_without_adding_it_again():
    record = _real_record(workflow_status="SA", keywords=["a"])
    elink = _FakeElink(single_record=record)

    OstiClient(elink).append_to_record(7, RecordAppend(keywords=["a"]), state="submit")

    assert elink.patch_calls == [(7, [], "submit")]


@pytest.mark.parametrize(
    ("status", "state"), [("SA", "save"), ("SV", "submit"), ("R", "submit")]
)
def test_skips_when_state_is_already_reached(status, state):
    record = _real_record(workflow_status=status, description="X", edit_reason="pub-1")
    elink = _FakeElink(single_record=record)

    OstiClient(elink).update_record(
        7, RecordUpdate(description="X"), state=state, edit_reason="pub-1"
    )

    assert elink.patch_calls == []


def test_skip_returns_record_response_for_plain_record():
    record = Record(
        product_type="DA", title="T", workflow_status="R", edit_reason="pub-1"
    )
    elink = _FakeElink(single_record=record)

    result = OstiClient(elink).update_record(
        7, RecordUpdate(title="T"), state="submit", edit_reason="pub-1"
    )

    assert isinstance(result, RecordResponse)
    assert result.edit_reason == "pub-1"


@pytest.mark.parametrize("transient", ["SR", "SO"])
def test_mid_release_rejected_even_with_edit_reason(transient):
    # The mid-release guard runs before the idempotency check.
    record = _real_record(
        edit_reason="pub-1", workflow_status=transient, description="X"
    )
    elink = _FakeElink(single_record=record)

    with pytest.raises(RuntimeError):
        OstiClient(elink).update_record(
            7, RecordUpdate(description="X"), state="submit", edit_reason="pub-1"
        )
    assert elink.patch_calls == []


# --- constructors + target property (offline: build client, make no request) -------


def _settings() -> ElinkSettings:
    """Hermetic settings with dummy tokens so no ambient env/.env credentials leak in."""
    return ElinkSettings(
        review_api_token="review-token",
        api_token="prod-token",
        review_endpoint=REVIEW_ENDPOINT,
        endpoint=PROD_ENDPOINT,
    )


def test_for_review_targets_review_endpoint():
    client = OstiClient.for_review(settings=_settings())

    assert isinstance(client, OstiClient)
    assert client.target == REVIEW_ENDPOINT
    assert client.elink.token == "review-token"


def test_for_production_targets_production_endpoint():
    """for_production builds a prod-pointed client — construction only, never submits."""
    client = OstiClient.for_production(settings=_settings())

    assert client.target == PROD_ENDPOINT
    assert client.elink.token == "prod-token"


def test_target_property_delegates_to_elink():
    # The property is a thin pass-through to the wrapped client's target.
    elink = SimpleNamespace(target="https://example.test/elink2api/")
    assert OstiClient(elink).target == "https://example.test/elink2api/"


def test_skip_tolerates_elink_rewritten_orcid_and_ror():
    # E-Link stores ORCIDs without hyphens and ROR ids bare; a retry must still look applied.
    stored = _real_record(
        edit_reason="pub-1",
        persons=[Person(type="AUTHOR", last_name="Doe", orcid="0000000218250097")],
        organizations=[Organization(type="RESEARCHING", ror_id="02jbv0t02")],
    )
    elink = _FakeElink(single_record=stored)

    OstiClient(elink).update_record(
        7,
        RecordUpdate(
            persons=[
                Person(type="AUTHOR", last_name="Doe", orcid="0000-0002-1825-0097")
            ],
            organizations=[
                Organization(type="RESEARCHING", ror_id="https://ror.org/02jbv0t02")
            ],
        ),
        state="submit",
        edit_reason="pub-1",
    )

    assert elink.patch_calls == []
