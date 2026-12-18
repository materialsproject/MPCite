"""Tests for the structured-logging instrumentation in core.py (M2 observability).

These pin the decision events a pipeline audits after an unsupervised run — created vs
adopted vs found on mint, patched vs skipped on revise, the revision walk, and release
polling — using ``structlog.testing.capture_logs`` so no global structlog configuration
is required. The in-memory ``_FakeElink`` fakes are reused from ``core_test`` to drive each
code path exactly as the behavioural tests do; here we assert only the emitted log events.
"""

import pytest
from elinkapi.exceptions import ConflictException
from structlog.testing import capture_logs

from mp_cite import OstiClient, RecordUpdate
from tests.core_test import (
    _SID,
    _FakeElink,
    _FakeQuery,
    _real_record,
    _rec,
)


def _events(entries):
    """Map captured log entries by their ``event`` name for easy assertion."""
    return {entry["event"]: entry for entry in entries}


# --- find_or_create ----------------------------------------------------------------


def test_logs_found_existing():
    existing = _rec(_SID, osti_id=11)
    osti = OstiClient(_FakeElink(query_result=_FakeQuery([existing])))

    with capture_logs() as logs:
        osti.find_or_create(_rec(_SID))

    event = _events(logs)["find_or_create.found_existing"]
    assert event["osti_id"] == 11
    assert event["site_unique_id"] == _SID
    assert event["log_level"] == "info"


def test_logs_created_when_absent():
    created = _rec(_SID, osti_id=22)
    osti = OstiClient(_FakeElink(query_result=_FakeQuery([]), created=created))

    with capture_logs() as logs:
        osti.find_or_create(_rec(_SID), state="save")

    event = _events(logs)["find_or_create.created"]
    assert event["osti_id"] == 22
    assert event["state"] == "save"
    assert event["log_level"] == "info"


def test_logs_adopted_on_conflict():
    existing = _rec(_SID, osti_id=33)
    elink = _FakeElink(
        query_results=[_FakeQuery([]), _FakeQuery([existing])],
        post_raises=ConflictException("duplicate site_unique_id"),
    )

    with capture_logs() as logs:
        OstiClient(elink).find_or_create(_rec(_SID))

    event = _events(logs)["find_or_create.adopted_on_conflict"]
    assert event["osti_id"] == 33
    assert event["log_level"] == "info"


def test_logs_warning_on_duplicate_matches():
    dupes = [_rec(_SID, osti_id=1), _rec(_SID, osti_id=2)]
    osti = OstiClient(_FakeElink(query_result=_FakeQuery(dupes)))

    with capture_logs() as logs:
        with pytest.raises(RuntimeError):
            osti.find_or_create(_rec(_SID))

    event = _events(logs)["find_or_create.duplicate_matches"]
    assert event["match_count"] == 2
    assert event["log_level"] == "warning"


# --- update_record: patched vs skipped ---------------------------------------------


def test_logs_patched():
    elink = _FakeElink(statuses=["SA"])

    with capture_logs() as logs:
        OstiClient(elink).update_record(
            42, RecordUpdate(title="New"), state="submit", edit_reason="pub-1"
        )

    event = _events(logs)["update_record.patched"]
    assert event["osti_id"] == 42
    assert event["state"] == "submit"
    assert event["edit_reason"] == "pub-1"
    assert event["set_fields"] == ["title"]
    assert event["log_level"] == "info"


def test_logs_skipped_when_already_applied():
    record = _real_record(edit_reason="pub-1", description="X", revision=3)
    elink = _FakeElink(single_record=record, revisions={1: None, 2: None, 3: record})

    with capture_logs() as logs:
        OstiClient(elink).update_record(
            7, RecordUpdate(description="X"), state="submit", edit_reason="pub-1"
        )

    assert elink.patch_calls == []  # the behaviour the log documents
    event = _events(logs)["update_record.skipped"]
    assert event["osti_id"] == 7
    assert event["edit_reason"] == "pub-1"
    assert event["log_level"] == "info"


def test_logs_revision_walk_at_debug():
    # Values match; the current revision carries another reason, but an older one carries
    # pub-1, so the walk fetches history and reports found=True at debug.
    current = _real_record(edit_reason="manual fix", description="X", revision=3)
    elink = _FakeElink(
        single_record=current,
        revisions={
            1: _real_record(edit_reason="create"),
            2: _real_record(edit_reason="pub-1"),
            3: current,
        },
    )

    with capture_logs() as logs:
        OstiClient(elink).update_record(
            7, RecordUpdate(description="X"), state="submit", edit_reason="pub-1"
        )

    event = _events(logs)["update_record.revision_walk"]
    assert event["found"] is True
    assert event["source"] == "history"
    assert event["log_level"] == "debug"


# --- release_status ----------------------------------------------------------------


def test_logs_released():
    osti = OstiClient(_FakeElink(statuses=["R"]))

    with capture_logs() as logs:
        osti.release_status(999)

    event = _events(logs)["release_status.released"]
    assert event["osti_id"] == 999
    assert event["doi"] == "10.17188/mpcontribs/1"
    assert event["log_level"] == "info"


@pytest.mark.parametrize("failure", ["SF", "SX"])
def test_logs_release_failed_at_warning(failure):
    osti = OstiClient(_FakeElink(single_record=_real_record(workflow_status=failure)))

    with capture_logs() as logs:
        with pytest.raises(Exception):
            osti.release_status(7)

    event = _events(logs)["release_status.failed"]
    assert event["workflow_status"] == failure
    assert event["log_level"] == "warning"


def test_logs_release_pending_at_debug():
    osti = OstiClient(_FakeElink(statuses=["SV"]))

    with capture_logs() as logs:
        with pytest.raises(Exception):
            osti.release_status(7)

    event = _events(logs)["release_status.pending"]
    assert event["workflow_status"] == "SV"
    assert event["log_level"] == "debug"
