import os

import pytest
from elinkapi.record import RecordResponse

from mp_cite import (
    ContribsDoiRequest,
    Identifier,
    Organization,
    Person,
)

# TODO: Write tests that verify our usage of Elink is correct,
#       and make sure any upstream breaking changes get caught
#       here when version upgrades happen

# 1. general query logic + params that we use regularly?
# 2. make sure we can submit a correctly templated dataset submission
# 3. make sure record updates work
# 4. deleting records?
# 5+. test any other surfaces of the Elink api that we interact with


def _submittable_contribs_request(**overrides) -> ContribsDoiRequest:
    """Build a ContribsDoiRequest that passes OSTI's submit-time validation.

    At ``state="submit"`` (but not ``state="save"``) OSTI requires a RESEARCHING
    organization and a DOE contract number on a SPONSOR organization. Per the contribs

    contract, each contributor supplies their *own* DOE award (distinct from the MP core
    contract); the award below stands in for a contributor-provided grant number.

    Args:
        **overrides: Field overrides (e.g. ``title``, ``site_url``) merged over the
            defaults, so each test can vary the record without repeating the funder
            scaffolding.
    """
    kwargs = dict(
        title="mp_cite integration test — contributed dataset",
        site_url="https://contribs.materialsproject.org/projects/mp_cite_test",
        description="Temporary record created by the mp_cite test suite.",
        persons=[Person(type="AUTHOR", first_name="Test", last_name="Author")],
        # Contributor-supplied DOE award (a real, recognized contract number so OSTI
        # accepts the submission); not the MP core sponsor identifier. OSTI enforces the
        # DOE contract number in two places independently: the record-level
        # ``identifiers`` and a SPONSOR organization.
        identifiers=[Identifier(type="CN_DOE", value="DE-AC02-05CH11231")],
        organizations=[
            Organization(type="RESEARCHING", name="Test Research Institute"),
            Organization(
                type="SPONSOR",
                name="USDOE Office of Science (SC), Basic Energy Sciences (BES)",
                identifiers=[Identifier(type="CN_DOE", value="DE-AC02-05CH11231")],
            ),
        ],
        doe_funded_flag="Y",
    )
    kwargs.update(overrides)
    return ContribsDoiRequest(**kwargs)


def test_elink_query(osti_review_client):
    # placeholder, just to verify gh actions until full test suite is done
    assert isinstance(next(osti_review_client.query_records()), RecordResponse)


def test_contribs_record_roundtrip(osti_review_client):
    """Save -> fetch -> re-save -> delete a contributed-dataset record in the review env.

    Uses state="save" (a draft) throughout so the test never actually releases a DOI.
    Skipped automatically when ELINK_REVIEW_API_TOKEN is unset (see conftest fixture).
    """
    request = _submittable_contribs_request()

    created = osti_review_client.submit_new_record(request, state="save")
    osti_id = created.osti_id
    try:
        fetched = osti_review_client.get_record(osti_id)
        assert fetched.osti_id == osti_id
        assert fetched.title == request.title

        resaved = osti_review_client.update_state(osti_id, "save")
        assert isinstance(resaved, RecordResponse)
    finally:
        # delete_record raises on failure; a plain return means the record is gone.
        osti_review_client.delete_record(osti_id, reason="mp_cite test cleanup")


@pytest.mark.skipif(
    not os.getenv("ELINK_RUN_RELEASE_TESTS"),
    reason="release+revise cycle is slow; set ELINK_RUN_RELEASE_TESTS=1 to run",
)
def test_revise_released_record(osti_review_client):
    """Resolve D1 O-14: confirm OSTI accepts a revision of an already-released record.

    Submits a contributed record, waits for release (workflow_status 'R'), then revises
    it via update_record_fields (state="submit", which produces a new revision). Opt-in
    through ELINK_RUN_RELEASE_TESTS because the release step can take minutes in the
    review environment.
    """
    request = _submittable_contribs_request(
        title="mp_cite integration test — revise released",
        site_url="https://contribs.materialsproject.org/projects/mp_cite_revise_test",
    )

    created = osti_review_client.submit_new_record(request, state="submit")
    osti_id = created.osti_id
    try:
        osti_review_client.wait_for_release(osti_id, timeout=600.0, interval=20.0)

        # The revision of a released record: same update path, new revision.
        revised = osti_review_client.update_record_fields(
            osti_id,
            {"title": "mp_cite integration test — revised title"},
            state="submit",
        )
        assert isinstance(revised, RecordResponse)
        assert revised.osti_id == osti_id
    finally:
        # A released DOI may not be deletable; clean up best-effort without masking the
        # test result.
        try:
            osti_review_client.delete_record(osti_id, reason="mp_cite test cleanup")
        except Exception:
            pass


@pytest.mark.skipif(
    not os.getenv("ELINK_RUN_RELEASE_TESTS"),
    reason="submits a record to OSTI; set ELINK_RUN_RELEASE_TESTS=1 to run",
)
def test_patch_can_change_state_only(osti_review_client):
    """Precondition for making update_state PATCH-based.

    Verifies that a *content-free* PATCH changes only the workflow state: the state is a
    URL path segment on the patch endpoint (`/records/{id}/{state}`), so an empty
    operation list sent to the ``submit`` URL should advance the record off 'SA' (Saved)
    while leaving its fields untouched.

    If OSTI rejects the empty ``[]`` body, the state-only patch must instead carry a
    content-neutral op that OSTI supports (``add``/``replace``/``copy``/``move``/
    ``remove`` -- note ``test`` is *not* listed), e.g. replacing a field with its current
    value: ``[{"op": "replace", "path": "/title", "value": created.title}]``.
    """
    request = _submittable_contribs_request(
        title="mp_cite integration test — state-only patch",
        site_url="https://contribs.materialsproject.org/projects/mp_cite_state_test",
    )

    created = osti_review_client.submit_new_record(request, state="save")
    osti_id = created.osti_id
    assert created.workflow_status == "SA"  # a freshly saved draft
    try:
        # Empty patch at the "submit" URL: no field changes, state transition only.
        patched = osti_review_client.elink.patch_json(osti_id, [], state="submit")

        assert isinstance(patched, RecordResponse)
        assert patched.osti_id == osti_id
        assert patched.title == request.title  # content untouched
        assert patched.workflow_status != "SA"  # state advanced past the draft
    finally:
        try:
            osti_review_client.delete_record(osti_id, reason="mp_cite test cleanup")
        except Exception:
            pass
