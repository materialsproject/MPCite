import os
import uuid

import pytest
from elinkapi import Affiliation
from elinkapi.record import RecordResponse

from mp_cite import (
    ContribsDoiRequest,
    Identifier,
    MinimumDARecord,
    Organization,
    Person,
    RecordAppend,
    RecordUpdate,
    RelatedIdentifier,
    contribs_site_id,
)

# A placeholder releasing official for review-env records (never a real person's address).
_RELEASE = Person(type="RELEASE", last_name="Official", email=["noreply@example.org"])

# The canonical MP core DOE contract, in the DE-prefixed form OSTI's validator accepts. Its
# canonical (normalized) form drops the DE- prefix.
_DOE_CONTRACT = "DE-AC02-05CH11231"
_DOE_CONTRACT_CANONICAL = "AC02-05CH11231"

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
        persons=[
            Person(type="AUTHOR", first_name="Test", last_name="Author"),
            _RELEASE,
        ],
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


def _sponsor_cn_doe_values(record) -> list[str]:
    """CN_DOE identifier values carried on the record's SPONSOR organization(s)."""
    return [
        ident.value
        for org in (record.organizations or [])
        if org.type == "SPONSOR"
        for ident in (org.identifiers or [])
        if ident.type == "CN_DOE"
    ]


def test_sponsor_cn_doe_survives_fetch_and_update(osti_review_client):
    """Empirically check whether OSTI drops the CN_DOE sponsor identifier (gap audit).

    Legacy MPCite re-added the CN_DOE sponsor identifier because *production* records came back
    without it (the "sponsor-identifier workaround"). This submits the real core template --
    MinimumDARecord, whose SPONSOR org carries CN_DOE 'AC02-05CH11231' -- then verifies the
    identifier survives a fetch, and survives an unrelated field update + re-fetch. A pass means
    the workaround is unneeded here; since the legacy note was about production, a review-env
    pass is strong evidence, not a production guarantee. A failure reveals the workaround is
    still needed on this path.
    """
    record = MinimumDARecord(
        title="mp_cite sponsor-identifier probe — delete me",
        site_url="https://next-gen.materialsproject.org/materials",
    )
    created = osti_review_client.submit_new_record(record, state="save")
    osti_id = created.osti_id
    try:
        fetched = osti_review_client.get_record(osti_id)
        assert "AC02-05CH11231" in _sponsor_cn_doe_values(fetched)

        osti_review_client.update_record(
            osti_id, RecordUpdate(description="mp_cite probe update"), state="save"
        )
        refetched = osti_review_client.get_record(osti_id)
        assert "AC02-05CH11231" in _sponsor_cn_doe_values(refetched)
    finally:
        osti_review_client.delete_record(
            osti_id, reason="mp_cite sponsor probe cleanup"
        )


# --- OSTI authority validation (read-only; pins the "verify at first build" shapes) -----


def test_validate_contract_number_live(osti_review_client):
    """The contract validator accepts a DOE contract and returns its canonical form."""
    assert (
        osti_review_client.validate_contract_number(_DOE_CONTRACT)
        == _DOE_CONTRACT_CANONICAL
    )
    # already-canonical form is accepted too
    assert (
        osti_review_client.validate_contract_number(_DOE_CONTRACT_CANONICAL)
        == _DOE_CONTRACT_CANONICAL
    )


def test_validate_contract_number_rejects_nondoe_award(osti_review_client):
    """EDCBEE (CN_NONDOE) is rejected by the contract validator (400 -> ValueError)."""
    with pytest.raises(ValueError):
        osti_review_client.validate_contract_number("EDCBEE")


def test_resolve_research_organization_live(osti_review_client):
    """LBNL resolves against the research-org authority (ARCH-69 RESEARCHING org).

    Confirms the documented ``[{code, name}]`` response shape; a different shape raises.
    """
    name = "Lawrence Berkeley National Laboratory"
    resolved = osti_review_client.resolve_organization(name, "research")
    # The authority's canonical name is fuller (e.g. "... (LBNL), Berkeley, CA (United States)").
    assert resolved.casefold().startswith(name.casefold())


def test_contribs_record_roundtrip(osti_review_client):
    """Save -> fetch -> re-save -> delete a contributed-dataset record in the review env.

    Uses state="save" (a draft) throughout so the test never actually releases a DOI.
    Skipped automatically when no ELINK_REVIEW_API_TOKEN is configured (see conftest
    fixture).
    """
    request = _submittable_contribs_request()

    created = osti_review_client.submit_new_record(request, state="save")
    osti_id = created.osti_id
    try:
        fetched = osti_review_client.get_record(osti_id)
        assert fetched.osti_id == osti_id
        assert fetched.title == request.title

        resaved = osti_review_client.update_record(osti_id, state="save")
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
    it via update_record (state="submit", which produces a new revision). Opt-in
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
        revised = osti_review_client.update_record(
            osti_id,
            RecordUpdate(title="mp_cite integration test — revised title"),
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
    """Confirms a state-only ``update_record`` (an empty PATCH) works.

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


def test_patch_append_dash_path(osti_review_client):
    """Probe: does E-Link honour RFC 6902's ``/-`` append-to-end path in a PATCH?

    ``OstiClient.update_record`` appends list items with ``{"op": "add", "path":
    "/<field>/-"}`` so the server appends (no fetch/replace race). This saves a draft
    holding one keyword and one related identifier, appends a second of each via ``/-``,
    and checks both survive. Draft-only (``state="save"``), deleted afterwards.
    """
    request = _submittable_contribs_request(
        title="mp_cite integration test — append via /-",
        keywords=["mp_cite_kw_a"],
        related_identifiers=[
            RelatedIdentifier(
                type="DOI", relation="IsSupplementTo", value="10.17188/1000001"
            )
        ],
    )
    created = osti_review_client.submit_new_record(request, state="save")
    osti_id = created.osti_id
    try:
        osti_review_client.elink.patch_json(
            osti_id,
            [
                {"op": "add", "path": "/keywords/-", "value": "mp_cite_kw_b"},
                {
                    "op": "add",
                    "path": "/related_identifiers/-",
                    "value": {
                        "type": "DOI",
                        "relation": "IsSupplementTo",
                        "value": "10.17188/1000002",
                    },
                },
            ],
            state="save",
        )
        fetched = osti_review_client.get_record(osti_id)
        assert fetched.keywords == ["mp_cite_kw_a", "mp_cite_kw_b"]
        assert [r.value for r in fetched.related_identifiers] == [
            "10.17188/1000001",
            "10.17188/1000002",
        ]
    finally:
        osti_review_client.delete_record(osti_id, reason="mp_cite test cleanup")


def test_resolve_sponsor_organization_live(osti_review_client):
    """The MP core sponsor resolves against the sponsor-org authority."""
    resolved = osti_review_client.resolve_organization(
        "USDOE Office of Science (SC), Basic Energy Sciences (BES)", "sponsor"
    )
    assert resolved.casefold().startswith("usdoe office of science (sc)")


def _project_record(project_id: str) -> ContribsDoiRequest:
    return ContribsDoiRequest.for_project(
        project_id,
        title="mp_cite integration test — for_project",
        description="Temporary record created by the mp_cite test suite.",
        site_url=f"https://next-gen.materialsproject.org/contributions/{project_id}",
        authors=[
            Person(
                type="AUTHOR",
                first_name="Test",
                last_name="Author",
                affiliations=[Affiliation(name="Test Research Institute")],
            )
        ],
        release_official=_RELEASE,
        sponsors=[
            Organization(
                type="SPONSOR",
                name="USDOE Office of Science (SC), Basic Energy Sciences (BES)",
                identifiers=[Identifier(type="CN_DOE", value="AC02-05CH11231")],
            )
        ],
        research_organizations=[
            Organization(
                type="RESEARCHING",
                name="Lawrence Berkeley National Laboratory",
                ror_id="02jbv0t02",
            )
        ],
        platform_award_ids=[Identifier(type="CN_NONDOE", value="EDCBEE")],
        keywords=["mp_cite_test"],
        related_identifiers=[
            RelatedIdentifier(
                type="DOI", relation="IsSupplementTo", value="10.17188/1000001"
            )
        ],
    )


def test_for_project_record_roundtrip(osti_review_client):
    """A ``for_project`` record saves, and its MP conventions survive a fetch.

    Checks the ROR id format OSTI accepts (URL vs bare id), the ``RN`` project id, the
    record-level award identifiers, the RELEASE person and the hashed ``site_unique_id``.
    Draft only; deleted afterwards.
    """
    project_id = f"mp_cite_test_{uuid.uuid4().hex[:12]}"
    created = osti_review_client.submit_new_record(
        _project_record(project_id), state="save"
    )
    osti_id = created.osti_id
    try:
        fetched = osti_review_client.get_record(osti_id)
        assert fetched.site_unique_id == contribs_site_id(project_id)
        ids = {(i.type, i.value) for i in fetched.identifiers}
        assert ("RN", project_id) in ids
        assert ("CN_NONDOE", "EDCBEE") in ids
        assert any(t == "CN_DOE" for t, _ in ids)
        assert [p.type for p in fetched.persons].count("RELEASE") == 1
        researching = [o for o in fetched.organizations if o.type == "RESEARCHING"]
        # E-Link stores the bare ROR id (it rewrites the URL form to this).
        assert [o.ror_id for o in researching] == ["02jbv0t02"]
    finally:
        osti_review_client.delete_record(osti_id, reason="mp_cite test cleanup")


def test_repeated_update_makes_no_second_patch(osti_review_client):
    """A retried ``update_record`` with the same ``edit_reason`` sends no second PATCH.

    This is the check against OSTI normalizing stored values (ProgramBook A4): if E-Link
    stored any value differently from how it was sent, the pre-check would not see the
    revision as applied and would PATCH again. Covers nested values (persons with
    affiliations, related identifiers) and an append. Draft only; deleted afterwards.
    """
    project_id = f"mp_cite_test_{uuid.uuid4().hex[:12]}"
    created = osti_review_client.submit_new_record(
        _project_record(project_id), state="save"
    )
    osti_id = created.osti_id

    patches = []
    real_patch = osti_review_client.elink.patch_json

    def counting_patch(*args, **kwargs):
        patches.append(args)
        return real_patch(*args, **kwargs)

    osti_review_client.elink.patch_json = counting_patch
    try:
        changes = RecordUpdate(
            description="Revised by the mp_cite idempotency test.",
            persons=[
                Person(
                    type="AUTHOR",
                    first_name="Test",
                    last_name="Author",
                    orcid="0000-0002-1825-0097",
                    affiliations=[Affiliation(name="Test Research Institute")],
                ),
                _RELEASE,
            ],
        )
        append = RecordAppend(
            related_identifiers=[
                RelatedIdentifier(
                    type="URL",
                    relation="IsDescribedBy",
                    value="https://example.org/isaac/record/1",
                )
            ]
        )
        for _ in range(2):
            osti_review_client.update_record(
                osti_id,
                changes,
                append=append,
                state="save",
                edit_reason="mp_cite-test-publish-1",
            )
        assert len(patches) == 1, "the retry PATCHed again: OSTI normalized a value"

        fetched = osti_review_client.get_record(osti_id)
        assert [r.relation for r in fetched.related_identifiers] == [
            "IsSupplementTo",
            "IsDescribedBy",
        ]
    finally:
        osti_review_client.elink.patch_json = real_patch
        osti_review_client.delete_record(osti_id, reason="mp_cite test cleanup")
