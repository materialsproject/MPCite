"""Offline tests for the DOI record submission templates (no network)."""

from datetime import date

import pytest
from pydantic import ValidationError

from mp_cite import (
    Affiliation,
    ContribsDoiRequest,
    Identifier,
    MinimumDARecord,
    Organization,
    Person,
    RelatedIdentifier,
    contribs_site_id,
    core_submission_site_id,
)

_RELEASE = Person(type="RELEASE", last_name="Official", email=["release@example.org"])
_SITE_URL = "https://next-gen.materialsproject.org/materials"


def test_minimum_da_record_defaults():
    record = MinimumDARecord(title="Core Materials Data", site_unique_id="mp-149")
    dumped = record.model_dump()

    assert dumped["site_url"] == f"{_SITE_URL}/mp-149"

    assert dumped["product_type"] == "DA"
    assert dumped["access_limitations"] == ["UNL"]
    assert dumped["site_ownership_code"] == "LBNL-MP"
    # core carries the DOE sponsor identifier and the Persson author
    assert "AC02-05CH11231" in str(dumped["organizations"])
    assert "Persson" in str(dumped["persons"])


def _full_contribs_request() -> ContribsDoiRequest:
    return ContribsDoiRequest(
        title="My Contributed Dataset",
        site_url="https://contribs.materialsproject.org/projects/my_project",
        description="A great contributed dataset.",
        keywords=["perovskite", "bandgap"],
        persons=[
            Person(
                type="AUTHOR",
                first_name="Ada",
                last_name="Lovelace",
                orcid="0000-0002-1825-0097",
                affiliations=[Affiliation(name="Analytical Engine Institute")],
            ),
            Person(
                type="CONTACT",
                first_name="Ada",
                last_name="Lovelace",
                email=["ada@example.org"],
            ),
            _RELEASE,
        ],
        organizations=[
            Organization(
                type="SPONSOR",
                name="USDOE Office of Science (SC), Basic Energy Sciences (BES)",
                identifiers=[Identifier(type="CN_DOE", value="DE-AC02-05CH11231")],
            ),
            Organization(
                type="SPONSOR",
                name="Some Non-DOE Foundation",
                identifiers=[Identifier(type="CN_NONDOE", value="GRANT-123")],
            ),
        ],
        related_identifiers=[
            RelatedIdentifier(
                type="DOI", relation="IsSupplementTo", value="10.1234/paper"
            )
        ],
        doe_funded_flag="Y",
    )


def test_contribs_request_scaffolding_defaults():
    request = _full_contribs_request()
    dumped = request.model_dump()

    assert dumped["product_type"] == "DA"
    assert dumped["access_limitations"] == ["UNL"]
    assert dumped["doe_funded_flag"] == "Y"
    assert dumped["site_ownership_code"] == "LBNL-MP"
    # Lowercase, per ProgramBook F.10; matches the existing 10.17188/mpcontribs/{osti_id} DOIs.
    assert dumped["doi_infix"] == "mpcontribs"


def test_contribs_request_doe_funded_flag_defaults_to_yes():
    # The primary contributed-dataset path (ESA MPContribs projects) is DOE-funded, so the
    # flag defaults to "Y" when the caller does not set it.
    request = ContribsDoiRequest(
        title="A Contributed Dataset",
        site_url="https://contribs.materialsproject.org/projects/p",
        description="A contributed dataset.",
        persons=[Person(type="AUTHOR", last_name="Doe"), _RELEASE],
        organizations=[Organization(type="SPONSOR", name="Some Funder")],
    )
    assert request.doe_funded_flag == "Y"


def test_contribs_request_carries_no_mp_attribution():
    dumped = _full_contribs_request().model_dump()
    blob = str(dumped)

    assert "LBNL Materials Project" not in blob
    # no core DOE contract (the caller's own DE-AC02... award is distinct and allowed)
    assert "'value': 'AC02-05CH11231'" not in blob
    # no default Persson author
    assert not any(p.get("last_name") == "Persson" for p in dumped["persons"])


def test_contribs_request_related_dois_use_is_supplement_to():
    dumped = _full_contribs_request().model_dump()
    rel = dumped["related_identifiers"][0]
    assert rel["type"] == "DOI"
    assert rel["relation"] == "IsSupplementTo"


@pytest.mark.parametrize(
    "missing", ["title", "site_url", "persons", "organizations", "description"]
)
def test_contribs_request_required_fields(missing):
    """Each MP-required field must be supplied; dropping any one fails validation."""
    full = dict(
        title="A Contributed Dataset",
        site_url="https://contribs.materialsproject.org/projects/p",
        description="A contributed dataset.",
        persons=[Person(type="AUTHOR", last_name="Doe"), _RELEASE],
        organizations=[Organization(type="SPONSOR", name="Some Funder")],
    )
    # the complete set is valid...
    ContribsDoiRequest(**full)
    # ...but omitting any single required field is not
    with pytest.raises(ValidationError):
        ContribsDoiRequest(**{k: v for k, v in full.items() if k != missing})


def test_contribs_request_keywords_and_related_identifiers_optional():
    """keywords and related_identifiers stay optional (inherited from Record)."""
    request = ContribsDoiRequest(
        title="A Contributed Dataset",
        site_url="https://contribs.materialsproject.org/projects/p",
        description="A contributed dataset.",
        persons=[Person(type="AUTHOR", last_name="Doe"), _RELEASE],
        organizations=[Organization(type="SPONSOR", name="Some Funder")],
    )
    assert request.keywords is None
    assert request.related_identifiers is None


# --- site_unique_id namespace enforcement on the templates ------------------------

_UUID = "12345678-1234-5678-1234-567812345678"


def _contribs(**overrides):
    kwargs = dict(
        title="A Contributed Dataset",
        site_url="https://contribs.materialsproject.org/projects/p",
        description="A contributed dataset.",
        persons=[Person(type="AUTHOR", last_name="Doe"), _RELEASE],
        organizations=[Organization(type="SPONSOR", name="Some Funder")],
    )
    kwargs.update(overrides)
    return ContribsDoiRequest(**kwargs)


@pytest.mark.parametrize("site_unique_id", [core_submission_site_id(_UUID), "mp-1234"])
def test_minimum_da_record_accepts_core_namespaces(site_unique_id):
    record = MinimumDARecord(
        title="Core Data", site_unique_id=site_unique_id, site_url=_SITE_URL
    )
    assert record.site_unique_id == site_unique_id


def test_minimum_da_record_rejects_contribs_namespace():
    with pytest.raises(ValidationError, match="not allowed"):
        MinimumDARecord(
            title="Core Data",
            site_unique_id=contribs_site_id("some_project"),
            site_url=_SITE_URL,
        )


def test_contribs_request_accepts_contribs_namespace():
    sid = contribs_site_id("my_project")
    assert _contribs(site_unique_id=sid).site_unique_id == sid


def test_contribs_request_rejects_raw_project_slug():
    # The pre-hashing form is no longer a valid contribs id.
    with pytest.raises(ValidationError, match="contribs_site_id"):
        _contribs(site_unique_id="contribs:my_project")


@pytest.mark.parametrize("bad", ["mp-1234", core_submission_site_id(_UUID), "bare"])
def test_contribs_request_rejects_non_contribs_namespace(bad):
    with pytest.raises(ValidationError):
        _contribs(site_unique_id=bad)


# --- site_unique_id unset is allowed on both templates ----------------------------
# An explicit None exercises the "unset is allowed" early-return in each template's
# namespace validator (the field is optional; only a *set* value is constrained).


def test_minimum_da_record_allows_unset_site_unique_id():
    record = MinimumDARecord(title="Core Data", site_unique_id=None, site_url=_SITE_URL)
    assert record.site_unique_id is None


def test_contribs_request_allows_unset_site_unique_id():
    assert _contribs(site_unique_id=None).site_unique_id is None


# --- malformed / malicious site_unique_id rejected by the templates ---------------
# Injection-flavored payloads and wrong-namespace values must not slip through the
# per-template namespace enforcement.

_MALICIOUS_IDS = [
    "contribs:'; DROP TABLE records;--",  # SQL-ish injection in the slug
    "core-sub:' OR '1'='1",  # core-sub prefix, non-UUID payload
    "contribs:../../etc/passwd",  # path traversal in the slug
    "core-sub:",  # prefix only, empty UUID
    "contribs:",  # prefix only, empty slug
    "mp-1234\nmp-5678",  # embedded newline (two ids smuggled as one)
    "contribs:a b",  # space in slug
    "",  # empty string
]


@pytest.mark.parametrize("bad", _MALICIOUS_IDS)
def test_minimum_da_record_rejects_malicious_site_unique_id(bad):
    with pytest.raises(ValidationError):
        MinimumDARecord(title="Core Data", site_unique_id=bad, site_url=_SITE_URL)


@pytest.mark.parametrize("bad", _MALICIOUS_IDS)
def test_contribs_request_rejects_malicious_site_unique_id(bad):
    with pytest.raises(ValidationError):
        _contribs(site_unique_id=bad)


# --- MinimumDARecord site_url -------------------------------------------------------


def test_minimum_da_record_site_url_follows_material_id():
    record = MinimumDARecord(title="Core Data", site_unique_id="mvc-12")
    assert record.site_url == f"{_SITE_URL}/mvc-12"


def test_minimum_da_record_explicit_site_url_wins():
    record = MinimumDARecord(
        title="Core Data", site_unique_id="mp-149", site_url="https://example.org/x"
    )
    assert record.site_url == "https://example.org/x"


@pytest.mark.parametrize("site_unique_id", [None, core_submission_site_id(_UUID)])
def test_minimum_da_record_requires_site_url_when_not_derivable(site_unique_id):
    with pytest.raises(ValidationError, match="site_url"):
        MinimumDARecord(title="Core Data", site_unique_id=site_unique_id)


# --- ContribsDoiRequest persons -----------------------------------------------------


def test_contribs_request_requires_an_author():
    with pytest.raises(ValidationError, match="AUTHOR"):
        _contribs(persons=[_RELEASE])


@pytest.mark.parametrize("count", [0, 2])
def test_contribs_request_requires_exactly_one_release_person(count):
    persons = [Person(type="AUTHOR", last_name="Doe"), *([_RELEASE] * count)]
    with pytest.raises(ValidationError, match="exactly one RELEASE"):
        _contribs(persons=persons)


def test_contribs_request_release_person_needs_email():
    no_email = Person(type="RELEASE", last_name="Official")
    with pytest.raises(ValidationError, match="email"):
        _contribs(persons=[Person(type="AUTHOR", last_name="Doe"), no_email])


# --- ContribsDoiRequest.for_project --------------------------------------------------


def _for_project(**overrides):
    kwargs = dict(
        title="ESA GC CO2RR B30",
        description="Gas chromatography of CO2 reduction.",
        site_url="https://next-gen.materialsproject.org/contributions/esa_gc_co2rr_b30",
        authors=[Person(type="AUTHOR", first_name="Ada", last_name="Lovelace")],
        release_official=Person(
            type="RELEASE", last_name="Official", email=["release@example.org"]
        ),
        sponsors=[
            Organization(
                type="SPONSOR",
                name="USDOE Office of Science (SC)",
                identifiers=[Identifier(type="CN_DOE", value="AC02-05CH11231")],
            ),
            Organization(
                type="SPONSOR",
                name="USDOE Office of Science (SC), Basic Energy Sciences (BES)",
                identifiers=[
                    Identifier(type="CN_DOE", value="AC02-05CH11231"),  # duplicate
                    Identifier(type="CN_NONDOE", value="GRANT-1"),
                ],
            ),
        ],
        research_organizations=[
            Organization(
                type="RESEARCHING", name="Test Research Institute", ror_id="05gq02987"
            )
        ],
        platform_award_ids=[Identifier(type="CN_NONDOE", value="EDCBEE")],
    )
    kwargs.update(overrides)
    return ContribsDoiRequest.for_project("esa_gc_co2rr_b30", **kwargs)


def test_for_project_hashes_site_unique_id():
    record = _for_project()
    assert record.site_unique_id == contribs_site_id("esa_gc_co2rr_b30")


def test_for_project_identifiers():
    record = _for_project()
    assert [(i.type, i.value) for i in record.identifiers] == [
        ("RN", "esa_gc_co2rr_b30"),  # the project id, since the hash is one-way
        ("CN_DOE", "AC02-05CH11231"),  # sponsor CN_DOE repeated at record level, once
        ("CN_NONDOE", "EDCBEE"),  # platform award, record level only
    ]
    # Sponsor-level non-DOE awards stay on the sponsor; the platform award never goes there.
    sponsor_ids = [
        i.value
        for o in record.organizations
        if o.type == "SPONSOR"
        for i in o.identifiers or []
    ]
    assert "EDCBEE" not in sponsor_ids


def test_for_project_persons_and_research_org():
    record = _for_project()
    assert [p.type for p in record.persons] == ["AUTHOR", "RELEASE"]
    researching = [o for o in record.organizations if o.type == "RESEARCHING"]
    assert [(o.name, o.ror_id) for o in researching] == [
        ("Test Research Institute", "05gq02987")
    ]


def test_for_project_requires_research_organizations():
    # No default: omitting it must fail rather than attribute the work to LBNL.
    with pytest.raises(TypeError, match="research_organizations"):
        ContribsDoiRequest.for_project(
            "esa_gc_co2rr_b30",
            title="T",
            description="D",
            site_url=_SITE_URL,
            authors=[Person(type="AUTHOR", last_name="Doe")],
            release_official=_RELEASE,
            sponsors=[],
        )


def test_for_project_dates_and_optional_lists():
    record = _for_project()
    # released_to_osti_date is owned by the releasing consumer, so for_project leaves it unset.
    assert record.released_to_osti_date is None
    assert record.keywords is None
    assert record.related_identifiers is None


def test_for_project_released_to_osti_date_overridable():
    # A caller that does need it can still set it explicitly via overrides.
    record = _for_project(released_to_osti_date=date(2025, 1, 2))
    assert record.released_to_osti_date == date(2025, 1, 2)


def test_for_project_overrides():
    record = _for_project(doe_funded_flag="N", keywords=["gc"])
    assert record.doe_funded_flag == "N"
    assert record.keywords == ["gc"]


def test_for_project_rejects_non_sponsor_org():
    with pytest.raises(ValueError, match="SPONSOR"):
        _for_project(sponsors=[Organization(type="RESEARCHING", name="X")])


def test_for_project_rejects_empty_research_organizations():
    with pytest.raises(ValueError, match="at least one"):
        _for_project(research_organizations=[])


def test_for_project_rejects_non_researching_org():
    with pytest.raises(ValueError, match="RESEARCHING"):
        _for_project(research_organizations=[Organization(type="SPONSOR", name="X")])


def test_for_project_does_not_mutate_inputs():
    authors = [Person(type="AUTHOR", last_name="Doe")]
    record = _for_project(authors=authors)
    record.persons[0].last_name = "Changed"
    assert authors[0].last_name == "Doe"
