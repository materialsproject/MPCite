"""Offline tests for the OSTI authority-validation helpers (no network).

The authority endpoints are read-only and need no token; here `requests.get` is faked so the
helpers' logic (URL construction, DE- normalization, 400 handling, org-name matching) is
exercised without hitting OSTI. The real response shapes are pinned by the opt-in review-env
integration tests in `elink_service_test.py`.
"""

from types import SimpleNamespace

import pytest
import requests

from mp_cite import OstiClient
from mp_cite.core import _extract_authority_names

_TARGET = "https://review.osti.gov/elink2api/"


class _FakeResponse:
    def __init__(self, *, status_code=200, json_data=None):
        self.status_code = status_code
        self._json = json_data

    def json(self):
        return self._json

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(f"status {self.status_code}")


def _client() -> OstiClient:
    return OstiClient(SimpleNamespace(target=_TARGET))


def _patch_get(monkeypatch, response, capture):
    def fake_get(url, timeout=None):
        capture["url"] = url
        capture["timeout"] = timeout
        return response

    monkeypatch.setattr("mp_cite.core.requests.get", fake_get)


# --- validate_contract_number -----------------------------------------------------


def test_validate_contract_number_strips_de_prefix(monkeypatch):
    capture = {}
    _patch_get(monkeypatch, _FakeResponse(status_code=200), capture)

    result = _client().validate_contract_number("DE-AC02-05CH11231")

    assert result == "AC02-05CH11231"  # canonical form (DE- removed)
    assert capture["url"] == (
        "https://review.osti.gov/elink2api/validation/contract/DE-AC02-05CH11231"
    )


def test_validate_contract_number_passes_through_canonical(monkeypatch):
    _patch_get(monkeypatch, _FakeResponse(status_code=200), {})
    assert _client().validate_contract_number("AC02-05CH11231") == "AC02-05CH11231"


def test_validate_contract_number_raises_on_400(monkeypatch):
    # A 400 means OSTI does not recognize the number (also what CN_NONDOE awards like EDCBEE
    # return -- they must not be validated here).
    _patch_get(monkeypatch, _FakeResponse(status_code=400), {})
    with pytest.raises(ValueError):
        _client().validate_contract_number("EDCBEE")


def test_validate_contract_number_raises_on_server_error(monkeypatch):
    _patch_get(monkeypatch, _FakeResponse(status_code=500), {})
    with pytest.raises(requests.HTTPError):
        _client().validate_contract_number("AC02-05CH11231")


# --- organization resolution ------------------------------------------------------


def test_resolve_sponsor_organization_matches_case_insensitively(monkeypatch):
    canonical = "USDOE Office of Science (SC)"
    body = [{"sponsor_org_name": canonical}, {"sponsor_org_name": "Other Sponsor"}]
    capture = {}
    _patch_get(monkeypatch, _FakeResponse(json_data=body), capture)

    result = _client().resolve_sponsor_organization("usdoe office of science (sc)")

    assert result == canonical
    assert capture["url"].endswith("/authority/sponsororganizations")


def test_resolve_research_organization_matches(monkeypatch):
    canonical = "Lawrence Berkeley National Laboratory (LBNL)"
    body = {"records": [{"name": canonical}]}
    capture = {}
    _patch_get(monkeypatch, _FakeResponse(json_data=body), capture)

    assert _client().resolve_research_organization(canonical) == canonical
    assert capture["url"].endswith("/authority/researchorganizations")


def test_resolve_organization_resolves_short_name_to_canonical(monkeypatch):
    # A short input resolves to the fuller canonical name via a unique prefix match.
    full = "Lawrence Berkeley National Laboratory (LBNL), Berkeley, CA (United States)"
    body = [
        {"code": "LBNL", "name": full},
        {"code": "LLNL", "name": "Lawrence Livermore National Laboratory (LLNL)"},
    ]
    _patch_get(monkeypatch, _FakeResponse(json_data=body), {})
    result = _client().resolve_research_organization(
        "Lawrence Berkeley National Laboratory"
    )
    assert result == full


def test_resolve_organization_raises_on_duplicate_exact_match(monkeypatch):
    # A duplicate authority entry (two case-fold-equal names) is flagged, not silently resolved.
    body = [
        {"name": "USDOE Office of Science (SC)"},
        {"name": "usdoe office of science (sc)"},
    ]
    _patch_get(monkeypatch, _FakeResponse(json_data=body), {})
    with pytest.raises(ValueError):
        _client().resolve_sponsor_organization("USDOE Office of Science (SC)")


def test_resolve_organization_raises_when_ambiguous(monkeypatch):
    body = [
        {"name": "USDOE Office of Science (SC), Basic Energy Sciences (BES)"},
        {"name": "USDOE Office of Science (SC), High Energy Physics (HEP)"},
    ]
    _patch_get(monkeypatch, _FakeResponse(json_data=body), {})
    with pytest.raises(ValueError):
        _client().resolve_sponsor_organization("USDOE Office of Science")


def test_resolve_organization_raises_when_unmatched(monkeypatch):
    body = [{"name": "Some Other Org"}]
    _patch_get(monkeypatch, _FakeResponse(json_data=body), {})
    with pytest.raises(ValueError):
        _client().resolve_sponsor_organization("Nonexistent Org")


# --- _extract_authority_names (shape-tolerant parsing) ----------------------------


@pytest.mark.parametrize(
    "payload,expected",
    [
        ([{"name": "A"}, {"name": "B"}], ["A", "B"]),
        ({"records": [{"org_name": "A"}, {"sponsor_org_name": "B"}]}, ["A", "B"]),
        ({"data": {"nested": [{"name": "A"}]}}, ["A"]),
        ([{"name": "A"}, {"name": "A"}], ["A"]),  # de-duplicated
        ({"id": 1, "count": 2}, []),  # no name-like keys
    ],
)
def test_extract_authority_names_is_shape_tolerant(payload, expected):
    assert _extract_authority_names(payload) == expected
