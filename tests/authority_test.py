"""Offline tests for the OSTI authority-validation helpers (no network).

The authority endpoints are read-only and need no token; here the authority session's `get`
is faked so the
helpers' logic (URL construction, DE- normalization, 400 handling, org-name matching) is
exercised without hitting OSTI. The real response shapes are pinned by the opt-in review-env
integration tests in `elink_service_test.py`.
"""

from types import SimpleNamespace

import pytest
import requests
from pydantic import ValidationError

from mp_cite import OstiClient, core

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

    monkeypatch.setattr(core._AUTHORITY_SESSION, "get", fake_get)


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
    body = [{"code": "SC", "name": canonical}, {"code": "X", "name": "Other Sponsor"}]
    capture = {}
    _patch_get(monkeypatch, _FakeResponse(json_data=body), capture)

    result = _client().resolve_sponsor_organization("usdoe office of science (sc)")

    assert result == canonical
    assert capture["url"].endswith("/authority/sponsororganizations")


def test_resolve_research_organization_matches(monkeypatch):
    canonical = "Lawrence Berkeley National Laboratory (LBNL)"
    body = [{"code": "LBNL", "name": canonical}]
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
        {"code": "SC", "name": "USDOE Office of Science (SC)"},
        {"code": "SC2", "name": "usdoe office of science (sc)"},
    ]
    _patch_get(monkeypatch, _FakeResponse(json_data=body), {})
    with pytest.raises(ValueError):
        _client().resolve_sponsor_organization("USDOE Office of Science (SC)")


def test_resolve_organization_raises_when_ambiguous(monkeypatch):
    body = [
        {
            "code": "SC-22",
            "name": "USDOE Office of Science (SC), Basic Energy Sciences (BES)",
        },
        {
            "code": "SC-25",
            "name": "USDOE Office of Science (SC), High Energy Physics (HEP)",
        },
    ]
    _patch_get(monkeypatch, _FakeResponse(json_data=body), {})
    with pytest.raises(ValueError):
        _client().resolve_sponsor_organization("USDOE Office of Science")


def test_resolve_organization_raises_when_unmatched(monkeypatch):
    body = [{"code": "OTHER", "name": "Some Other Org"}]
    _patch_get(monkeypatch, _FakeResponse(json_data=body), {})
    with pytest.raises(ValueError):
        _client().resolve_sponsor_organization("Nonexistent Org")


# --- response parsing ------------------------------------------------------------


@pytest.mark.parametrize(
    "payload",
    [
        {"records": [{"code": "A", "name": "A"}]},  # not the documented flat array
        [{"name": "A"}],  # entry missing ``code``
    ],
)
def test_resolve_organization_rejects_undocumented_shape(monkeypatch, payload):
    # The spec defines a flat array of {code, name}; anything else fails loudly rather than
    # being guessed at.
    _patch_get(monkeypatch, _FakeResponse(json_data=payload), {})
    with pytest.raises(ValidationError):
        _client().resolve_sponsor_organization("A")


def test_authority_session_retries_like_elinkapi():
    retry = core._AUTHORITY_SESSION.get_adapter("https://x").max_retries
    assert retry.total == 5
    assert set(retry.status_forcelist) == {408, 500, 502, 503, 504}
