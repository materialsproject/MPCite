"""Offline tests for the OSTI authority-validation helpers (no external network).

The authority endpoints are read-only and need no token; here the authority session's `get`
is faked so the helpers' logic (URL construction, DE- normalization, 400 handling, org-name
matching) is exercised without hitting OSTI. The retry tests use the real session against a
local HTTP server. The real response shapes are pinned by the opt-in review-env integration
tests in `elink_service_test.py`.
"""

import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from types import SimpleNamespace

import pytest
import niquests
from pydantic import ValidationError
from urllib3.util.retry import Retry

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
            raise niquests.HTTPError(f"status {self.status_code}")


def _client() -> OstiClient:
    return OstiClient(SimpleNamespace(target=_TARGET))


def _patch_get(monkeypatch, response, capture):
    def fake_get(url, timeout=None):
        capture["url"] = url
        capture["timeout"] = timeout
        return response

    monkeypatch.setattr(core._get_authority_session(), "get", fake_get)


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
    with pytest.raises(niquests.HTTPError):
        _client().validate_contract_number("AC02-05CH11231")


# --- organization resolution ------------------------------------------------------


def test_resolve_sponsor_organization_matches_case_insensitively(monkeypatch):
    canonical = "USDOE Office of Science (SC)"
    body = [{"code": "SC", "name": canonical}, {"code": "X", "name": "Other Sponsor"}]
    capture = {}
    _patch_get(monkeypatch, _FakeResponse(json_data=body), capture)

    result = _client().resolve_organization("usdoe office of science (sc)", "sponsor")

    assert result == canonical
    assert capture["url"].endswith("/authority/sponsororganizations")


def test_resolve_research_organization_matches(monkeypatch):
    canonical = "Lawrence Berkeley National Laboratory (LBNL)"
    body = [{"code": "LBNL", "name": canonical}]
    capture = {}
    _patch_get(monkeypatch, _FakeResponse(json_data=body), capture)

    assert _client().resolve_organization(canonical, "research") == canonical
    assert capture["url"].endswith("/authority/researchorganizations")


def test_resolve_organization_resolves_short_name_to_canonical(monkeypatch):
    # A short input resolves to the fuller canonical name via a unique prefix match.
    full = "Lawrence Berkeley National Laboratory (LBNL), Berkeley, CA (United States)"
    body = [
        {"code": "LBNL", "name": full},
        {"code": "LLNL", "name": "Lawrence Livermore National Laboratory (LLNL)"},
    ]
    _patch_get(monkeypatch, _FakeResponse(json_data=body), {})
    result = _client().resolve_organization(
        "Lawrence Berkeley National Laboratory", "research"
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
        _client().resolve_organization("USDOE Office of Science (SC)", "sponsor")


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
        _client().resolve_organization("USDOE Office of Science", "sponsor")


def test_resolve_organization_raises_when_unmatched(monkeypatch):
    body = [{"code": "OTHER", "name": "Some Other Org"}]
    _patch_get(monkeypatch, _FakeResponse(json_data=body), {})
    with pytest.raises(ValueError):
        _client().resolve_organization("Nonexistent Org", "sponsor")


# --- authority-list caching ------------------------------------------------------


def _patch_counting_get(monkeypatch, body):
    """Fake the authority GET, recording every URL it is called with."""
    urls: list[str] = []

    def fake_get(url, timeout=None):
        urls.append(url)
        return _FakeResponse(json_data=body)

    monkeypatch.setattr(core._get_authority_session(), "get", fake_get)
    return urls


def test_resolve_organization_caches_authority_list_per_client(monkeypatch):
    # The authority list hardly changes, so a client fetches each kind at most once and
    # reuses it: a batch resolving many records against one client makes one GET per kind.
    body = [
        {"code": "SC", "name": "USDOE Office of Science (SC)"},
        {"code": "BES", "name": "Basic Energy Sciences (BES)"},
    ]
    urls = _patch_counting_get(monkeypatch, body)
    client = _client()

    assert client.resolve_organization("office of science", "sponsor") == (
        "USDOE Office of Science (SC)"
    )
    assert client.resolve_organization("basic energy sciences", "sponsor") == (
        "Basic Energy Sciences (BES)"
    )
    # Second resolve hits the cache, not the network.
    assert urls == ["https://review.osti.gov/elink2api/authority/sponsororganizations"]


def test_resolve_organization_caches_each_kind_separately(monkeypatch):
    body = [{"code": "SC", "name": "USDOE Office of Science (SC)"}]
    urls = _patch_counting_get(monkeypatch, body)
    client = _client()

    client.resolve_organization("office of science", "sponsor")
    client.resolve_organization("office of science", "research")
    # sponsor and research are distinct lists, so each is fetched once.
    assert urls == [
        "https://review.osti.gov/elink2api/authority/sponsororganizations",
        "https://review.osti.gov/elink2api/authority/researchorganizations",
    ]


def test_resolve_organization_does_not_cache_failed_fetch(monkeypatch):
    # A failed fetch must not poison the cache: the next call retries the network.
    calls = {"n": 0}

    def fake_get(url, timeout=None):
        calls["n"] += 1
        if calls["n"] == 1:
            return _FakeResponse(status_code=503)
        return _FakeResponse(
            json_data=[{"code": "SC", "name": "USDOE Office of Science"}]
        )

    monkeypatch.setattr(core._get_authority_session(), "get", fake_get)
    client = _client()

    with pytest.raises(niquests.HTTPError):
        client.resolve_organization("office of science", "sponsor")
    assert client.resolve_organization("office of science", "sponsor") == (
        "USDOE Office of Science"
    )
    assert calls["n"] == 2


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
        _client().resolve_organization("A", "sponsor")


def test_authority_session_retries_like_elinkapi():
    retry = core._get_authority_session().get_adapter("https://x").max_retries
    assert retry.total == 5
    assert set(retry.status_forcelist) == {408, 500, 502, 503, 504}


def test_authority_session_is_thread_local():
    # A single OstiClient shared across threads must not have two threads touch one
    # niquests.Session, so each thread gets its own; within a thread the session is reused.
    assert core._get_authority_session() is core._get_authority_session()

    sessions: dict[str, niquests.Session] = {}

    def grab(key):
        sessions[key] = core._get_authority_session()

    worker_a = threading.Thread(target=grab, args=("a",))
    worker_b = threading.Thread(target=grab, args=("b",))
    worker_a.start()
    worker_a.join()
    worker_b.start()
    worker_b.join()

    # Distinct threads get distinct sessions, each distinct from the main thread's.
    assert sessions["a"] is not sessions["b"]
    assert sessions["a"] is not core._get_authority_session()
    assert sessions["b"] is not core._get_authority_session()


@pytest.fixture
def failing_server(monkeypatch):
    """A local server answering every GET with ``server.status``, counting requests."""
    # Skip the backoff sleeps between retries.
    monkeypatch.setattr(Retry, "sleep", lambda self, response=None: None)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.server.requests += 1
            self.send_response(self.server.status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    server.status = 503
    server.requests = 0
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    server.server_close()
    thread.join()


@pytest.mark.parametrize("status", [408, 500, 502, 503, 504])
@pytest.mark.parametrize(
    "call",
    [
        lambda client: client.validate_contract_number("X"),
        lambda client: client.resolve_organization("X", "sponsor"),
        lambda client: client.resolve_organization("X", "research"),
    ],
    ids=["validate_contract_number", "resolve_organization[sponsor]", "resolve_organization[research]"],
)
def test_exhausted_retries_raise_http_error(failing_server, call, status):
    # Not niquests' RetryError, which hides the status and is not an HTTPError.
    failing_server.status = status
    client = OstiClient(
        SimpleNamespace(target=f"http://127.0.0.1:{failing_server.server_port}/")
    )

    with pytest.raises(niquests.HTTPError) as excinfo:
        call(client)

    assert excinfo.value.response.status_code == status
    assert failing_server.requests == 6  # the first attempt plus 5 retries
