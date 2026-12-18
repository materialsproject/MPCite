"""Offline tests for E-Link settings and client construction (no network).

These tests only *construct* clients and inspect their token/target; they never
issue a request. The one production-pointed client built here is asserted on and
discarded — nothing is ever submitted through it (the contract is that only the
review environment is used for live requests, see elink_service_test.py).
"""

import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest
import requests
from elinkapi import Elink
from pydantic import ValidationError
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from mp_cite.settings import (
    DEFAULT_REQUEST_TIMEOUT,
    PROD_ENDPOINT,
    REVIEW_ENDPOINT,
    ElinkSettings,
    TimeoutHTTPAdapter,
    get_elink_client,
)


def _settings() -> ElinkSettings:
    """Fully-specified settings so construction never reads the ambient env/.env.

    All four fields are pinned (dummy tokens, canonical endpoints) so the tests are
    hermetic and no real credentials can leak into a constructed client.
    """
    return ElinkSettings(
        review_api_token="review-token",
        api_token="prod-token",
        review_endpoint=REVIEW_ENDPOINT,
        endpoint=PROD_ENDPOINT,
    )


# --- get_elink_client: branch selection -------------------------------------------


def test_get_elink_client_defaults_to_review():
    """Safety default: with no `review` arg the client must target review, not prod.

    This guards the documented reason for `review=True` being the default — avoiding
    accidental writes against production.
    """
    client = get_elink_client(settings=_settings())
    assert isinstance(client, Elink)
    assert client.target == REVIEW_ENDPOINT
    assert client.token == "review-token"


def test_get_elink_client_review_true_targets_review():
    client = get_elink_client(review=True, settings=_settings())
    assert client.target == REVIEW_ENDPOINT
    assert client.token == "review-token"


def test_get_elink_client_review_false_targets_production():
    """The production branch wires the production token+endpoint (construction only)."""
    client = get_elink_client(review=False, settings=_settings())
    assert client.target == PROD_ENDPOINT
    assert client.token == "prod-token"


# --- ElinkSettings: malformed configuration ---------------------------------------


@pytest.mark.parametrize("field", ["review_endpoint", "endpoint"])
@pytest.mark.parametrize("blank", ["", "   ", "\t", "\n"])
def test_elink_settings_rejects_blank_endpoints(field, blank):
    """An empty/whitespace endpoint is rejected rather than silently used.

    Without the NonEmptyStr constraint a blank ``ELINK_ENDPOINT`` would fall through
    to a bad base URL; validation turns that misconfiguration into an immediate error.
    """
    with pytest.raises(ValidationError):
        ElinkSettings(**{field: blank})


def test_elink_settings_strips_endpoint_whitespace():
    """A valid endpoint with surrounding whitespace is accepted and trimmed."""
    settings = ElinkSettings(review_endpoint="  https://review.example/api/  ")
    assert settings.review_endpoint == "https://review.example/api/"


def test_elink_settings_tokens_optional_by_default():
    """Tokens default to None when the env vars are unset (surfaced later as auth errors)."""
    settings = ElinkSettings(
        review_api_token=None,
        api_token=None,
        review_endpoint=REVIEW_ENDPOINT,
        endpoint=PROD_ENDPOINT,
    )
    assert settings.review_api_token is None
    assert settings.api_token is None
    # endpoints still carry their canonical defaults
    assert settings.review_endpoint == REVIEW_ENDPOINT
    assert settings.endpoint == PROD_ENDPOINT


# --- ElinkSettings: request timeout -----------------------------------------------


def test_elink_settings_timeout_defaults():
    """An unset timeout falls back to the module default (seconds)."""
    assert ElinkSettings().timeout == DEFAULT_REQUEST_TIMEOUT


@pytest.mark.parametrize("bad", [0, -1, -0.5])
def test_elink_settings_rejects_nonpositive_timeout(bad):
    """A zero or negative timeout is a misconfiguration and is rejected up front."""
    with pytest.raises(ValidationError):
        ElinkSettings(timeout=bad)


# --- TimeoutHTTPAdapter: default-timeout injection ---------------------------------


def test_timeout_adapter_injects_default_when_unset(monkeypatch):
    """A request that carries no timeout gets the adapter's default."""
    captured = {}
    monkeypatch.setattr(
        HTTPAdapter, "send", lambda self, request, **kw: captured.update(kw)
    )
    TimeoutHTTPAdapter(timeout=7.0).send("req")
    assert captured["timeout"] == 7.0


def test_timeout_adapter_preserves_explicit_timeout(monkeypatch):
    """A caller-supplied timeout is never overridden by the default."""
    captured = {}
    monkeypatch.setattr(
        HTTPAdapter, "send", lambda self, request, **kw: captured.update(kw)
    )
    TimeoutHTTPAdapter(timeout=7.0).send("req", timeout=99.0)
    assert captured["timeout"] == 99.0


# --- get_elink_client: request timeout wiring -------------------------------------


@pytest.mark.parametrize("review", [True, False])
def test_get_elink_client_mounts_timeout_adapter(review):
    """Every scheme's adapter is a TimeoutHTTPAdapter carrying the configured timeout."""
    settings = ElinkSettings(
        review_api_token="review-token",
        api_token="prod-token",
        timeout=12.5,
    )
    session = get_elink_client(review=review, settings=settings)._get_session()
    for scheme in ("https://x", "http://x"):
        adapter = session.get_adapter(scheme)
        assert isinstance(adapter, TimeoutHTTPAdapter)
        assert adapter._timeout == 12.5


def test_get_elink_client_preserves_elinkapi_retry():
    """The timeout adapter inherits elinkapi's retry policy rather than dropping it."""
    adapter = get_elink_client(
        settings=_settings()
    )._get_session().get_adapter("https://x")
    retry = adapter.max_retries
    assert retry.total == 5
    assert set(retry.status_forcelist) == {408, 500, 502, 503, 504}


@pytest.fixture
def slow_server(monkeypatch):
    """A local server whose every GET sleeps well past any test timeout."""
    # Skip urllib3's backoff sleeps so exhausting retries is fast.
    monkeypatch.setattr(Retry, "sleep", lambda self, response=None: None)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            time.sleep(5)
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    server.server_close()
    thread.join()


def test_elink_call_times_out_instead_of_hanging(slow_server):
    """A real E-Link read aborts on the request timeout rather than blocking on a hung server.

    Without the timeout the call would block on the server's 5s sleep (per attempt); with it,
    the read is bounded to 0.1s and the retries exhaust quickly. The read timeout surfaces as
    a ``ConnectionError`` (the retry layer wraps it), so this pins the symptom, not a hang.
    """
    client = get_elink_client(
        settings=ElinkSettings(review_api_token="x", timeout=0.1)
    )
    client.target = f"http://127.0.0.1:{slow_server.server_port}/"

    start = time.monotonic()
    with pytest.raises(requests.exceptions.ConnectionError) as excinfo:
        client.get_single_record(1)
    elapsed = time.monotonic() - start

    assert "timed out" in str(excinfo.value).lower()
    assert elapsed < 3.0  # bounded; the server would otherwise hold each attempt for 5s


# --- query pagination: retry + timeout reach pages 2+ (M3) -------------------------

# A minimal page-1 record body: just the fields RecordResponse requires.
_PAGE1_BODY = (
    b'[{"title": "p1", "site_unique_id": "mp-1", "product_type": "TR"}]'
)
_PAGE2_BODY = (
    b'[{"title": "p2", "site_unique_id": "mp-1", "product_type": "TR"}]'
)


def _paged_server(monkeypatch, page2_handler):
    """Start a two-page E-Link query server; ``page2_handler`` serves page 2+.

    Page 1 (any ``/records`` GET without ``page=2``) returns one record plus a ``next`` link
    pointing at ``/elink2api/records?page=2`` and ``x-total-count: 2`` -- the shape elinkapi's
    ``Query`` paginates on. Requests for page 2 are delegated to ``page2_handler(handler)``,
    which each test uses to inject a transient failure or a hang. Returns the running server;
    the caller is responsible for ``client.target`` and teardown via the ``paged_server``
    fixtures below.
    """
    monkeypatch.setattr(Retry, "sleep", lambda self, response=None: None)
    monkeypatch.setenv("NO_PROXY", "127.0.0.1")

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if "page=2" in self.path:
                page2_handler(self)
                return
            self.send_response(200)
            self.send_header("x-total-count", "2")
            self.send_header("Link", '</elink2api/records?page=2>; rel="next"')
            self.send_header("Content-Length", str(len(_PAGE1_BODY)))
            self.end_headers()
            self.wfile.write(_PAGE1_BODY)

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread


def _client_for(server, timeout=30.0):
    """A review client pointed at the local ``server`` with its ``/elink2api/`` base."""
    client = get_elink_client(
        settings=ElinkSettings(review_api_token="x", timeout=timeout)
    )
    client.target = f"http://127.0.0.1:{server.server_port}/elink2api/"
    return client


def test_query_records_returns_session_query_with_retry_and_timeout(monkeypatch):
    """``query_records`` returns a query whose page fetches carry the retry+timeout session.

    The base ``elinkapi`` ``Query`` would advance pages with a bare ``requests.get``; the
    subclass instead owns a session whose adapters are `TimeoutHTTPAdapter`s that inherit
    elinkapi's retry policy -- so every page, not just the first, is retried and timed out.
    """

    def ok_page2(handler):
        handler.send_response(200)
        handler.send_header("Content-Length", str(len(_PAGE2_BODY)))
        handler.end_headers()
        handler.wfile.write(_PAGE2_BODY)

    server, thread = _paged_server(monkeypatch, ok_page2)
    try:
        query = _client_for(server).query_records(site_unique_id="mp-1")
        assert type(query).__name__ == "_SessionQuery"
        adapter = query._session.get_adapter("https://x")
        assert isinstance(adapter, TimeoutHTTPAdapter)
        assert set(adapter.max_retries.status_forcelist) == {408, 500, 502, 503, 504}
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_query_pagination_retries_transient_error_on_page_two(monkeypatch):
    """A transient 5xx on page 2 is retried (via the session), not raised.

    The base ``Query`` fetches page 2 with a bare ``requests.get`` that has no retry adapter, so
    this 503 would propagate and abort the scan. Routed through the session, the retry layer
    rides over it and the full two-record scan completes.
    """
    hits = {"n": 0}

    def flaky_page2(handler):
        hits["n"] += 1
        if hits["n"] <= 2:  # fail twice, then succeed -- within the total=5 budget
            handler.send_response(503)
            handler.send_header("Content-Length", "0")
            handler.end_headers()
            return
        handler.send_response(200)
        handler.send_header("Content-Length", str(len(_PAGE2_BODY)))
        handler.end_headers()
        handler.wfile.write(_PAGE2_BODY)

    server, thread = _paged_server(monkeypatch, flaky_page2)
    try:
        records = list(_client_for(server).query_records(site_unique_id="mp-1"))
        ids = [r.title for r in records]
        assert ids == ["p1", "p2"]  # both pages yielded; page 2 survived the 503s
        assert hits["n"] == 3  # two failures retried, third succeeded
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


def test_query_pagination_times_out_instead_of_hanging_on_page_two(monkeypatch):
    """A hung page-2 connection aborts on the timeout rather than blocking the scan forever.

    The base ``Query``'s bare ``requests.get`` for page 2 carries no timeout, so a stalled
    server would hang the iteration indefinitely. The session's `TimeoutHTTPAdapter` bounds it;
    the read timeout surfaces as a ``ConnectionError`` once retries exhaust.
    """

    def hang_page2(handler):
        time.sleep(5)
        handler.send_response(200)
        handler.send_header("Content-Length", "0")
        handler.end_headers()

    server, thread = _paged_server(monkeypatch, hang_page2)
    try:
        query = _client_for(server, timeout=0.1).query_records(site_unique_id="mp-1")
        start = time.monotonic()
        with pytest.raises(requests.exceptions.ConnectionError) as excinfo:
            list(query)
        elapsed = time.monotonic() - start
        assert "timed out" in str(excinfo.value).lower()
        assert elapsed < 3.0  # bounded; the server would otherwise hold each attempt for 5s
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
