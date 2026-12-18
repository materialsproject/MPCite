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
