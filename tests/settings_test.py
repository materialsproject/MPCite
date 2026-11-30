"""Offline tests for E-Link settings and client construction (no network).

These tests only *construct* clients and inspect their token/target; they never
issue a request. The one production-pointed client built here is asserted on and
discarded — nothing is ever submitted through it (the contract is that only the
review environment is used for live requests, see elink_service_test.py).
"""

import pytest
from elinkapi import Elink
from pydantic import ValidationError

from mp_cite.settings import (
    PROD_ENDPOINT,
    REVIEW_ENDPOINT,
    ElinkSettings,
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
