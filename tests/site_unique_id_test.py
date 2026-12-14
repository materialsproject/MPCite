"""Tests for the site_unique_id contract (mp_cite.site_id)."""

import base64
from uuid import UUID

import pytest

from mp_cite import (
    contribs_site_id,
    core_submission_site_id,
    material_site_id,
    validate_site_unique_id,
)
from mp_cite.models import MAX_SITE_UNIQUE_ID_LEN

_UUID = "12345678-1234-5678-1234-567812345678"
# A hyphenated UUID is 36 chars, so core-sub: + UUID (45) overflows OSTI's 36-char cap; the
# builder base32-encodes the 16 bytes into 26 chars (total 35) with no loss.
_CORE_SUB_ID = core_submission_site_id(_UUID)


def _decode_core_sub(site_id: str) -> UUID:
    """Reverse core_submission_site_id back to the original UUID (proves losslessness)."""
    payload = site_id.removeprefix("core-sub:")
    padded = payload.upper() + "=" * ((-len(payload)) % 8)
    return UUID(bytes=base64.b32decode(padded))


# --- builders ---------------------------------------------------------------------


def test_core_submission_site_id_encodes_uuid_to_fit_cap():
    built = core_submission_site_id(_UUID)
    assert built == core_submission_site_id(UUID(_UUID))  # str and UUID inputs agree
    assert built.startswith("core-sub:")
    assert len(built) <= MAX_SITE_UNIQUE_ID_LEN
    assert validate_site_unique_id(built) == built  # round-trips through the validator
    assert _decode_core_sub(built) == UUID(_UUID)  # lossless: decodes back to the UUID


def test_core_submission_site_id_rejects_non_uuid():
    with pytest.raises(ValueError):
        core_submission_site_id("not-a-uuid")


def test_contribs_site_id_valid_and_invalid():
    assert contribs_site_id("carrier_transport") == "contribs:carrier_transport"
    for bad in ["", "has space", "has:colon"]:
        with pytest.raises(ValueError):
            contribs_site_id(bad)


def test_contribs_site_id_rejects_overlong_project_id():
    # A slug has no lossless shortening, so an over-long one is rejected, not truncated.
    with pytest.raises(ValueError):
        contribs_site_id("a" * 50)
    # The longest slug that still fits the cap is accepted.
    budget = MAX_SITE_UNIQUE_ID_LEN - len("contribs:")
    built = contribs_site_id("a" * budget)
    assert len(built) == MAX_SITE_UNIQUE_ID_LEN
    assert validate_site_unique_id(built) == built


def test_validate_rejects_over_length_id():
    with pytest.raises(ValueError):
        validate_site_unique_id(f"core-sub:{_UUID}")  # 45 chars
    with pytest.raises(ValueError):
        validate_site_unique_id("contribs:" + "a" * 40)


@pytest.mark.parametrize("good", ["mp-1234", "mvc-12"])
def test_material_site_id_valid(good):
    assert material_site_id(good) == good


# Only "mp-" and "mvc-" prefixes are in scope; other emmet-style prefixes are rejected.
@pytest.mark.parametrize(
    "bad", ["mp-", "foo-1", "mp-1a", "contribs:x", "MP-1", "mol-9", "mb-1"]
)
def test_material_site_id_invalid(bad):
    with pytest.raises(ValueError):
        material_site_id(bad)


# --- validator --------------------------------------------------------------------


@pytest.mark.parametrize(
    "value",
    [
        _CORE_SUB_ID,  # base32-encoded UUID payload
        "contribs:my_project",
        "mp-1234",
        "mvc-7",
    ],
)
def test_validate_accepts_each_form(value):
    assert validate_site_unique_id(value) == value


@pytest.mark.parametrize(
    "value", ["", "no-namespace", "core-sub:nope", "contribs:bad id"]
)
def test_validate_rejects_malformed(value):
    with pytest.raises(ValueError):
        validate_site_unique_id(value)


def test_validate_rejects_none():
    with pytest.raises(ValueError):
        validate_site_unique_id(None)  # type: ignore[arg-type]


def test_validate_allowed_subset_rejects_other_namespace():
    # well-formed contribs id, but only material is permitted here
    with pytest.raises(ValueError):
        validate_site_unique_id("contribs:my_project", allowed={"material"})
    # the same id passes when its namespace is allowed
    assert (
        validate_site_unique_id("contribs:my_project", allowed={"contribs"})
        == "contribs:my_project"
    )


# --- malformed / malicious inputs -------------------------------------------------
# Injection- and traversal-flavored payloads across all three namespaces must raise.


@pytest.mark.parametrize(
    "bad",
    [
        "contribs:'; DROP TABLE records;--",  # SQL-ish injection in the slug
        "contribs:../../etc/passwd",  # path traversal
        "contribs:a b",  # space in slug
        "contribs:a\nb",  # embedded newline in slug
        "core-sub:' OR '1'='1",  # core-sub prefix, non-UUID payload
        f"core-sub:{_UUID}\n",  # trailing newline after an otherwise valid UUID
        "core-sub:",  # prefix only, empty UUID
        "contribs:",  # prefix only, empty slug
        "mp-1234\nmp-5678",  # two ids smuggled via an embedded newline
        "mp-1234\r",  # trailing carriage return
        "  mp-1234  ",  # surrounding whitespace is not trimmed away
        "MP-1234",  # wrong case for the material prefix
    ],
)
def test_validate_rejects_malicious_inputs(bad):
    with pytest.raises(ValueError):
        validate_site_unique_id(bad)


def test_contribs_site_id_rejects_injection_payloads():
    for bad in ["'; DROP TABLE x;--", "../../etc", "a\nb", "a b", "a:b"]:
        with pytest.raises(ValueError):
            contribs_site_id(bad)


# --- trailing-newline anchoring ---------------------------------------------------
# The id patterns are anchored with \A...\Z, so a trailing newline (which `$` would
# admit) is rejected on both the material and contribs paths. A site_unique_id must not
# carry a trailing newline — it flows into E-Link queries.


@pytest.mark.parametrize(
    "bad",
    ["mp-1234\n", "mvc-7\n", "contribs:my_project\n"],
)
def test_validate_rejects_trailing_newline(bad):
    with pytest.raises(ValueError):
        validate_site_unique_id(bad)


def test_builders_reject_trailing_newline():
    with pytest.raises(ValueError):
        material_site_id("mp-1234\n")
    with pytest.raises(ValueError):
        contribs_site_id("my_project\n")
