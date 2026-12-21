import base64
import hashlib
import re
from collections.abc import Iterable
from typing import Literal
from uuid import UUID


CORE_SUBMISSION_PREFIX = "core-sub:"
CONTRIBS_PREFIX = "contribs:"

# TODO: Remove once elinkapi gets updated

# OSTI's E-Link server caps ``site_unique_id`` at 36 characters (enforced server-side at
# submit: "Source unique ID must be 36 characters or less."; not mirrored by elinkapi's client
# model). Every well-formed id -- material, ``core-sub:``, or ``contribs:`` -- must fit within it.
MAX_SITE_UNIQUE_ID_LEN = 36

# A bare (un-prefixed) material id, e.g. ``mp-1234`` or ``mvc-12``.
MATERIAL_ID_PATTERN = re.compile(r"\A(?:mp|mvc)-\d+\Z")

_CONTRIBS_PROJECT_PATTERN = re.compile(r"\A[A-Za-z0-9_-]+\Z")

# The payload after ``core-sub:`` or ``contribs:`` is 16 bytes encoded as lowercase base32: 26 chars
# For ``core-sub:`` the bytes are the submission UUID itself (lossless, see
# ``core_submission_site_id``); for ``contribs:`` they are the first 16 bytes of the SHA-256 of
# the project id (see ``contribs_site_id``).
_BASE32_PATTERN = re.compile(r"\A[a-z2-7]+\Z")

Namespace = Literal["core-sub", "contribs", "material"]
_ALL_NAMESPACES: frozenset[Namespace] = frozenset(("core-sub", "contribs", "material"))


def _is_submission_payload(payload: str) -> bool:
    """Return whether ``payload`` is a lowercase base32 encoding of exactly 16 bytes.

    The structural check for the payload of a ``core-sub:`` or ``contribs:`` id: lowercase
    base32 alphabet (``a-z2-7``) that decodes to exactly 16 bytes. This rejects truncated or
    hyphenated UUIDs, raw project slugs, and arbitrary strings while accepting what
    ``core_submission_site_id`` and ``contribs_site_id`` emit.
    """
    if not _BASE32_PATTERN.match(payload):
        return False
    padding = "=" * ((-len(payload)) % 8)
    try:
        decoded = base64.b32decode(payload.upper() + padding)
    except ValueError:  # binascii.Error (a ValueError) on malformed base32 lengths
        return False
    return len(decoded) == 16


# Optionally used by outside callers for consistent formatting of id
def core_submission_site_id(submission_uuid: str | UUID) -> str:
    """Build the ``core-sub:<base32-uuid>`` id for a core submission.

    The UUID is encoded as lowercase base32 (no padding) so the whole id fits OSTI's 36-char
    ``site_unique_id`` cap (``core-sub:`` + 26 chars = 35) without losing any of its 128 bits.

    Args:
        submission_uuid: The submission's UUID, as a :class:`~uuid.UUID` or any string a
            :class:`~uuid.UUID` can parse.

    Returns:
        The namespaced id, e.g. ``"core-sub:ci2fm6asgrlhqerukz4bencwpa"``.

    Raises:
        ValueError: If ``submission_uuid`` is not a valid UUID.
    """
    uuid = (
        submission_uuid
        if isinstance(submission_uuid, UUID)
        else UUID(str(submission_uuid))
    )
    # A hyphenated UUID is 36 chars, so ``core-sub:`` + UUID (45) would overflow E-Link's
    # 36-char cap. Encode the 16 raw bytes as lowercase base32 (26 chars, total 35) instead:
    # losslessly reversible, so no uniqueness is sacrificed.
    payload = base64.b32encode(uuid.bytes).decode("ascii").rstrip("=").lower()
    return f"{CORE_SUBMISSION_PREFIX}{payload}"


# Used by outside callers for consistent formatting of id
def contribs_site_id(project_id: str) -> str:
    """Build the ``contribs:<hash>`` id for an MPContribs project.

    The project id is hashed rather than embedded, so every project id -- whatever its
    length -- maps to a fixed 35-char id within OSTI's 36-char ``site_unique_id`` cap, and two
    ids that share a long prefix can never collapse onto the same value. The payload is the
    first 16 bytes (128 bits) of the SHA-256 of the UTF-8 project id, as lowercase base32 with
    no padding (26 chars). The project id is hashed exactly as given (no case folding).

    Args:
        project_id: The MPContribs project identifier (a slug of ``[A-Za-z0-9_-]``).

    Returns:
        The namespaced id, e.g. ``"contribs:mbbdb5ncmb5i6b7qxpg5dhuo5e"``.

    Raises:
        ValueError: If ``project_id`` is empty or contains characters outside
            ``[A-Za-z0-9_-]``.
    """
    if not _CONTRIBS_PROJECT_PATTERN.match(project_id):
        raise ValueError(
            f"invalid MPContribs project_id {project_id!r}; expected a slug of "
            "[A-Za-z0-9_-]."
        )
    digest = hashlib.sha256(project_id.encode("utf-8")).digest()[:16]
    payload = base64.b32encode(digest).decode("ascii").rstrip("=").lower()
    return f"{CONTRIBS_PREFIX}{payload}"


# Used by outside callers for consistent formatting of id
def material_site_id(material_id: str) -> str:
    """Return ``material_id`` if it is a valid bare material id.

    Material DOIs are un-prefixed, so this is an identity-with-validation rather than a
    prefixing builder; it exists so callers reach every id form through one place.

    Args:
        material_id: A bare material id such as ``"mp-1234"``.

    Returns:
        ``material_id`` unchanged.

    Raises:
        ValueError: If it does not match :data:`MATERIAL_ID_PATTERN`.
    """
    if not MATERIAL_ID_PATTERN.match(material_id):
        raise ValueError(
            f"invalid material id {material_id!r}; expected e.g. 'mp-1234' "
            f"(pattern {MATERIAL_ID_PATTERN.pattern})."
        )
    return material_id


def validate_site_unique_id(
    value: str, *, allowed: Iterable[Namespace] | None = None
) -> str:
    """Return ``value`` if it is a well-formed ``site_unique_id``, else raise.

    The single enforcement point for the contract. ``core-sub:`` and ``contribs:`` ids must
    carry a 26-char base32 payload of 16 bytes, and anything else must be a bare material id
    (`MATERIAL_ID_PATTERN`).

    Args:
        value: The candidate ``site_unique_id``.
        allowed: The namespaces to accept, any of ``"core-sub"``, ``"contribs"``,
            ``"material"``. Defaults to all three. Pass a subset to restrict a context
            (e.g. a contribs record only permits ``"contribs"``).

    Returns:
        ``value`` unchanged when valid.

    Raises:
        ValueError: If ``value`` is empty, longer than `MAX_SITE_UNIQUE_ID_LEN`, malformed
            for its prefix, or in a namespace not in ``allowed``.
    """
    allowed = frozenset(allowed) if allowed is not None else _ALL_NAMESPACES

    if not value:
        raise ValueError(
            "site_unique_id must be a non-empty string; expected 'core-sub:<base32>', 'contribs:<base32>' (see core_submission_site_id / contribs_site_id), or a material id like 'mp-1234'."
        )

    if len(value) > MAX_SITE_UNIQUE_ID_LEN:
        raise ValueError(
            f"{value!r} is {len(value)} characters; OSTI caps site_unique_id at "
            f"{MAX_SITE_UNIQUE_ID_LEN}. Build ids with core_submission_site_id or "
            "contribs_site_id, which always fit."
        )

    if value.startswith(CORE_SUBMISSION_PREFIX):
        kind: Namespace = "core-sub"
        rest = value[len(CORE_SUBMISSION_PREFIX) :]
        # The payload is a UUID encoded as base32 by core_submission_site_id; validate that
        # structure (lowercase base32 decoding to 16 bytes), not a hyphenated UUID.
        if not _is_submission_payload(rest):
            raise ValueError(
                f"{value!r} has a '{CORE_SUBMISSION_PREFIX}' prefix but {rest!r} is not a "
                "base32-encoded UUID payload. Build it with core_submission_site_id."
            )
    elif value.startswith(CONTRIBS_PREFIX):
        kind = "contribs"
        rest = value[len(CONTRIBS_PREFIX) :]
        if not _is_submission_payload(rest):
            raise ValueError(
                f"{value!r} has a '{CONTRIBS_PREFIX}' prefix but {rest!r} is not a hashed "
                "project id payload. Build it with contribs_site_id(project_id)."
            )
    elif MATERIAL_ID_PATTERN.match(value):
        kind = "material"
    else:
        raise ValueError(
            f"{value!r} is not a valid site_unique_id; expected 'core-sub:<base32>', 'contribs:<base32>' (see core_submission_site_id / contribs_site_id), or a material id like 'mp-1234'."
        )

    if kind not in allowed:
        raise ValueError(
            f"{value!r} is a {kind!r} site_unique_id, which is not allowed here "
            f"(allowed: {sorted(allowed)})."
        )
    return value
