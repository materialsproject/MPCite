import base64
import hashlib
import re
from collections.abc import Iterable, Sequence
from datetime import date
from typing import Any, Literal, Self
from uuid import UUID

from elinkapi import Identifier, Organization, Person, Record, RelatedIdentifier
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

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


MP_SPONSOR_NAME = "USDOE Office of Science (SC), Basic Energy Sciences (BES) (SC-22)"
"""Canonical E-Link ``name`` of the Materials Project core funding sponsor."""

MP_SPONSOR_IDENTIFIERS = [
    Identifier(type="CN_DOE", value="AC02-05CH11231"),
    Identifier(type="CN_NONDOE", value="EDCBEE"),
]
"""Identifiers E-Link requires on the MP core sponsor (the DOE contract number and the
accompanying non-DOE contract number)."""

MATERIALS_URL = "https://next-gen.materialsproject.org/materials"
"""Base of the per-material landing pages; a material DOI resolves to ``{MATERIALS_URL}/{id}``."""


class MinimumDARecord(Record):
    """Submission template for a core, MP-funded dataset (DA) DOI.

    Supplies the Materials Project defaults required for submission (the LBNL-MP
    researching and DOE sponsor organizations, the Persson author and site ownership),
    leaving ``title`` to the caller. ``site_url`` defaults to the material's own landing page
    when ``site_unique_id`` is a bare material id (e.g. ``mp-149`` ->
    ``https://next-gen.materialsproject.org/materials/mp-149``); otherwise it must be given.
    """

    product_type: str = Field(default="DA")
    title: str  # Required
    organizations: list[Organization] = Field(
        default_factory=lambda: [
            Organization(type="RESEARCHING", name="LBNL Materials Project (LBNL-MP)"),
            Organization(
                type="SPONSOR",
                name=MP_SPONSOR_NAME,
                identifiers=[i.model_copy(deep=True) for i in MP_SPONSOR_IDENTIFIERS],
            ),  # sponsor org is necessary for submission
        ]
    )
    persons: list[Person] = Field(
        default_factory=lambda: [Person(type="AUTHOR", last_name="Persson")]
    )
    site_ownership_code: str = Field(default="LBNL-MP")
    access_limitations: list[str] = Field(default_factory=lambda: ["UNL"])
    publication_date: date = Field(default_factory=date.today)
    site_url: str

    @model_validator(mode="before")
    @classmethod
    def _default_site_url(cls, data: Any) -> Any:
        """Fill ``site_url`` with the material landing page when it can be derived."""
        if isinstance(data, dict) and data.get("site_url") is None:
            site_unique_id = data.get("site_unique_id")
            if isinstance(site_unique_id, str) and MATERIAL_ID_PATTERN.match(
                site_unique_id
            ):
                data = {**data, "site_url": f"{MATERIALS_URL}/{site_unique_id}"}
        return data

    @field_validator("site_unique_id")
    @classmethod
    def _check_site_unique_id(cls, value: str | None) -> str | None:
        """Enforce the core namespaces (``core-sub:`` or a bare material id) when set."""
        if value is None:
            return value
        return validate_site_unique_id(value, allowed={"core-sub", "material"})


class ContribsDoiRequest(Record):
    """Submission template for an independent (non-MP-funded) MPContribs dataset DOI.

    Prefer :meth:`for_project`, which fills in the ``site_unique_id``, the ``RN`` and award
    identifiers and the ``RELEASE`` person from MP conventions.

    Attributes:
        persons: AUTHORs in citation order (at least one), exactly one ``RELEASE`` person
            (the releasing official, with an email; E-Link requires one for lab users), and
            optionally a corresponding author as ``Person(type="CONTACT", email=[...])``.
        organizations: Funders as ``type="SPONSOR"``, where the organization ``name``
            is the exact DOE program office (for DOE funders) and each award number is
            an ``Identifier`` of type ``CN_DOE`` (DOE) or ``CN_NONDOE`` (non-DOE), plus the
            RESEARCHING organization.
        description: The MPContribs project description.
        doi_infix: The custom infix OSTI inserts into the minted DOI, defaulting to
            ``"mpcontribs"`` so contributed-dataset DOIs are branded as such (lowercase,
            matching the existing ``10.17188/mpcontribs/{osti_id}`` DOIs).
        keywords: Optional. Keywords associated with this DOI.
        related_identifiers: Optional. DOIs of publications the data supports, recorded
            as ``type="DOI", relation="IsSupplementTo"``.
    """

    site_ownership_code: str = Field(
        "LBNL-MP",
        description="Site Code where user has sufficient permissions to perform desired actions",
    )

    product_type: str = Field(default="DA")
    # --- Required ---
    title: str  # MPContribs project title
    site_url: str  # the project's landing page
    persons: list[Person]  # AUTHORs + one RELEASE (+ optional CONTACT)
    organizations: list[Organization]  # funders as SPONSOR orgs
    description: str  # MPContribs project description
    # Defaults to "Y": the primary contributed-dataset path (ESA MPContribs projects) is
    # DOE-funded. Path B community (non-DOE) projects override it back to "N".
    doe_funded_flag: str = Field(default="Y")
    access_limitations: list[str] = Field(default_factory=lambda: ["UNL"])
    # Lowercase, per the ProgramBook F.10 field mapping; matches the existing MPContribs DOIs
    # (10.17188/mpcontribs/{osti_id}). Minted DOIs are permanent, so the case is load-bearing.
    doi_infix: str = Field(default="mpcontribs")
    publication_date: date = Field(default_factory=date.today)

    @field_validator("site_unique_id")
    @classmethod
    def _check_site_unique_id(cls, value: str | None) -> str | None:
        """Enforce the ``contribs:`` namespace when set."""
        if value is None:
            return value
        return validate_site_unique_id(value, allowed={"contribs"})

    @model_validator(mode="after")
    def _check_persons(self) -> Self:
        """Require at least one AUTHOR and exactly one RELEASE person with an email."""
        if not any(p.type == "AUTHOR" for p in self.persons):
            raise ValueError("ContribsDoiRequest needs at least one AUTHOR person.")
        releasers = [p for p in self.persons if p.type == "RELEASE"]
        if len(releasers) != 1:
            raise ValueError(
                "ContribsDoiRequest needs exactly one RELEASE person (the releasing "
                f"official); got {len(releasers)}."
            )
        if not any(e for e in (releasers[0].email or [])):
            raise ValueError(
                "The RELEASE person needs an email; E-Link requires one for lab users."
            )
        return self

    @classmethod
    def for_project(
        cls,
        project_id: str,
        *,
        title: str,
        description: str,
        site_url: str,
        authors: Sequence[Person],
        release_official: Person,
        sponsors: Sequence[Organization],
        research_organizations: Sequence[Organization],
        platform_award_ids: Sequence[Identifier] = (),
        related_identifiers: Sequence[RelatedIdentifier] = (),
        keywords: Sequence[str] = (),
        publication_date: date | None = None,
        **overrides: Any,
    ) -> "ContribsDoiRequest":
        """Build the E-Link record for an MPContribs project (ProgramBook ARCH-69 mapping).

        Args:
            project_id: The MPContribs project id. Hashed into ``site_unique_id`` with
                :func:`contribs_site_id` and also recorded verbatim as an ``RN`` identifier,
                since the hash cannot be reversed.
            title: The project title.
            description: The project description.
            site_url: The project's landing page.
            authors: The project's persons in citation order: ``AUTHOR``s (at least one)
                and optionally a ``CONTACT``.
            release_official: The releasing official. Stored with ``type="RELEASE"``; must
                carry an email.
            sponsors: Funders as ``type="SPONSOR"`` organizations, each award an
                ``Identifier`` of type ``CN_DOE`` or ``CN_NONDOE`` on the organization. Their
                ``CN_DOE`` values are repeated at record level, which OSTI requires.
            research_organizations: The ``type="RESEARCHING"`` organizations that did the
                work (at least one), ideally with a ``ror_id``. There is no default, so a
                project is never attributed to an institution the caller did not name.
            platform_award_ids: Record-level-only awards, e.g. MP's platform award
                ``Identifier(type="CN_NONDOE", value="EDCBEE")``. Never put on a sponsor.
            related_identifiers: Related works, e.g. ``IsSupplementTo`` publication DOIs.
            keywords: Keywords for the record.
            publication_date: Publication date, set once at first publication. Defaults to
                today. ``released_to_osti_date`` is left unset for the releasing consumer to
                own; pass it through ``overrides`` if a caller needs it.
            **overrides: Any other ``ContribsDoiRequest`` field, e.g.
                ``doe_funded_flag="N"`` for a non-DOE project.

        Returns:
            The record, ready for :meth:`mp_cite.OstiClient.find_or_create`.

        Raises:
            ValueError: If ``project_id`` is not a valid slug, a sponsor is not
                ``type="SPONSOR"``, ``research_organizations`` is empty or holds one that is
                not ``type="RESEARCHING"``, or the persons fail validation.
        """
        for org in sponsors:
            if org.type != "SPONSOR":
                raise ValueError(
                    f"sponsors must be type='SPONSOR' organizations; got {org.type!r} "
                    f"for {org.name!r}."
                )
        if not research_organizations:
            raise ValueError(
                "research_organizations needs at least one organization; OSTI requires a "
                "RESEARCHING organization to submit a record."
            )
        for org in research_organizations:
            if org.type != "RESEARCHING":
                raise ValueError(
                    "research_organizations must be type='RESEARCHING' organizations; got "
                    f"{org.type!r} for {org.name!r}."
                )

        identifiers: list[Identifier] = [Identifier(type="RN", value=project_id)]
        seen: set[tuple[str, str]] = set()
        for org in sponsors:
            for ident in org.identifiers or []:
                key = (ident.type, ident.value)
                if ident.type == "CN_DOE" and key not in seen:
                    seen.add(key)
                    identifiers.append(ident.model_copy(deep=True))
        identifiers.extend(i.model_copy(deep=True) for i in platform_award_ids)

        published = publication_date or date.today()
        fields: dict[str, Any] = {
            "title": title,
            "description": description,
            "site_url": site_url,
            "site_unique_id": contribs_site_id(project_id),
            "identifiers": identifiers,
            "persons": [
                *(p.model_copy(deep=True) for p in authors),
                release_official.model_copy(update={"type": "RELEASE"}, deep=True),
            ],
            "organizations": [
                *(o.model_copy(deep=True) for o in sponsors),
                *(o.model_copy(deep=True) for o in research_organizations),
            ],
            "related_identifiers": [
                r.model_copy(deep=True) for r in related_identifiers
            ]
            or None,
            "keywords": list(keywords) or None,
            "publication_date": published,
            # `released_to_osti_date` is deliberately left unset. The ProgramBook (ARCH-69)
            # proposes the first-publish date, but that rule is unconfirmed with OSTI and the
            # value is owned by the releasing consumer, not this package. Pass it via
            # `overrides` if a caller needs to set it explicitly.
        }
        fields.update(overrides)
        return cls(**fields)


class RecordUpdate(BaseModel):
    """Fields to set on an existing record in a revision (see `OstiClient.update_record`).

    Only the fields you set are sent; unset fields are left as they are on the record. A
    field set to ``None`` explicitly counts as set and is sent as null. A list field set here **replaces the whole list** (E-Link's PATCH replaces child arrays),
    so pass the complete list -- or use `RecordAppend` to add items to it instead.
    Unknown field names are rejected.
    """

    model_config = ConfigDict(extra="forbid")

    title: str | None = None
    description: str | None = None
    site_url: str | None = None
    keywords: list[str] | None = None
    persons: list[Person] | None = None
    organizations: list[Organization] | None = None
    identifiers: list[Identifier] | None = None
    related_identifiers: list[RelatedIdentifier] | None = None
    subject_category_code: list[str] | None = None


class RecordAppend(BaseModel):
    """Items to add to the end of an existing record's lists in a revision.

    Items the record already holds are skipped, so a retried append never adds an item
    twice. The append is done by the server (JSON Patch ``/field/-``), so it cannot
    overwrite items another writer added in the meantime. The exception is a list that was
    empty when the record was fetched: it has to be created, so the whole field is set.
    Unknown field names are rejected.
    """

    model_config = ConfigDict(extra="forbid")

    keywords: list[str] | None = None
    persons: list[Person] | None = None
    organizations: list[Organization] | None = None
    identifiers: list[Identifier] | None = None
    related_identifiers: list[RelatedIdentifier] | None = None
    subject_category_code: list[str] | None = None


class OrganizationAuthority(BaseModel):
    """One entry of an E-Link organization authority list (``/authority/*organizations``)."""

    code: str
    name: str
