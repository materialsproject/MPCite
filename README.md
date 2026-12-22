# MPCite

Materials Project wrapper around OSTI's [E-Link v2](https://www.osti.gov/elink2api/) API for minting and managing DOIs.

`OstiClient` is the single entry point. It handles both **Core** and **MPContribs** DOIs, wrapping [`elinkapi`](https://pypi.org/project/elinkapi/) with MP conventions and validation. It holds no state - persisting minted DOIs is each pipeline's job.

## Install

```bash
uv sync      # or: pip install -e .
```

## Configure

Credentials are read from the environment, prefixed with `ELINK_`.

| Variable | Purpose |
|---|---|
| `ELINK_API_TOKEN` | Production bearer token |
| `ELINK_REVIEW_API_TOKEN` | Review bearer token |
| `ELINK_ENDPOINT` / `ELINK_REVIEW_ENDPOINT` | Override endpoints (defaults point at OSTI) |

Build a client with `OstiClient.for_review()` or `OstiClient.for_production()`.

## Record templates

Both are `elinkapi.Record` subclasses with MP defaults baked in.

- **`MinimumDARecord`**: core DOI. `title` is required. The LBNL-MP org, DOE sponsor and Persson author are defaulted. `site_url` defaults to the material's own page (`…/materials/mp-149`) when `site_unique_id` is a bare material id; otherwise pass it.
- **`ContribsDoiRequest`**: MPContribs DOI. Build it with **`ContribsDoiRequest.for_project(project_id, ...)`**, which sets the hashed `site_unique_id`, an `RN` identifier holding the project id, the sponsors' `CN_DOE` numbers repeated at record level (OSTI requires both), any platform award (`CN_NONDOE`, record level only) and the `RELEASE` person. `research_organizations` is required: name the institutions that did the work (there is no LBNL default). The model requires at least one `AUTHOR` and exactly one `RELEASE` person with an email.

### `site_unique_id`

The idempotency key used by `find_or_create` to avoid duplicate DOIs. Namespaced so systems sharing the OSTI account can't collide. Build/validate via helpers:

| Helper | Format |
|---|---|
| `core_submission_site_id(uuid)` | `core-sub:<base32 of the UUID>` |
| `contribs_site_id(project_id)` | `contribs:<base32 of the first 16 bytes of sha256(project_id)>` |
| `material_site_id("mp-149")` | `mp-149` (bare, validated) |

OSTI's server caps `site_unique_id` at **36 characters** (`elinkapi` itself does not enforce this). Both prefixed forms carry a 26-char base32 payload of 16 bytes, so they are always 35 chars. `core-sub:` encodes the UUID losslessly. `contribs:` **hashes** the project id, so a project id of any length fits, and ids sharing a prefix never collide. The hash is one-way: recompute it from the project id for lookups, and read the project id back from the record's `RN` identifier. `validate_site_unique_id` rejects malformed or over-long ids, including the old raw `contribs:<slug>` form. Templates validate this field (Core accepts `core-sub:`/material, Contribs accepts `contribs:`).

## Usage

### Mint a Core DOI

```python
from mp_cite import OstiClient, MinimumDARecord

record = MinimumDARecord(title="Foo", site_unique_id="mp-149")
client = OstiClient.for_production()

client.submit_new_record(record, state="submit")  # live; use "save" to draft
```

### Mint an MPContribs DOI

```python
from mp_cite import ContribsDoiRequest, Identifier, Organization, Person

record = ContribsDoiRequest.for_project(
    "esa_gc_co2rr_b30",
    title="Foo",
    description="FooBar",
    site_url="https://next-gen.materialsproject.org/contributions/esa_gc_co2rr_b30",
    authors=[Person(type="AUTHOR", first_name="Ada", last_name="Lovelace")],
    release_official=Person(type="RELEASE", last_name="Official", email=["official@lbl.gov"]),
    sponsors=[
        Organization(
            type="SPONSOR",
            name="USDOE Office of Science (SC)",
            identifiers=[Identifier(type="CN_DOE", value="AC02-05CH11231")],
        )
    ],
    research_organizations=[
        Organization(
            type="RESEARCHING",
            name="Lawrence Berkeley National Laboratory",
            ror_id="02jbv0t02",
        )
    ],
    platform_award_ids=[Identifier(type="CN_NONDOE", value="EDCBEE")],
)
resp = client.find_or_create(record, state="submit")
```

### Idempotent mint

Returns the existing record if exactly one matches `site_unique_id`, else submits. Matching is filtered **client-side for exact equality** (E-Link's `site_unique_id` query can substring-match). Raises if more than one exact match exists. If the submit itself races another create and gets a `409`, the existing record is adopted instead of duplicated.

```python
resp = client.find_or_create(record, state="submit")
```

### Wait for release

Release is asynchronous. `release_status(osti_id)` checks once, without waiting, and returns the released record (with its `doi`) or raises:

| Exception | When | Typical handling |
|---|---|---|
| `OstiReleasePending` | `SA`, `SR`, `SO`, `SV` | Retry later (e.g. Dagster `RetryRequested` or a sensor) |
| `OstiReleaseFailed` | `SF`, `SX`; `.message` has E-Link's audit-log text | Fail; needs an operator |
| `OstiDoiMissing` | Released but no `doi` | Fail |
| `OstiUnknownStatus` | Any other status | Fail |

`wait_for_release(osti_id, timeout=..., interval=...)` loops over it with `time.sleep`, for scripts and tests. Don't block an orchestrator step with it.

### Update a DOI

`update_record` is the one way to revise a record. It sends a single JSON Patch, so one call makes at most one revision:

- `changes=RecordUpdate(...)` sets fields. Only the fields you set are sent, and a list field you set **replaces** the whole list.
- `append=RecordAppend(...)` adds items to the end of list fields. Items the record already holds are skipped. The server does the append (`/field/-`), so items another writer added in the meantime are kept (unless the list was empty when fetched, in which case the whole field is set). `append_to_record(...)` is shorthand.
- `state` is **required**: `"submit"` sends the revision on for release (a revision of a released record needs it to go live), `"save"` keeps a draft. `"save"` is refused on a released record. With no changes or appended items, the call only moves the record to `state`.
- The record is fetched first, and the update is refused while it is mid-release (`SR`/`SO`).

Unknown field names in `RecordUpdate`/`RecordAppend` raise a validation error.

**Retries never stack duplicate revisions.** If the record is already in the requested `state` and holds every value and appended item, the PATCH is skipped. With `edit_reason` (your pipeline's publish id) it is skipped only once some revision carries that `edit_reason`. The current revision is checked first, and older ones are fetched newest-first only when needed. Otherwise a revision tagged with it is made, so every publish shows up in OSTI's history. E-Link rewrites ORCIDs (no hyphens) and ROR ids (bare) on write, and the comparison allows for that.

"In the requested state" means `SA` for `"save"`, and `SV` or `R` for `"submit"`. So `state="submit"` always submits a draft, and resubmits a record that failed validation or release (`SF`/`SX`), even if its values are unchanged.

```python
from mp_cite import RecordAppend, RecordUpdate, RelatedIdentifier

client.update_record(
    osti_id,
    RecordUpdate(description="Updated description"),
    append=RecordAppend(
        related_identifiers=[
            RelatedIdentifier(type="DOI", relation="IsSupplementTo", value="10.1234/paper")
        ]
    ),
    state="submit",
    edit_reason="publish-2024-06-01",
)
```

### Other operations

| Method | Does |
|---|---|
| `get_record(osti_id)` | Fetch one record |
| `query_records(**params)` | Search E-Link (paginated iterable) |
| `delete_record(osti_id, reason)` | Delete (reason required) |
| `.elink` | Escape hatch to the raw `elinkapi.Elink` client |

OSTI rejecting a record or revision surfaces as elinkapi's `BadRequestException` or `ForbiddenException`, re-exported from `mp_cite` along with `ConflictException`.

### Authority validation

Read-only helpers that check a record's values against OSTI's authority/validation endpoints before you write it (no token required). They are not called automatically — a pipeline invokes them while assembling a record. Requests are retried up to 5 times on `408`, `500`, `502`, `503`, `504` and connection failures. If the error persists they raise `niquests.HTTPError`, or `niquests.ConnectionError` when OSTI can't be reached.

| Method | Does |
|---|---|
| `validate_contract_number(value)` | Validate a DOE contract/award (`CN_DOE`) and return its canonical form. OSTI normalizes the `DE-` prefix away (`DE-AC02-05CH11231` → `AC02-05CH11231`); an unrecognized number raises `ValueError`. Do **not** run it on non-DOE awards (`CN_NONDOE`, e.g. `EDCBEE`) — the validator rejects those by design. |
| `resolve_organization(name, kind)` | Confirm an org name against the `"sponsor"` or `"research"` authority, returning the canonical spelling. Matching ignores case and tries an exact match, then a prefix, then a substring; no match or more than one raises `ValueError`. A short name resolves to the fuller canonical form (e.g. `"Lawrence Berkeley National Laboratory"` → `"Lawrence Berkeley National Laboratory (LBNL), Berkeley, CA (United States)"`). |

## Logging

The client emits [structlog](https://www.structlog.org/) events at the workflow decisions a pipeline needs to audit after an unsupervised run. `mp_cite` is a library, so it only emits — it never calls `structlog.configure()`. **The application owns rendering, levels and routing** (e.g. wiring structlog through the standard-library `logging` its orchestrator already configures). Unconfigured, structlog's own default renderer applies.

Events are dotted, lower-case names carrying structured key/value context, so they stay greppable and machine-parseable:

| Event | Level | When |
|---|---|---|
| `find_or_create.found_existing` | info | An existing record matched `site_unique_id`; nothing created |
| `find_or_create.created` | info | No match, so a new record was submitted |
| `find_or_create.adopted_on_conflict` | info | A `409` race was resolved by adopting the record another writer created |
| `find_or_create.duplicate_matches` / `.conflict_unresolved` | warning | More than one record matches (data problem), or a `409` with no unique follow-up match |
| `update_record.patched` | info | A revision was sent (`set_fields`, `append_fields`, `operations`, `edit_reason`) |
| `update_record.skipped` | info | The PATCH was skipped as already-applied (idempotent no-op) |
| `update_record.revision_walk` | debug | The `edit_reason` history walk, with `revisions_fetched` and `found` |
| `update_record.resubmit_failed` | warning | A failed record with the same `edit_reason` was about to be resubmitted (raises) |
| `release_status.released` | info | Released, with `doi` |
| `release_status.pending` | debug | Still pending (fires on every poll, hence debug) |
| `release_status.failed` / `.unknown` / `.doi_missing` | warning | Terminal failure, unexpected status, or released without a `doi` |

## Tests

```bash
uv run pytest
```

Live tests run against the E-Link review environment when `ELINK_REVIEW_API_TOKEN` is set in the environment and are skipped otherwise. Set `ELINK_RUN_RELEASE_TESTS=1` to also run the tests that submit records for release (the release-and-revise test can take about 10 minutes).
