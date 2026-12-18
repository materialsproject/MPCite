# Production Readiness Review — `contribs-doi`

Review of the `mp_cite` E-Link wrapper for use in unsupervised backend / Dagster
pipelines that mint **permanent** DOIs for the two MP domains (core materials and
MPContribs projects/datasets).

**Baseline at review time:** full suite green (202 passed, 12 live-env tests skipped),
`ruff check` clean. No correctness bugs found on the happy path. The design is sound
and the test coverage is genuinely good. The items below are the gaps that matter
specifically when **no human is watching** — their common theme is unbounded failure
modes (hangs, revisions, scans) and the lack of logs to diagnose them.

Severity legend: **High** = resolve before unsupervised production · **Medium** =
schedule soon · **Low** = polish.

---

## High

### H1 — No request timeout on any core E-Link call

The wrapped `elinkapi` (0.5.6) sets **no `timeout`** on any of its HTTP requests
(`get_single_record`, `query_records`, `post_new_record`, `patch_json`,
`delete_record`). A hung OSTI connection blocks a pipeline step **indefinitely**, with
no recovery short of killing the run.

- The wrapper's own authority helpers do it right: `_authority_get` uses `timeout=30.0`
  (`src/mp_cite/core.py:614`). But every DOI **read/write** goes through `elinkapi`,
  which is unbounded.

**Recommendation:** enforce a timeout on the `elink` client's session (wrap/replace its
`HTTPAdapter`, or patch so `request(..., timeout=…)` is always set), or — at minimum —
document that every orchestrator step must impose its own wall-clock timeout and treat a
timeout as a retryable failure.

**Resolved.** `get_elink_client` now returns a `_TimeoutElink` whose `_get_session`
re-mounts each adapter as a `TimeoutHTTPAdapter` (`src/mp_cite/settings.py`), so every call
that routes through `_get_session` — `get_single_record`, `query_records` (first page),
`post_new_record`, `patch_json`, `delete_record`, and the revision reads — carries a default
timeout (`ELINK_TIMEOUT`, default 30s, matching `_authority_get`). `elinkapi`'s retry policy
is inherited unchanged. The `Query` pagination GETs (pages 2+) originally bypassed this via a
bare module-level `requests.get`; that gap is now closed by the `_SessionQuery` subclass — see
**M3** below.

### H2 — Retry-dedup breaks silently if OSTI normalizes an unanticipated field

`update_record`'s idempotency gates entirely on `content_applied`
(`src/mp_cite/core.py:430`): the skip — **and** the `edit_reason` guard — only take
effect when `_matches` reports the stored content equals the desired content.

`_CANONICAL` (`src/mp_cite/core.py:116`) accounts for exactly two server-side
rewrites: `orcid` and `ror_id`. If OSTI normalizes **any other** field set via
`changes` — case-folding, whitespace trimming, date reformatting, or **list
reordering** (`_matches` compares lists positionally, `src/mp_cite/core.py:138`) —
then `content_applied` stays `False` on every retry. Each retry then issues a fresh
PATCH and **stacks unbounded revisions** on a permanent-DOI record. The `edit_reason`
key does **not** save you, because it is nested inside the `content_applied` branch
(`src/mp_cite/core.py:434-442`). There is no max-revision safety valve.

The live test `test_repeated_update_makes_no_second_patch`
(`tests/elink_service_test.py:382`) only pins the specific fields it sends; a field a
real pipeline sets but the test doesn't is unprotected.

**Recommendation:**
1. Extend the live idempotency test to cover **every field type** the pipelines will
   actually set via `changes` (especially list fields and dates).
2. Add a defensive cap or a logged warning when a revision that should be "already
   applied" re-patches, so runaway stacking is detectable.
3. Document the load-bearing assumption: *any OSTI normalization not encoded in
   `_CANONICAL` defeats retry-dedup.*

**Observed behavior (documented; confirmation pending).** A redundant PATCH — one whose
`changes` equal what the record already holds — is **not** a server-side no-op: OSTI
accepts it and increments the record's `revision` by one. The *content* is idempotent
(the field ends with the same value); the **revision history is not** — every accepted
PATCH is a new permanent revision, and the nested `edit_reason` is re-appended. This is
why the `content_applied` gate is load-bearing: when it misfires, each retry costs one
revision, bounded only by the orchestrator's retry count.

Minimal repro (review endpoint, `elinkapi` direct): PATCH `/title` to the value the
record already holds, then re-read — `revision` moves `3 → 4` with `title` unchanged.

**TODO (follow-ups):**
- [ ] Confirm empirically on the review server: does a byte-identical PATCH *always*
      bump `revision`, or does OSTI ever de-dup server-side? If it de-dups, H2
      downgrades to cosmetic.
- [ ] Land recommendations 1–3 above (extend the live idempotency test, add a
      re-patch warning / max-revision cap, record the `_CANONICAL` assumption in-code).

---

## Medium

### M1 — `find_or_create` can page through enormous result sets for short material ids

`find_or_create` → `_exact_matches` (`src/mp_cite/core.py:308`) relies on the
documented-but-unverified assumption that the `site_unique_id` query **substring**-
matches, so it filters client-side and iterates the `Query` until it finds 2 exact
matches **or exhausts all pages**. First-time mint of a short id such as `mp-1` would
scan every record whose id *contains* `mp-1` (`mp-10`, `mp-100`, …) across many
paginated GETs before concluding "absent."

- The hashed namespaces (`contribs:`, `core-sub:`) are immune — high entropy means a
  substring match returns ~1 record. This bites **only bare material ids**.
- No `rows`/limit is passed to the query, so it uses OSTI's default page size and
  auto-paginates fully.

**Recommendation:** add one live test to confirm whether the `site_unique_id` query is
substring or exact. If substring, bound the scan (pass a `rows` cap and treat overflow
as an error) or steer core-material mints away from `find_or_create`.

### M2 — No logging / observability

The client logs nothing. For unsupervised runs there is no record of the decisions that
matter: created-vs-adopted-on-409 (`src/mp_cite/core.py:297`), patched-vs-skipped
(`src/mp_cite/core.py:434`), the revision walk (`_has_edit_reason`,
`src/mp_cite/core.py:513`), or release polling (`release_status`).

**Recommendation:** add a module `logging.getLogger(__name__)` and log these decisions
at INFO/DEBUG so pipeline runs are auditable after the fact.

**Resolved.** `core.py` now emits [structlog](https://www.structlog.org/) events at each of
these decision points via a module logger (`log = structlog.get_logger(__name__)`): mint
outcomes (`find_or_create.found_existing` / `.created` / `.adopted_on_conflict`, plus
`.duplicate_matches` / `.conflict_unresolved` warnings), revise outcomes
(`update_record.patched` / `.skipped`, and the `.resubmit_failed` warning), the revision walk
(`update_record.revision_walk` at DEBUG, with `revisions_fetched` / `found`), and release
polling (`release_status.released` / `.pending` / `.failed` / `.unknown` / `.doi_missing`).
Events are dotted, lower-case names with structured key/value context (always `osti_id`).
As a library, `mp_cite` only emits and never calls `structlog.configure()` — the application
owns rendering, levels and routing (see the README "Logging" section). Covered by
`tests/logging_test.py` using `structlog.testing.capture_logs`.

### M3 — Pagination is not retried

`elinkapi`'s `Query` advances pages with a bare `requests.get` (no retry adapter, and **no
timeout** — so H1's fix does not reach it either), so a transient 5xx on page 2+ of a
`find_or_create` / `query_records` scan raises instead of retrying, and a hung page-2+
connection blocks indefinitely. Only the **first** page benefits from the session's retry
policy and timeout.

**Note (not a defect — keep as is):** POST/PATCH are never auto-retried, because
urllib3's default `allowed_methods` excludes them. That is the safe choice — it prevents
double-create and double-append — and should be preserved.

**Resolved.** `_TimeoutElink.query_records` now returns a `_SessionQuery` — a subclass of
`elinkapi.query.Query` whose page fetches (`__next__`, `previous`, `reset`) issue their GET on a
`requests.Session` instead of the base class's bare module-level `requests.get`
(`src/mp_cite/settings.py`). The session is built once per query via `_get_session` and reused
for **every** page, so pages 2+ carry `elinkapi`'s retry policy (`total=5`, backoff, forcelist
`408/500/502/503/504`) **and** the `TimeoutHTTPAdapter` timeout — identical to page 1. The
override reimplements only the base class's trivial first-page GET (encode params, auth header,
validate) so page 1 and the later pages share that single session. Because both the public
`query_records` and the "find" portion of `find_or_create` (`_exact_matches`) iterate the
returned `Query`, both are covered with no change in `core.py`. POST/PATCH retry behavior is
untouched (the "keep as is" note above stands). The only remaining bare-request path is
`delete_single_media`, which the wrapper does not use. Covered by `tests/settings_test.py`: a
503 on page 2 is retried through to success, a hung page 2 aborts on the timeout rather than
blocking, and `query_records` returns a query whose session carries the retry+timeout adapter.

---

## Low / polish

- **L1 — type checking not in CI.** Only `ruff` ran in CI (`.github/workflows/lint.yml`).
  `pyright` was configured in `pyproject.toml` but unwired.

  **Resolved.** CI now runs [`ty`](https://github.com/astral-sh/ty) alongside ruff
  (`uvx ty check src/ --output-format=github` in `.github/workflows/lint.yml`), and `ty check
  src/` is clean. The dead `[tool.pyright]` block is replaced by `[tool.ty]`, and `mypy` is
  swapped for `ty` in the `lint` dependency group. `ty`'s only findings were false positives
  from loosely-typed third-party bases, each handled narrowly: the 15
  `incompatible-mutable-override` diagnostics are the intended pydantic field-narrowing over
  `elinkapi.Record`, disabled project-wide via `[tool.ty.rules]` with an explanatory comment.
  `TimeoutHTTPAdapter.send` was rewritten to mirror `HTTPAdapter.send`'s full signature
  (rather than `**kwargs`), so `ty` now type-checks the override instead of needing a
  suppression. The one remaining per-line `# ty: ignore[...]` is `elinkapi.Query`'s
  method-shadowed `data` attribute in `settings.py`.
- **L2 — `pyproject.toml` metadata placeholders:** `description = "Add your description
  here"`, `version = "0.0.1"`, and an author with an empty email. Tidy before publishing.
- **L3 — `released_to_osti_date` rule unconfirmed.** `ContribsDoiRequest.for_project`
  set it to the publication date as a "proposed rule (ARCH-69), unconfirmed with OSTI".

  **Resolved.** `for_project` no longer sets `released_to_osti_date` at all — the value is
  owned by the releasing consumer, not this package, and the ARCH-69 rule is still
  unconfirmed with OSTI. The field now defaults to unset (`None`); a caller that needs it can
  pass it through `overrides`. Covered by `tests/models_test.py`
  (`test_for_project_dates_and_optional_lists` asserts it is `None`;
  `test_for_project_released_to_osti_date_overridable` pins the override path). The
  `publication_date` / `date.today()` local-tz midnight-boundary note still stands (minor).
- **L4 — `resolve_organization` re-downloads the full authority list every call**, no
  caching. Fine at low volume; add a cache if called per-record in a large batch.

  **Resolved.** The authority-list fetch+parse is extracted into `OstiClient._authority_names`
  and cached per client, keyed by `kind` (`sponsor` / `research`), in
  `self._authority_names_cache`. Each list changes rarely, so it is fetched once and reused
  for the client's lifetime — a batch resolving many records against one client now hits
  E-Link at most once per `kind`. A failed fetch or parse is not cached (it is retried next
  call); build a fresh client to pick up authority-list changes. Covered by
  `tests/authority_test.py` (one GET across repeated resolves, separate fetch per `kind`, and
  no caching of a failed fetch).
- **L5 — `_AUTHORITY_SESSION` is a shared module-global `requests.Session`**
  (`src/mp_cite/core.py:97`) across threads and instances. Fine for stateless GETs; be
  aware under heavy Dagster concurrency.

  **Resolved.** The module-global session is replaced by a thread-local one: `_authority_get`
  now calls `_get_authority_session()` (`src/mp_cite/core.py`), which lazily builds and caches
  one `requests.Session` per thread in a `threading.local()`. A single `OstiClient` shared
  across threads therefore never has two threads touch one session (and its connection pool) at
  once -- the axis the concern names -- regardless of whether the Dagster executor hands each op
  its own client or shares one. Retry configuration is identical in every thread (unchanged
  `_authority_session`), and the GETs remain stateless, so nothing is lost by not sharing.
  Covered by `tests/authority_test.py` (`test_authority_session_is_thread_local`: same session
  within a thread, distinct sessions across threads).
- **L6 — `delete_record` is an unguarded passthrough** (`src/mp_cite/core.py:604`).
  Necessary, but a footgun against permanent DOIs; consider a pipeline-level guard.
