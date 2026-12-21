from typing import Annotated, Any, ClassVar
from urllib.parse import urlencode

from elinkapi import Elink
from elinkapi.query import Query
from elinkapi.record import RecordResponse
from elinkapi.utils import Validation
from pydantic import PositiveFloat, StringConstraints
from pydantic_settings import BaseSettings, SettingsConfigDict
from niquests import PreparedRequest, Response, Session
from niquests.adapters import HTTPAdapter

NonEmptyStr = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]

PROD_ENDPOINT = "https://www.osti.gov/elink2api/"
REVIEW_ENDPOINT = "https://review.osti.gov/elink2api/"

# Per-request wall-clock timeout (seconds) applied to every E-Link call.
DEFAULT_REQUEST_TIMEOUT = 30.0


class TimeoutHTTPAdapter(HTTPAdapter):
    """An HTTP adapter that applies a default timeout to every request it sends.

    niquests' ``Session`` methods leave ``timeout`` at ``None`` (wait forever) unless each
    call sets one, and ``elinkapi`` issues all of its calls without a timeout. A hung OSTI
    connection would then block a pipeline step indefinitely, with no recovery short of
    killing the run. Mounting this adapter fills in ``timeout`` whenever a request does not
    already carry one, bounding every call's wall-clock wait.
    """

    def __init__(
        self, *args: Any, timeout: float | tuple[float, float], **kwargs: Any
    ) -> None:
        """Store the default ``timeout``; all other arguments go to :class:`HTTPAdapter`.

        Args:
            timeout: Default timeout (seconds) applied when a request sets none. A scalar
                bounds the connect and read phases individually; a ``(connect, read)`` tuple
                sets them separately.
        """
        self._timeout = timeout
        super().__init__(*args, **kwargs)

    # ``**kwargs`` absorbs ``verify``/``cert``/``proxies`` and niquests' own keyword-only
    # extras rather than restating niquests' full ``send`` signature (which would re-break on
    # any niquests addition); the override intentionally narrows it to the one arg it touches.
    def send(  # ty: ignore[incompatible-method-override]
        self,
        request: PreparedRequest,
        stream: bool = False,
        timeout: None | float | tuple[float, float] | tuple[float, None] = None,
        **kwargs: Any,
    ) -> Response:
        """Send ``request``, substituting the default timeout when the caller set none.

        Only ``timeout`` is intercepted (to fill in the adapter's default when the caller set
        none); ``stream`` and every other argument niquests' adapter accepts (``verify``,
        ``cert``, ``proxies`` and niquests' own keyword-only extras) are forwarded to
        :meth:`niquests.adapters.HTTPAdapter.send` unchanged, so the sole behavioral change is
        the ``timeout`` default.
        """
        return super().send(
            request,
            stream=stream,
            timeout=self._timeout if timeout is None else timeout,
            **kwargs,
        )


class _SessionQuery(Query):
    """An :class:`elinkapi.query.Query` whose pagination GETs go through a session.

    ``elinkapi``'s ``Query`` pages with a bare `niquests.get` without retries or timeouts after
    the first page. This subclass forces all pages to use the same retry + timeout logic.
    """

    def __init__(
        self, response: Response, *, target: str, token: str | None, session: Session
    ) -> None:
        self._session = session
        super().__init__(response, target=target, token=token)

    def _fetch_page(self, path: str) -> None:
        """Fetch ``path`` through the retrying session and reload this query from it.

        Mirrors the base class's per-page fetch (auth header, response validation, reload)
        but issues the GET on ``self._session`` rather than the bare module-level
        ``niquests.get``, so the retry policy and timeout apply.
        """
        response = self._session.get(
            f"{self._target}{path}",
            headers={"Authorization": f"Bearer {self._token}"},
        )
        Validation.handle_response(response)
        self._load(response)

    def __next__(self) -> RecordResponse:
        try:
            # ``elinkapi.Query`` declares ``data`` as a method but rebinds it to a list on
            # each page load, so ``ty`` sees the unbound method, not the runtime list.
            return self.data.pop(0)  # ty: ignore[missing-attribute]
        except IndexError:
            if self.has_next():
                self._fetch_page(self.next_url)
                return self.__next__()
            raise StopIteration from None

    def previous(self) -> "_SessionQuery":
        if not self.has_previous():
            raise StopIteration
        self._fetch_page(self.previous_url)
        return self

    def reset(self) -> None:
        if not self.first_url:
            raise StopIteration
        self._fetch_page(self.first_url)


class _TimeoutElink(Elink):
    """An :class:`elinkapi.Elink` whose every request carries a default timeout.

    ``_get_session`` is an ``elinkapi`` internal; overriding it is the single chokepoint for
    the record CRUD and revision reads, so that is where the timeout is enforced. The ``Query``
    pagination path is handled separately: `query_records` returns a `_SessionQuery` that fetches
    every page through the session, so pages 2+ carry the retry policy and timeout too. One
    ``elinkapi`` path still issues a bare ``requests`` call that bypasses the session and so stays
    unbounded here: ``delete_single_media``.
    """

    def __init__(
        self, *, token: str | None, target: str, timeout: float | tuple[float, float]
    ) -> None:
        super().__init__(token=token, target=target)
        self._timeout = timeout

    def _get_session(self) -> Session:
        session = super()._get_session()
        # Re-mount each adapter elinkapi configured, carrying its retry policy over verbatim
        # and adding only the default timeout. Snapshot the items first; mounting mutates the
        # adapter map.
        for prefix, adapter in list(session.adapters.items()):
            session.mount(
                prefix,
                TimeoutHTTPAdapter(
                    timeout=self._timeout,
                    max_retries=adapter.max_retries,
                ),
            )
        return session

    def query_records(self, **kwargs: Any) -> Query:
        """Query E-Link, paginating through a session that retries and times out every page.

        Reimplements the base class's first-page GET - a handful of stable lines (encode the
        params, auth header, validate) - so that page 1 and the `_SessionQuery` serving pages
        2+ share a single `_get_session`. The base method instead returns a plain ``Query`` that
        fetches later pages with a bare ``niquests.get``, bypassing the retry policy and timeout.
        """
        session = self._get_session()
        query_params = f"?{urlencode(kwargs)}" if kwargs else ""
        # ``self.target`` ends with "/", so build "...elink2api/records" directly rather than
        # the base class's "...elink2api//records" (both resolve server-side; this is cleaner
        # and matches how elinkapi's own post/delete build their paths).
        response = session.get(
            f"{self.target}records{query_params}",
            headers={"Authorization": f"Bearer {self.token}"},
        )
        Validation.handle_response(response)
        return _SessionQuery(
            response, target=self.target, token=self.token, session=session
        )


class ElinkSettings(BaseSettings):
    """E-Link connection settings sourced from the environment.

    Values are read from variables prefixed with ``ELINK_`` in the environment.

    Attributes:
        review_api_token: Bearer token for the E-Link review environment, from
            ``ELINK_REVIEW_API_TOKEN``. ``None`` when unset.
        review_endpoint: Base URL of the review environment, from
            ``ELINK_REVIEW_ENDPOINT``. Defaults to `REVIEW_ENDPOINT`.
        api_token: Bearer token for the E-Link production environment, from
            ``ELINK_API_TOKEN``. ``None`` when unset.
        endpoint: Base URL of the production environment, from ``ELINK_ENDPOINT``.
            Defaults to `PROD_ENDPOINT`.
        timeout: Per-request wall-clock timeout in seconds applied to every E-Link call,
            from ``ELINK_TIMEOUT``. Must be positive. Defaults to `DEFAULT_REQUEST_TIMEOUT`.
    """

    model_config: ClassVar[SettingsConfigDict] = SettingsConfigDict(
        env_prefix="ELINK_",
        env_file=".env",
        extra="ignore",
    )

    review_api_token: str | None = None
    review_endpoint: NonEmptyStr = REVIEW_ENDPOINT
    api_token: str | None = None
    endpoint: NonEmptyStr = PROD_ENDPOINT
    timeout: PositiveFloat = DEFAULT_REQUEST_TIMEOUT


def get_elink_client(
    review: bool = True, settings: ElinkSettings | None = None
) -> Elink:
    """Build an :class:`elinkapi.Elink` client for the review or production environment.

    Args:
        review: When ``True`` (the default, to avoid accidental writes against
            production), target the review environment; when ``False``, target
            production.
        settings: Pre-loaded :class:`ElinkSettings` to read the token and endpoint
            from. Defaults to a fresh :class:`ElinkSettings` loaded from the
            environment.

    Returns:
        A configured :class:`elinkapi.Elink` client. Its session-based calls (record CRUD
        and revision reads) carry ``settings.timeout`` as a default wall-clock timeout (see
        `TimeoutHTTPAdapter`), on top of ``elinkapi``'s own retry policy; ``query_records``
        returns a `_SessionQuery` so every page of a scan carries them too. Only the
        ``delete_single_media`` path bypasses the session and stays unbounded (see
        `_TimeoutElink`). The token may be ``None`` when the corresponding setting is
        unset; E-Link calls will then fail with an auth error, which surfaces the
        missing-configuration problem clearly.
    """
    settings = settings or ElinkSettings()

    if review:
        return _TimeoutElink(
            token=settings.review_api_token,
            target=settings.review_endpoint,
            timeout=settings.timeout,
        )

    return _TimeoutElink(
        token=settings.api_token,
        target=settings.endpoint,
        timeout=settings.timeout,
    )
