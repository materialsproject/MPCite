from typing import Annotated, Any, ClassVar

from elinkapi import Elink
from pydantic import PositiveFloat, StringConstraints
from pydantic_settings import BaseSettings, SettingsConfigDict
from requests import PreparedRequest, Response, Session
from requests.adapters import HTTPAdapter

NonEmptyStr = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]

PROD_ENDPOINT = "https://www.osti.gov/elink2api/"
REVIEW_ENDPOINT = "https://review.osti.gov/elink2api/"

# Per-request wall-clock timeout (seconds) applied to every E-Link call.
DEFAULT_REQUEST_TIMEOUT = 30.0


class TimeoutHTTPAdapter(HTTPAdapter):
    """An HTTP adapter that applies a default timeout to every request it sends.

    requests' ``Session`` methods leave ``timeout`` at ``None`` (wait forever) unless each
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

    def send(self, request: PreparedRequest, **kwargs: Any) -> Response:
        """Send ``request``, substituting the default timeout when the caller set none."""
        if kwargs.get("timeout") is None:
            kwargs["timeout"] = self._timeout
        return super().send(request, **kwargs)


class _TimeoutElink(Elink):
    """An :class:`elinkapi.Elink` whose every request carries a default timeout.

    ``_get_session`` is an ``elinkapi`` internal; overriding it is the single chokepoint for
    the record CRUD and revision reads, so that is where the timeout is enforced. Two ``elinkapi``
    paths issue bare ``requests`` calls that bypass the session and so stay unbounded here:
    ``Query`` pagination (pages 2+ of a ``query_records`` scan) and ``delete_single_media``.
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
        `TimeoutHTTPAdapter`), on top of ``elinkapi``'s own retry policy; the ``Query``
        pagination and ``delete_single_media`` paths bypass the session and stay unbounded
        (see `_TimeoutElink`). The token may be ``None`` when the corresponding setting is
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
