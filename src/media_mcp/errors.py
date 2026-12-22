"""Errors surfaced to the agent. Messages must never contain credentials."""


class MediaMCPError(Exception):
    """Base class: the message is safe to show to the caller."""


class ConfigError(MediaMCPError):
    """A backend is not configured (missing URL / credential)."""


class BackendError(MediaMCPError):
    """A backend (aria2 / OpenList / Jellyfin) failed or returned an error."""


class NoAnswerError(BackendError):
    """The request got no usable answer (network error, timeout, non-JSON reply): the backend may or
    may not have acted on it."""


class PathError(MediaMCPError):
    """A storage path was rejected (outside the whitelist, traversal, symlink escape, missing)."""


class NotFoundError(MediaMCPError):
    """The requested object does not exist."""


class QuarkLoginError(BackendError):
    """Quark not authorized yet, or the authorization expired / was revoked (M-936: official Agent
    authorization). Never retried by logging in: the Owner authorizes again (media-mcp-quark-auth login)."""


class QuarkUnavailableError(BackendError):
    """The Quark official API did not give a usable answer: network error, timeout, HTTP error, non-JSON,
    or a refused request signature (M-936)."""


class QuarkRefusedError(BackendError):
    """Quark answered the request with an error (an explicit refusal, status != 0): it was not carried out.
    Only this (and QuarkLoginError) lets the Quark cleanup send a delete again (M-994 review R3)."""


class QuarkQuotaError(QuarkRefusedError):
    """Quark refused because of drive capacity or membership (VIP) limits. Nothing is paid or upgraded."""


class QuarkShareError(QuarkRefusedError):
    """The share link itself is unusable: expired, cancelled, wrong passcode, banned content."""


class CapacityError(MediaMCPError):
    """Refused by the capacity guard (shared by downloads and Quark transfers): not enough NAS space above
    the reserve, or too many active downloads."""


class ConflictError(MediaMCPError):
    """The target already exists (never overwritten), or the job is in the wrong state for this action."""


class AuthError(MediaMCPError):
    """The caller could not be identified or is not on the whitelist."""

    def __init__(self, message: str, *, sub: str = "") -> None:
        super().__init__(message)
        self.sub = sub


class DisabledError(MediaMCPError):
    """A switch the Owner controls is off (M-864 download switch, M-865 Quark switch): searching still works,
    downloads / transfers answer 「未启用」."""


class CallerGoneError(MediaMCPError):
    """The caller closed the connection while its call was still reading; the reading was stopped (M-1025)."""


class CallTimeError(MediaMCPError):
    """The call could not be answered in time and was stopped before it changed anything (M-1026)."""


class QuotaError(MediaMCPError):
    """The caller reached the daily limit of downloads / transfers (M-917)."""
