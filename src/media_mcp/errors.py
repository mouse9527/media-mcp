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
    """The Quark web login (cookie) is missing, invalid or expired. Never retried automatically:
    the Owner has to log in to Quark again in OpenList (M-936: the cookie lives only in OpenList)."""


class OpenListAdminError(BackendError):
    """The Quark cookie could not be read from OpenList: OpenList unreachable, or the admin token is
    missing / rejected / not the admin's (M-936)."""


class QuarkStorageError(BackendError):
    """The configured OpenList Quark storage is not configured, not found, disabled, of the wrong type
    (e.g. still the TV driver QuarkTV) or does not hold the save folder (M-936)."""


class QuarkQuotaError(BackendError):
    """Quark refused because of drive capacity or membership (VIP) limits. Nothing is paid or upgraded."""


class QuarkShareError(BackendError):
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


class QuotaError(MediaMCPError):
    """The caller reached the daily limit of downloads / transfers (M-917)."""
