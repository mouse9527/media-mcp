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
    the Owner has to log in to the Quark web drive again and update the Secret."""


class QuarkQuotaError(BackendError):
    """Quark refused because of drive capacity or membership (VIP) limits. Nothing is paid or upgraded."""


class QuarkShareError(BackendError):
    """The share link itself is unusable: expired, cancelled, wrong passcode, banned content."""


class CapacityError(MediaMCPError):
    """Not enough free space on the NAS for the transfer."""
