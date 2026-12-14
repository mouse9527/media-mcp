"""Errors surfaced to the agent. Messages must never contain credentials."""


class MediaMCPError(Exception):
    """Base class: the message is safe to show to the caller."""


class ConfigError(MediaMCPError):
    """A backend is not configured (missing URL / credential)."""


class BackendError(MediaMCPError):
    """A backend (aria2 / OpenList / Jellyfin) failed or returned an error."""


class PathError(MediaMCPError):
    """A storage path was rejected (outside the whitelist, traversal, symlink escape, missing)."""


class NotFoundError(MediaMCPError):
    """The requested object does not exist."""


class CapacityError(MediaMCPError):
    """Refused by the capacity guard: not enough NAS space above the reserve, or too many active downloads."""


class ConflictError(MediaMCPError):
    """The target already exists (never overwritten), or the job is in the wrong state for this action."""


class AuthError(MediaMCPError):
    """The caller could not be identified or is not on the whitelist."""

    def __init__(self, message: str, *, sub: str = "") -> None:
        super().__init__(message)
        self.sub = sub
