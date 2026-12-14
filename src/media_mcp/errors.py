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
