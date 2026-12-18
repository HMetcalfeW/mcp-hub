"""Zero-dependency local Unix domain socket client for the mcp-hub daemon."""

from .client import (
    DEFAULT_MAX_RESPONSE_BYTES,
    DEFAULT_TIMEOUT,
    HubClient,
    HubError,
    connect_hub,
    resolve_runtime_dir,
    resolve_socket_path,
)

__all__ = [
    "DEFAULT_MAX_RESPONSE_BYTES",
    "DEFAULT_TIMEOUT",
    "HubClient",
    "HubError",
    "connect_hub",
    "resolve_runtime_dir",
    "resolve_socket_path",
]
