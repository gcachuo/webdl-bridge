"""Composition root for webdl_bridge (no global mutable state)."""

from webdl_bridge.config import Settings, load_settings
from webdl_bridge.direct import DirectResolver
from webdl_bridge.meta import MetaClient
from webdl_bridge.resolver import StreamResolver
from webdl_bridge.state import BridgeState
from webdl_bridge.torbox import TorBoxClient
from webdl_bridge.torznab import TorznabClient


class BridgeApp:
    """Wires Settings, BridgeState, and all domain services into an isolated instance."""

    def __init__(self, settings: Settings, state: BridgeState | None = None):
        self.settings = settings
        self.state = state or BridgeState(settings)
        self.direct = DirectResolver(settings, self.state)
        self.meta = MetaClient(settings, self.state)
        self.torznab = TorznabClient(settings, self.state)
        self.torbox = TorBoxClient(settings, self.state, self.direct)
        self.resolver = StreamResolver(
            settings,
            self.state,
            self.direct,
            self.meta,
            self.torznab,
            self.torbox,
        )

    @classmethod
    def from_env(cls, environ=None):
        return cls(load_settings(environ))

    def shutdown(self, wait=True):
        self.state.shutdown(wait=wait)
