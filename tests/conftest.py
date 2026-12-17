import os
import socket
import sys
import tempfile
import types

import pytest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
VKOVER = os.path.abspath(os.path.join(ROOT, "..", "VKover"))
for path in (VKOVER, ROOT, HERE):
    if path not in sys.path:
        sys.path.insert(0, path)

os.environ.setdefault("VTG_DATA_DIR", tempfile.mkdtemp(prefix="vtg-test-data-"))


def _install_goygram_stub():
    if "goygram" in sys.modules:
        return
    goygram = types.ModuleType("goygram")

    class GoyGram:
        def __init__(self, *args, **kwargs):
            self.core = None

    goygram.GoyGram = GoyGram
    security = types.ModuleType("goygram.security")

    async def bootstrap_session(*args, **kwargs):
        return None

    security.bootstrap_session = bootstrap_session
    goygram.security = security
    sys.modules["goygram"] = goygram
    sys.modules["goygram.security"] = security


_install_goygram_stub()


@pytest.fixture(autouse=True)
def no_network(monkeypatch):
    def _guard(*args, **kwargs):
        raise RuntimeError("network access is forbidden in tests")

    monkeypatch.setattr(socket.socket, "connect", _guard, raising=False)
    monkeypatch.setattr(socket.socket, "connect_ex", _guard, raising=False)
    monkeypatch.setattr(socket, "create_connection", _guard, raising=False)
    yield



