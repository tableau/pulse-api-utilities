from __future__ import annotations

import http.client
import json
from pathlib import Path
import socket
import subprocess
import threading
from typing import Any, cast
from urllib.parse import urlsplit

import pytest
import requests
from werkzeug.serving import BaseWSGIServer

from conftest import OfflineSafety


pytestmark = pytest.mark.backend


def test_live_server_serves_requests_with_an_idle_connection(
    live_server: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify an accepted idle connection does not block another API request."""
    accepted = threading.Event()
    get_request = BaseWSGIServer.get_request

    def observe_accept(server: BaseWSGIServer) -> tuple[socket.socket, tuple[str, int]]:
        """Signal when the server has accepted a connection."""
        connection, address = get_request(server)
        accepted.set()
        return connection, address

    monkeypatch.setattr(BaseWSGIServer, "get_request", observe_accept)
    url = urlsplit(live_server)
    idle = socket.create_connection((cast(str, url.hostname), cast(int, url.port)), timeout=2)
    connection = http.client.HTTPConnection(cast(str, url.hostname), url.port, timeout=2)
    try:
        # Prove the server accepted the idle socket before sending a second request.
        assert accepted.wait(timeout=2), "Server did not accept the idle connection"
        connection.request("GET", "/api/hello")
        response = connection.getresponse()
        assert response.status == 200
        assert json.loads(response.read()) == {
            "message": "Hello World from API!", "status": "success",
        }
    finally:
        # Release even the single-threaded server before live_server shuts down.
        idle.close()
        connection.close()


def test_requests_guard_blocks_before_transport(
    monkeypatch: pytest.MonkeyPatch, offline: OfflineSafety,
) -> None:
    """Verify denied HTTP requests never reach the adapter transport."""
    transport_calls: list[bool] = []

    # Adapter.send arguments are irrelevant: this sentinel must never be reached.
    def harmless_transport(*args: Any, **kwargs: Any) -> requests.Response:
        """Record accidental transport access without performing network I/O."""
        transport_calls.append(True)
        response = requests.Response()
        response.status_code = 200
        response._content = b"synthetic transport sentinel"
        return response

    monkeypatch.setattr(requests.adapters.HTTPAdapter, "send", harmless_transport)
    with pytest.raises(AssertionError, match="HTTP denied"):
        requests.get("https://unexpected.invalid/canary")
    assert transport_calls == []
    assert offline.violations.pop() == "HTTP denied: GET https://unexpected.invalid/canary"


def test_socket_guard_does_not_allow_arbitrary_loopback(offline: OfflineSafety) -> None:
    """Verify loopback connections still require an explicitly allowed endpoint."""
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        address = listener.getsockname()
        with socket.socket() as client:
            with pytest.raises(AssertionError, match="Socket denied"):
                client.connect(address)
    assert offline.violations.pop() == f"Socket denied: {address}"


def test_dns_guard_blocks_before_resolver(offline: OfflineSafety) -> None:
    """Verify unapproved address resolution is denied and recorded."""
    # Numeric documentation-only IP avoids actual DNS even during the red run.
    with pytest.raises(AssertionError, match="DNS denied"):
        socket.getaddrinfo("192.0.2.1", 443)
    assert offline.violations.pop() == "DNS denied: 192.0.2.1:443"


def test_native_process_guard(offline: OfflineSafety) -> None:
    """Verify non-driver subprocess commands are denied and recorded."""
    with pytest.raises(AssertionError, match="Process denied"):
        subprocess.Popen(["synthetic-hyper-sentinel"])
    assert offline.violations.pop() == "Process denied: synthetic-hyper-sentinel"


@pytest.mark.parametrize("name", ["HyperProcess", "create_hyper_extract_from_data",
                                 "create_multi_table_hyper_extract", "publish_hyper_file",
                                 "publish_datasource_file"])
def test_native_and_publication_boundaries_denied(offline: OfflineSafety, name: str) -> None:
    """Verify each native or publication entry point fails at the app boundary."""
    with pytest.raises(AssertionError, match="Native/publication denied"):
        getattr(offline.app, name)()
    assert offline.violations.pop() == f"Native/publication denied: {name}"


def test_module_write_guard_and_output_destination(offline: OfflineSafety) -> None:
    """Verify app writes stay in the redirected temporary output directory."""
    forbidden = __file__ + ".forbidden"
    with pytest.raises(AssertionError, match="Write denied"):
        offline.app.open(forbidden, "w")
    assert offline.violations.pop() == f"Write denied: {forbidden}"
    assert Path(offline.app.__file__).parent != offline.output
    with offline.app.open(offline.output / "allowed.txt", "w") as output:
        output.write("synthetic temporary output")
    assert (offline.output / "allowed.txt").read_text() == "synthetic temporary output"


def test_app_caught_request_still_leaves_failure_ledger(offline: OfflineSafety) -> None:
    """Verify app error handling cannot hide a denied request from the ledger."""
    result = offline.app.tcm_login("https://unexpected.invalid", "synthetic-pat")
    assert result["success"] is False
    assert offline.violations == ["HTTP denied: POST https://unexpected.invalid/api/v1/pat/login"]
    offline.violations.pop()
