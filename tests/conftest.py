from __future__ import annotations

import builtins
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
import http.client
import importlib
import json
import os
from pathlib import Path
import socket
import subprocess
import threading
import time
from tempfile import TemporaryDirectory
from typing import Any, IO, Never, TypeVar, cast

import pytest
import requests
from playwright.sync_api import (
    Page, Playwright, Request as BrowserRequest, Route, WebSocketRoute, sync_playwright,
)
from pytest_playwright import CreateContextCallback
from pytest_playwright.pytest_playwright import ArtifactsRecorder
from requests import PreparedRequest, Response
from werkzeug.serving import BaseWSGIServer, make_server

from tcm_test_support import ActivityUpstream, install_activity_upstream


@dataclass
class OfflineSafety:
    """Shared guard state and per-test application resources."""

    violations: list[str] = field(default_factory=list)
    dispatch: Callable[[PreparedRequest], Response | None] | None = None
    loopback: set[tuple[str, int]] = field(default_factory=set)
    driver_starts: list[list[str]] = field(default_factory=list)
    # Initialized only by offline, before yielding to per-test consumers.
    output: Path = field(init=False)
    # The imported app module also receives test-only, dynamically patched attributes.
    app: Any = field(init=False)
    extract: Callable[..., dict[str, Any]] = field(init=False)

    def deny(self, message: str) -> Never:
        """Record a safety violation before raising, even if the caller catches it."""
        self.violations.append(message)
        raise AssertionError(message)


SocketAddress = str | bytes | tuple[str, int] | tuple[str, int, int, int]
ConnectionResult = TypeVar("ConnectionResult", int, None)


@pytest.fixture
def activity_upstream(offline: OfflineSafety) -> ActivityUpstream:
    """Provide synthetic TCM and Tableau responses for backend and browser tests."""
    return install_activity_upstream(offline)


@pytest.fixture(scope="session", autouse=True)
def session_safety() -> Iterator[OfflineSafety]:
    """Yield session guard state and fail on unconsumed safety violations."""
    with pytest.MonkeyPatch.context() as monkeypatch:
        safety = _install_session_guards(monkeypatch)
        yield safety
        assert safety.violations == [], f"Unexpected session effects: {safety.violations}"


def _install_session_guards(monkeypatch: pytest.MonkeyPatch) -> OfflineSafety:
    """Install network and process guards, returning their shared state."""
    safety = OfflineSafety()

    # Forwarded arguments retain the generic signatures of the patched APIs.
    def send(session: requests.Session, request: PreparedRequest, **kwargs: Any) -> Response:
        """Serve synthetic responses only, without reaching an HTTP transport."""
        if safety.dispatch is not None:
            response = safety.dispatch(request)
            if response is not None:
                response.request = request
                response.url = request.url
                return response
        safety.deny(f"HTTP denied: {request.method} {request.url}")

    connect = socket.socket.connect
    connect_ex = socket.socket.connect_ex
    getaddrinfo = socket.getaddrinfo

    def guarded_getaddrinfo(
        host: str | bytes | None, port: str | bytes | int | None, *args: Any, **kwargs: Any,
    ) -> list[tuple[socket.AddressFamily, socket.SocketKind, int, str,
                    tuple[str, int] | tuple[str, int, int, int]]]:
        """Allow resolution only for registered loopback endpoints or server binding."""
        if (host, port) in safety.loopback or (host, port) == ("127.0.0.1", 0):
            return getaddrinfo(host, port, *args, **kwargs)
        safety.deny(f"DNS denied: {host}:{port}")

    def guarded_connect(
        sock: socket.socket, address: SocketAddress,
        operation: Callable[[socket.socket, SocketAddress], ConnectionResult],
    ) -> ConnectionResult:
        """Allow connections only to Unix sockets or registered loopback endpoints."""
        # Unix sockets/socketpairs are IPC for the Playwright driver, not IP egress.
        if sock.family == socket.AF_UNIX or address in safety.loopback:
            return operation(sock, address)
        safety.deny(f"Socket denied: {address}")

    def guarded_socket_connect(
        sock: socket.socket, address: SocketAddress,
    ) -> None:
        """Apply the connection allowlist to socket.connect."""
        return guarded_connect(sock, address, connect)

    def guarded_socket_connect_ex(
        sock: socket.socket, address: SocketAddress,
    ) -> int:
        """Apply the connection allowlist to socket.connect_ex."""
        return guarded_connect(sock, address, connect_ex)

    def deny_datagram(*args: Any, **kwargs: Any) -> Never:
        """Reject datagram sends regardless of destination."""
        safety.deny("Datagram denied")

    monkeypatch.setattr(requests.sessions.Session, "send", send)
    monkeypatch.setattr(socket.socket, "connect", guarded_socket_connect)
    monkeypatch.setattr(socket.socket, "connect_ex", guarded_socket_connect_ex)
    monkeypatch.setattr(socket.socket, "sendto", deny_datagram)
    monkeypatch.setattr(socket, "getaddrinfo", guarded_getaddrinfo)

    popen = subprocess.Popen

    def guarded_popen(
        args: str | bytes | os.PathLike[str] | os.PathLike[bytes]
        | Sequence[str | bytes | os.PathLike[str] | os.PathLike[bytes]],
        *extra_args: Any, **kwargs: Any,
    ) -> subprocess.Popen[str] | subprocess.Popen[bytes]:
        """Permit only the exact Playwright driver command without shell execution."""
        import playwright

        driver = Path(playwright.__file__).parent / "driver"
        expected: list[str] = [str(driver / "node"), str(driver / "package" / "cli.js"), "run-driver"]
        if (isinstance(args, (list, tuple)) and list(args) == expected
                and not kwargs.get("shell") and kwargs.get("executable") in (None, expected[0])):
            safety.driver_starts.append(cast(list[str], list(args)))
            return popen(args, *extra_args, **kwargs)
        safety.deny(f"Process denied: {args[0] if isinstance(args, (list, tuple)) else args}")

    def deny_shell(*args: Any) -> Never:
        """Reject shell commands and record the attempt."""
        safety.deny("Shell denied")

    monkeypatch.setattr(subprocess, "Popen", guarded_popen)
    monkeypatch.setattr(os, "system", deny_shell)
    return safety


@pytest.fixture(scope="session")
def playwright(session_safety: OfflineSafety) -> Iterator[Playwright]:
    """Yield Playwright with session guards active through driver shutdown."""
    # Explicit dependency keeps Python guards active through driver startup and stop.
    with sync_playwright() as instance:
        yield instance


@pytest.fixture(autouse=True)
def offline(monkeypatch: pytest.MonkeyPatch, session_safety: OfflineSafety) -> Iterator[OfflineSafety]:
    """Yield app guard state with temporary outputs and native/publication calls denied."""
    safety = session_safety
    assert safety.violations == []

    module: Any = importlib.import_module("app")
    safety.extract = module.create_hyper_extract_from_data
    for name in ("HyperProcess", "create_hyper_extract_from_data", "create_multi_table_hyper_extract",
                 "publish_hyper_file", "publish_datasource_file"):
        def deny_native(*args: Any, _name: str = name, **kwargs: Any) -> Never:
            """Reject the captured native or publication entry point."""
            safety.deny(f"Native/publication denied: {_name}")

        monkeypatch.setattr(module, name, deny_native, raising=False)
    monkeypatch.setattr(module, "HYPER_AVAILABLE", False)
    monkeypatch.setitem(module.app.config, "TESTING", True)
    with TemporaryDirectory(prefix="tcm-offline-") as directory:
        safety.output = Path(directory).resolve()
        safety.app = module
        monkeypatch.setitem(module.app.config, "TCM_EXPORT_DIRECTORY", str(safety.output))

        def guarded_open(
            file: str | os.PathLike[str],
            mode: str = "r", *extra_args: Any, **kwargs: Any,
        ) -> IO[str] | IO[bytes]:
            """Confine writes through the app's open function to its temporary output."""
            if any(flag in mode for flag in "wax+"):
                if not Path(file).resolve().is_relative_to(safety.output):
                    safety.deny(f"Write denied: {file}")
            return builtins.open(file, mode, *extra_args, **kwargs)

        monkeypatch.setattr(module, "open", guarded_open, raising=False)
        try:
            yield safety
        finally:
            safety.dispatch = None
    assert not safety.output.exists(), "Temporary application outputs survived cleanup"
    assert safety.violations == [], f"Unexpected effects (including caught errors): {safety.violations}"


@pytest.fixture
def live_server(offline: OfflineSafety) -> Iterator[str]:
    """Yield a ready loopback app URL, then stop the server and revoke access."""
    # Threaded handling keeps an idle connection from blocking other requests.
    server: BaseWSGIServer = make_server("127.0.0.1", 0, offline.app.app, threaded=True)
    address: tuple[str, int] = ("127.0.0.1", server.server_port)
    offline.loopback.add(address)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    started = False
    try:
        thread.start()
        started = True
        deadline = time.monotonic() + 5
        while True:
            connection = http.client.HTTPConnection(*address, timeout=0.5)
            try:
                connection.request("GET", "/api/hello")
                response = connection.getresponse()
                assert response.status == 200
                assert json.loads(response.read()) == {
                    "message": "Hello World from API!", "status": "success",
                }
                break
            except OSError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(0.02)
            finally:
                connection.close()
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        if started:
            server.shutdown()
            thread.join(timeout=5)
        server.server_close()
        offline.loopback.remove(address)
        assert not thread.is_alive(), "Loopback server thread survived teardown"


@pytest.fixture
def _artifacts_recorder(
    request: pytest.FixtureRequest, output_path: str, playwright: Playwright,
    pytestconfig: pytest.Config, _pw_artifacts_folder: TemporaryDirectory[str],
    offline: OfflineSafety,
) -> Iterator[ArtifactsRecorder]:
    """Yield a recorder that retains failure artifacts for safety violations too."""
    # Private pinned plugin API: recheck this override when upgrading pytest-playwright.
    # Pinned plugin 0.7.0 only checks rep_call; safety failures can occur in teardown.
    recorder = ArtifactsRecorder(pytestconfig, request, output_path, playwright,
                                 _pw_artifacts_folder)
    yield recorder
    report: pytest.TestReport | None = getattr(request.node, "rep_call", None)
    failed = (report is None or report.failed or bool(offline.violations)
              or getattr(request.node, "offline_browser_failed", False))
    recorder.did_finish_test(failed)


@pytest.fixture
def offline_page(
    new_context: CreateContextCallback, live_server: str, offline: OfflineSafety,
    request: pytest.FixtureRequest,
) -> Iterator[tuple[Page, list[str]]]:
    """Yield a page allowing only home/hello GETs and the exact TCM analysis POST."""
    context = new_context(service_workers="block")
    blocked: list[str] = []

    def route_request(route: Route) -> None:
        """Enforce the browser endpoint allowlist without following redirects."""
        browser_request: BrowserRequest = route.request
        if (browser_request.method, browser_request.url) not in {
            ("GET", f"{live_server}/"), ("GET", f"{live_server}/api/hello"),
            ("POST", f"{live_server}/tcm-activity-logs"),
        }:
            blocked.append(f"{browser_request.method} {browser_request.url}")
            route.abort("blockedbyclient")
            return
        # continue_ follows redirects outside interception; fetch must not follow them.
        try:
            response = route.fetch(max_redirects=0, timeout=5000)
            if 300 <= response.status < 400:
                blocked.append(f"Redirect denied: {browser_request.url}")
                route.abort("blockedbyclient")
            else:
                route.fulfill(response=response)
        except Exception as error:
            blocked.append(f"Route failed: {browser_request.url}: {error}")
            route.abort("failed")

    def deny_websocket(websocket: WebSocketRoute) -> None:
        """Record and close every browser WebSocket attempt."""
        blocked.append(f"WebSocket denied: {websocket.url}")
        websocket.close()

    try:
        context.route("**/*", route_request)
        context.route_web_socket("**/*", deny_websocket)
        page = context.new_page()
        yield page, blocked
    finally:
        try:
            # Use the plugin-wrapped close to stop tracing and unregister the context.
            context.close()
        except Exception:
            setattr(request.node, "offline_browser_failed", True)
            raise
        finally:
            if blocked or offline.violations:
                setattr(request.node, "offline_browser_failed", True)
        assert blocked == [], f"Unexpected browser requests (including caught errors): {blocked}"
