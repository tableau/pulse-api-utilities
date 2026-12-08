import builtins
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
from types import SimpleNamespace

import pytest
import requests
from playwright.sync_api import sync_playwright
from pytest_playwright.pytest_playwright import ArtifactsRecorder
from werkzeug.serving import make_server


@pytest.fixture(scope="session", autouse=True)
def session_safety():
    with pytest.MonkeyPatch.context() as monkeypatch:
        safety = _install_session_guards(monkeypatch)
        yield safety
        assert safety.violations == [], f"Unexpected session effects: {safety.violations}"


def _install_session_guards(monkeypatch):
    safety = SimpleNamespace(violations=[], dispatch=None, loopback=set(), driver_starts=[])

    def deny(message):
        safety.violations.append(message)
        raise AssertionError(message)

    def send(session, request, **kwargs):
        if safety.dispatch is not None:
            response = safety.dispatch(request)
            if response is not None:
                response.request = request
                response.url = request.url
                return response
        deny(f"HTTP denied: {request.method} {request.url}")

    connect = socket.socket.connect
    connect_ex = socket.socket.connect_ex
    getaddrinfo = socket.getaddrinfo

    def guarded_getaddrinfo(host, port, *args, **kwargs):
        if (host, port) in safety.loopback or (host, port) == ("127.0.0.1", 0):
            return getaddrinfo(host, port, *args, **kwargs)
        deny(f"DNS denied: {host}:{port}")

    def guarded_connect(sock, address, operation):
        # Unix sockets/socketpairs are IPC for the Playwright driver, not IP egress.
        if sock.family == socket.AF_UNIX or address in safety.loopback:
            return operation(sock, address)
        deny(f"Socket denied: {address}")

    monkeypatch.setattr(requests.sessions.Session, "send", send)
    monkeypatch.setattr(socket.socket, "connect", lambda s, a: guarded_connect(s, a, connect))
    monkeypatch.setattr(socket.socket, "connect_ex", lambda s, a: guarded_connect(s, a, connect_ex))
    monkeypatch.setattr(socket.socket, "sendto", lambda *a, **kw: deny("Datagram denied"))
    monkeypatch.setattr(socket, "getaddrinfo", guarded_getaddrinfo)

    popen = subprocess.Popen

    def guarded_popen(args, *a, **kw):
        import playwright

        driver = Path(playwright.__file__).parent / "driver"
        expected = [str(driver / "node"), str(driver / "package" / "cli.js"), "run-driver"]
        if (isinstance(args, (list, tuple)) and list(args) == expected
                and not kw.get("shell") and kw.get("executable") in (None, expected[0])):
            safety.driver_starts.append(list(args))
            return popen(args, *a, **kw)
        deny(f"Process denied: {args[0] if isinstance(args, (list, tuple)) else args}")

    monkeypatch.setattr(subprocess, "Popen", guarded_popen)
    monkeypatch.setattr(os, "system", lambda *a: deny("Shell denied"))
    return safety


@pytest.fixture(scope="session")
def playwright(session_safety):
    # Explicit dependency keeps Python guards active through driver startup and stop.
    with sync_playwright() as instance:
        yield instance


@pytest.fixture(autouse=True)
def offline(monkeypatch, session_safety):
    safety = session_safety
    assert safety.violations == []

    def deny(message):
        safety.violations.append(message)
        raise AssertionError(message)

    module = importlib.import_module("app")
    for name in ("HyperProcess", "create_hyper_extract_from_data", "create_multi_table_hyper_extract",
                 "publish_hyper_file", "publish_datasource_file"):
        monkeypatch.setattr(module, name, lambda *a, _name=name, **kw: deny(f"Native/publication denied: {_name}"), raising=False)
    monkeypatch.setattr(module, "HYPER_AVAILABLE", False)
    monkeypatch.setitem(module.app.config, "TESTING", True)
    with TemporaryDirectory(prefix="tcm-offline-") as directory:
        safety.output = Path(directory).resolve()
        safety.app = module
        monkeypatch.setattr(module, "__file__", str(safety.output / "app.py"))

        def guarded_open(file, mode="r", *a, **kw):
            if any(flag in mode for flag in "wax+"):
                if not Path(file).resolve().is_relative_to(safety.output):
                    deny(f"Write denied: {file}")
            return builtins.open(file, mode, *a, **kw)

        monkeypatch.setattr(module, "open", guarded_open, raising=False)
        try:
            yield safety
        finally:
            safety.dispatch = None
    assert not safety.output.exists(), "Temporary application outputs survived cleanup"
    assert safety.violations == [], f"Unexpected effects (including caught errors): {safety.violations}"


@pytest.fixture
def live_server(offline):
    server = make_server("127.0.0.1", 0, offline.app.app, threaded=True)
    address = ("127.0.0.1", server.server_port)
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
def _artifacts_recorder(request, output_path, playwright, pytestconfig,
                        _pw_artifacts_folder, offline):
    # Pinned plugin 0.7.0 only checks rep_call; safety failures can occur in teardown.
    recorder = ArtifactsRecorder(pytestconfig, request, output_path, playwright,
                                 _pw_artifacts_folder)
    yield recorder
    report = getattr(request.node, "rep_call", None)
    failed = (report is None or report.failed or bool(offline.violations)
              or getattr(request.node, "offline_browser_failed", False))
    recorder.did_finish_test(failed)


@pytest.fixture
def offline_page(new_context, live_server, offline, request):
    context = new_context(service_workers="block")
    blocked = []

    def route_request(route):
        request = route.request
        if request.method != "GET" or request.url not in {f"{live_server}/", f"{live_server}/api/hello"}:
            blocked.append(f"{request.method} {request.url}")
            route.abort("blockedbyclient")
            return
        # continue_ follows redirects outside interception; fetch must not follow them.
        try:
            response = route.fetch(max_redirects=0, timeout=5000)
            if 300 <= response.status < 400:
                blocked.append(f"Redirect denied: {request.url}")
                route.abort("blockedbyclient")
            else:
                route.fulfill(response=response)
        except Exception as error:
            blocked.append(f"Route failed: {request.url}: {error}")
            route.abort("failed")

    def deny_websocket(websocket):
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
            request.node.offline_browser_failed = True
            raise
        finally:
            if blocked or offline.violations:
                request.node.offline_browser_failed = True
        assert blocked == [], f"Unexpected browser requests (including caught errors): {blocked}"
