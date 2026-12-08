import socket
import subprocess

import pytest
import requests


pytestmark = pytest.mark.backend


def test_requests_guard_blocks_before_transport(monkeypatch, offline):
    transport_calls = []

    def harmless_transport(*args, **kwargs):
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


def test_socket_guard_does_not_allow_arbitrary_loopback(offline):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        address = listener.getsockname()
        with socket.socket() as client:
            with pytest.raises(AssertionError, match="Socket denied"):
                client.connect(address)
    assert offline.violations.pop() == f"Socket denied: {address}"


def test_dns_guard_blocks_before_resolver(offline):
    # Numeric documentation-only IP avoids actual DNS even during the red run.
    with pytest.raises(AssertionError, match="DNS denied"):
        socket.getaddrinfo("192.0.2.1", 443)
    assert offline.violations.pop() == "DNS denied: 192.0.2.1:443"


def test_native_process_guard(offline):
    with pytest.raises(AssertionError, match="Process denied"):
        subprocess.Popen(["synthetic-hyper-sentinel"])
    assert offline.violations.pop() == "Process denied: synthetic-hyper-sentinel"


@pytest.mark.parametrize("name", ["HyperProcess", "create_hyper_extract_from_data",
                                 "create_multi_table_hyper_extract", "publish_hyper_file",
                                 "publish_datasource_file"])
def test_native_and_publication_boundaries_denied(offline, name):
    with pytest.raises(AssertionError, match="Native/publication denied"):
        getattr(offline.app, name)()
    assert offline.violations.pop() == f"Native/publication denied: {name}"


def test_module_write_guard_and_output_destination(offline):
    forbidden = __file__ + ".forbidden"
    with pytest.raises(AssertionError, match="Write denied"):
        offline.app.open(forbidden, "w")
    assert offline.violations.pop() == f"Write denied: {forbidden}"
    assert offline.app.__file__ == str(offline.output / "app.py")
    with offline.app.open(offline.output / "allowed.txt", "w") as output:
        output.write("synthetic temporary output")
    assert (offline.output / "allowed.txt").read_text() == "synthetic temporary output"


def test_app_caught_request_still_leaves_failure_ledger(offline):
    result = offline.app.tcm_login("https://unexpected.invalid", "synthetic-pat")
    assert result["success"] is False
    assert offline.violations == ["HTTP denied: POST https://unexpected.invalid/api/v1/pat/login"]
    offline.violations.pop()
