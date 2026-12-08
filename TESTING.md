# Offline regression baseline

## Fresh setup

Use Python 3.12. Test dependencies are separate from production dependencies.
From the repository root (choose an unused temporary venv path):

```sh
python3.12 -m venv /tmp/pulse-tests-venv
. /tmp/pulse-tests-venv/bin/activate
python -m pip install -r requirements.txt -r requirements-test.txt
python -m playwright install chromium
```

Linux/CI needs browser OS libraries: use
`python -m playwright install --with-deps chromium` instead.
CI pins Ubuntu 24.04, which the pinned Playwright version supports. Do not switch
to `ubuntu-latest` without checking compatibility: Ubuntu 26.04 failed during
browser dependency installation, before browser tests could run.
Installation needs package/browser-download network access. Test execution requires
no service access, credentials, `.env`, native Hyper execution, or publication.

## Required checks

```sh
python -m pytest -m backend -q
python -m pytest -m browser -q
python -m pytest -q
```

To run the browser checks in a visible Chromium window on a desktop session:

```sh
python -m pytest -m browser --headed -q
```

Both groups must pass before merge. `pytest.ini` selects Chromium, rejects unknown
markers, and retains traces only on failure. The CI workflow has separate backend
and browser jobs with these same entry points; it does not deploy. Configure both
as required checks in repository branch protection separately. Neither that setting
nor external Heroku auto-deploy behavior has been verified: check with the release
owner before proposing a merge. Passing tests do not authorize merging or deployment.

## What is protected

- Real Flask `POST /tcm-activity-logs`, seven required synthetic credentials,
  deterministic same-day range, real helpers, parsing, enrichment and actual TSV.
- Synthetic `requests.Response` objects at `Session.send`, matched by method,
  exact origin/path and parsed query. Login payloads and auth headers are asserted;
  direct `requests.get` user/definition/metric lookups remain real application code.
- Actor attribution despite a different source initiator; explicit subscriber,
  target and actor fallbacks; direct and definition names with the scoped suffix;
  nine legacy columns and newest-first TSV rows parsed with `csv.reader`.
- An explicit extraction double inspects ordered names, text types and row-mapping
  keys for all nine columns, table identity and rows,
  without creating a Hyper process or claiming native correctness.
- Real template served by a test-owned `127.0.0.1` server on an ephemeral port;
  bounded readiness with exact `/api/hello` JSON and unconditional shutdown, join
  and socket close. Threaded request handling prevents an idle connection from
  blocking other requests. All 14 utility
  panels / 15 forms (including backup and restore) and Back navigation are checked.
  Only the local API connection button is exercised; its real JSON and visible
  output are asserted. No unrelated utility form is submitted.

## Fail-closed boundaries and canaries

The session-autouse guard denies unknown requests before transport, Python IP socket
connections and datagrams, unexpected `getaddrinfo` resolution, native
extraction/publication entry points, shell calls,
and subprocesses except the exact installed Playwright driver command. Only the
test-owned loopback server's exact address/port is allowed; arbitrary localhost is
not. Numeric `127.0.0.1:0` resolution is allowed solely for server allocation.
Unix socket IPC is allowed for Playwright. These are regression guards, not an
OS sandbox: Chromium/Node internals and arbitrary foreign-library syscalls are not
intercepted by Python monkeypatches.
The overridden session `playwright` fixture explicitly depends on this guard, so
driver startup, browser launch, browser shutdown and driver stop all occur inside
its lifetime. The driver command is recorded and asserted by the smoke test.
Per-test dispatch and effect fixtures use the same ledger; dispatch resets after
each test and the session ledger is also checked after Playwright shutdown.

After import, module `app.__file__` points into a `TemporaryDirectory`, containing
the existing file-relative exports without changing production code or cwd. Module
`open` rejects writes outside that resolved directory (including symlink escapes).
Cleanup asserts the directory is gone. Native helpers are denied even when Hyper
is installed; only the schema test opts into a controlled extraction double.
Unexpected effects are recorded and asserted at teardown, so app-caught exceptions
cannot silently turn missing mocks into green tests.

Browser contexts block service workers and WebSockets, install routing before
creating pages, and permit only exact GET `/` and `/api/hello` on that server.
Allowed requests use `route.fetch(max_redirects=0)` and fulfill the result; redirects
are denied rather than followed outside interception. Everything else is aborted
and recorded, including requests caught by page JavaScript. The external-fetch
canary uses a synthetic `.invalid` address and must be blocked without actual egress.
Canaries consume only their explicitly expected violation; all others fail teardown.
Contexts close in `offline_page`'s `finally`, using the plugin-wrapped close while
the loopback server and interception remain alive. The browser ledger is checked
after close, not before it, so close-time callbacks cannot escape that assertion.

Python HTTP/socket/DNS/process canaries were observed failing without guards using
harmless transport/process sentinels or a test-owned listener, then passing with
guards (the DNS red run used a numeric documentation IP, not an external lookup).
The browser canary first failed with a synthetic fulfillment sentinel
(`escaped` instead of `blocked`), then passed with interception. There were no live
service calls in either phase.

## Failure traces

On browser failure, inspect `test-results/<test>/trace.zip` with:

```sh
python -m playwright show-trace test-results/<test>/trace.zip
```

Only use synthetic inputs: traces can contain page data and network bodies.
The deliberate browser-canary red run produced a trace; a subsequent smoke-selector
failure trace was checked as a valid ZIP (439 entries). Passing reruns removed
failure artifacts through pytest-playwright's normal retention lifecycle. CI uploads
failure traces for seven days. `test-results/` and pytest caches are ignored.

Pinned pytest-playwright 0.7.0 normally decides retention from `rep_call` alone.
The local `_artifacts_recorder` override reuses its `ArtifactsRecorder`, but also
retains traces for Python safety violations and browser teardown/close failures.
This deliberately version-coupled adapter needs rechecking on plugin upgrades.
A controlled subprocess pytest run swallowed an unexpected synthetic browser fetch:
before the fix it exited 1 with no trace; after the fix it exited 1 with a valid
`trace.zip` (17 entries), despite a passing call phase. The intentional failing test
was then removed. `--setup-show` confirmed session guard setup precedes Playwright
and browser setup and its teardown follows both; context closure precedes server
teardown. Final acceptance: 20 backend tests, 2 browser tests, 22 total.
A verification run also hit one intermittent Back-button actionability timeout
(element resolved, waiting for stability). The unchanged rerun and subsequent
backend/browser/full acceptance passed; this remains a browser-flakiness risk,
not evidence of a production navigation fix.

### Headed browser timeout regression

The headed command reproduced two `Page.goto: net::ERR_FAILED` failures with
`Route.fetch: Request timed out after 5000ms`; only the readiness `/api/hello`
request reached the application log. A backend regression test then confirmed
that the single-threaded server accepted an idle raw socket and timed out on a
second, independent `/api/hello` request. The test observes `get_request` with an
event before sending that second request, uses bounded waits, and closes both
connections in `finally` before server teardown (including on failure).

Setting only `threaded=True` on the test fixture's `make_server` changed that
regression from `1 failed` (`TimeoutError: timed out`) to `1 passed`. Werkzeug's
threaded server uses daemon request threads; the regression explicitly closes its
idle socket rather than leaving a worker blocked. The headed browser checks then
passed unchanged: no routing, redirect, timeout, allowlist, temporary-output or
native-execution guard was relaxed. This demonstrates idle-connection starvation;
the browser's speculative connection is the inferred trigger, not directly traced.

Verified with `/tmp/pulse-tests-venv/bin/python` on macOS:

```text
-m pytest tests/test_offline_guards.py::test_live_server_serves_requests_with_an_idle_connection -q
1 passed in 0.55s
-m pytest -m browser --headed -q
2 passed, 21 deselected in 18.36s
-m pytest -q
23 passed in 18.24s
```

## Validated setup and limits

Local fresh venv: Python 3.12.7 on macOS arm64; pytest 8.3.5,
pytest-playwright 0.7.0, Playwright 1.51.0, downloaded Chromium
134.0.6998.35 (build 1161), Flask 2.3.3, Werkzeug 2.3.7, requests 2.31.0,
tableauhyperapi 0.0.27579 (installed but native execution denied).
The actual validation interpreter is the venv symlink at:

```text
/var/folders/r8/15t4dh416s1gl4hv5syzzsq00000gn/T/opencode/tcm-baseline-venv/bin/python
```

The existing production requirements include unpinned dependencies, so this is not
a fully locked transitive environment. CI Linux execution must be confirmed by CI;
local macOS results do not establish it.

Known defects remain separate, not permanent regression requirements: later-page
403 can report partial success; malformed records can be dropped; browser exports
are unquoted; navigation relies on implicit `window.event` and reset omissions.
This ticket adds no event types or production fixes. Future connected TCM browser
workflows, mixed-event contracts, operational volume, native Hyper, disposable
publication and consumer compatibility require separate tests and human approval.
