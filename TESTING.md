# Offline Regression Tests

## Setup

Use Python 3.12. From the repository root, create and activate a virtual environment,
then install both production and test dependencies:

```sh
python3.12 -m venv venv
. venv/bin/activate
python -m pip install -r requirements.txt -r requirements-test.txt
python -m playwright install chromium
```

On Linux, install Chromium's OS libraries as well by replacing the last command with
`python -m playwright install --with-deps chromium` (may require elevated privileges).
Ubuntu 24.04 is supported by the pinned Playwright version. Check OS support when
setting up Linux or upgrading [test dependencies](requirements-test.txt).
Installation requires package and browser-download network access; test execution
needs no real service credentials or `.env`.

Backend-only runs still require both Python dependency files, including the
Playwright pytest plugin imported by the shared fixtures, but do not require the
Chromium binary. Skip the browser-install command for backend-only setup.

## Run Tests

```sh
python -m pytest -m backend -q
python -m pytest -m browser -q
python -m pytest -q
```

For a visible Chromium window in a desktop session:

```sh
python -m pytest -m browser --headed -q
```

Optionally add `--slowmo 200` to slow browser actions for inspection.
[pytest.ini](pytest.ini) selects Chromium, rejects unknown markers, and retains
traces on failure. This suite currently has no configured PR automation: the
attempted workflow did not run on the upstream PR and has been removed. Run both
groups manually after changes and record
the results in the PR before merging. Other repository checks do not establish
that this suite passed. Passing tests do not authorize merge or deployment.

## Inspect Failures

Open a retained browser trace, substituting its actual path:

```sh
python -m playwright show-trace test-results/<test>/trace.zip
```

Failure traces are retained locally under `test-results/`; they are not uploaded
automatically. Use synthetic inputs only: traces can contain page data and network
bodies. Inspect or preserve needed traces before rerunning tests, which may clear
previous artifacts.

## Coverage And Safety

- [TCM baseline](tests/test_tcm_baseline.py): real Flask route, subscription
  parsing/enrichment, credential validation, TSV output, and extraction-input schema
  through a controlled double, not native Hyper execution. Publication captures cover
  default/explicit targets and retained rows/exports after extraction or publication
  failure; they do not contact Tableau or produce valid Hyper files.
- [TCM extraction](tests/test_tcm_extraction.py): logical `text` descriptors become
  native column types inside the existing helper, using controlled native doubles;
  unavailable types and conversion failures do not start Hyper.
- [TCM publication](tests/test_tcm_publication.py): the real publishing helper sends
  `overwrite=true`, the selected target, and synthetic extract bytes through controlled
  HTTP responses, including a simulated existing-datasource rejection without the flag.
  This does not publish remotely or establish live datasource identity preservation.
  Parsed outgoing XML checks keep special characters and injection-shaped names
  literal, with exactly one datasource and the selected project.
- [TCM completeness](tests/test_tcm_completeness.py): pagination, date chunks,
  downloads, record validation, and Enrichment failures through the real Flask route.
  Partial results report retrieval completeness and publication status; incomplete
  or empty results cannot reach Hyper file creation or publication.
- [Connected TCM browser tests](tests/test_tcm_browser.py): submit the real TCM form
  to the test-owned Flask server and check warnings, publication status, retained
  Activity Events, literal text rendering, and downloaded report contents. Replacement
  confirmation/cancellation and extraction/publication failures use controlled doubles.
- [Browser smoke](tests/test_browser_smoke.py): real page, utility forms and Back
  navigation, local API connection check, and blocked synthetic external fetch.
- [Offline guards](tests/test_offline_guards.py): network/process/native/write
  canaries and loopback server handling of idle connections.
- [Fixture harness](tests/conftest.py): guard lifecycle, controlled upstream
  responses, temporary output containment, local server, browser routing, and traces.
- [Shared TCM support](tests/tcm_test_support.py): synthetic upstream responses and
  inputs used by backend and connected browser tests.

Keep upstream responses controlled and credentials/data synthetic. Keep application
outputs in test-owned temporary directories; deny native extraction and publication
except explicit controlled doubles. Do not connect tests to real services or submit
unrelated utility forms. Unexpected effects must fail even when application code
catches the error. Only the test-owned loopback endpoint and installed Playwright
driver are allowed for their respective network/process boundaries.
Browser routing permits only the local home/connection-check GETs and the exact
local `POST /tcm-activity-logs`. The latter exercises real backend processing with
synthetic upstream responses; it does not permit external service access.

The TCM route reads Flask config `TCM_EXPORT_DIRECTORY` once per export request;
when unset it still writes beside `app.py`. The fixture overrides this config with
a cleaned-up temporary directory, without changing module `__file__`. Default-path
tests intercept writes in memory. This setting does not create directories or
redirect unrelated utility/CLI outputs, and is not a request or environment setting.

These guards are not an OS sandbox: Python monkeypatches do not intercept
Chromium/Node internals or arbitrary foreign-library syscalls. This suite does not
prove real-service integration, native Hyper correctness, publication, operational
volume, or consumer compatibility. Production requirements include unpinned
dependencies, so the environment is not fully transitively locked.

## Replacement Opt-In

Publishing callers of `POST /tcm-activity-logs` must now send
`acknowledge_replacement: true` as a JSON boolean. Missing or other values return
HTTP 400 before external calls. Nonpublishing requests need no acknowledgement.
The legacy publishing value `"on"` requires the same literal boolean acknowledgement.
Missing credentials and missing/invalid custom dates also return HTTP 400 rather
than HTTP 200, so the browser identifies these as request validation failures.
The browser asks for confirmation of the target and scope before sending this flag;
cancellation sends no request and preserves previous results.
For the default date range, confirmation names the submitted Last 7 Days rule;
the server resolves its exact timestamps when the request is processed. Custom
date endpoints are shown as entered. This preserves server-calculated defaults
rather than introducing browser-calculated timestamps.

This flag is explicit opt-in to replacement, not authentication or proof that a
human saw the confirmation. It cannot override complete/nonempty retrieval checks.
Retrieval and publication outcomes remain separate, and output failures retain
recovered rows/downloads. Publication is not retried automatically; any attempted
remote publication failure can leave the remote outcome unknown and must be
verified before retrying. Extraction failures do not imply an unknown remote
outcome because no publication was attempted. These web
guards do not apply to the separate `tcm_activity_cli.py` utility.

Publishing rejects explicitly empty or non-string project names and datasource
prefixes before external calls or file writes. Omitted fields retain their existing
defaults; nonpublishing requests do not validate publication targets.

Invalid extraction result shapes (non-dicts, non-boolean/missing success, or missing
row count/error fields) are treated as extraction failure before their fields are
read. Retrieved Activity Events and downloads remain available, and publication is
not attempted. This checks required field presence, not every field's value, and
does not directly exercise the defensive terminal publication branch.

Connected browser coverage checks that submitted date markup is displayed as text
in real validation errors. The shared error renderer escapes error details as well
as the main error message.
