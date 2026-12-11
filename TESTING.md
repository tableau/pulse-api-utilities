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
The [CI workflow](.github/workflows/tests.yml) uses Ubuntu 24.04 for compatibility
with the pinned Playwright version. Recheck OS support before changing that runner
or upgrading [test dependencies](requirements-test.txt).
Installation requires package and browser-download network access; test execution
needs no real service credentials or `.env`.

Backend-only runs still require both Python dependency files, including the
Playwright pytest plugin imported by the shared fixtures, but do not require the
Chromium binary. Skip the browser-install command for backend-only setup; the CI
backend job likewise does not install a browser.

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
traces on failure. CI runs backend and browser checks separately. Forks run both
jobs on every push and skip them on pull-request events to avoid duplicate test
runs. Upstream runs both jobs for pull requests targeting any branch, and for pushes
to `main` or `feature/pulse-usage-activity-log-events`. Other upstream push events
skip the jobs. Fork push results provide validation independently of upstream
Actions settings, but do not replace upstream PR checks or approval requirements.
Policy is that both checks must pass before merge; the workflow does not enforce
required checks or branch protection. Passing tests do not authorize merge or
deployment.

## Inspect Failures

Open a retained browser trace, substituting its actual path:

```sh
python -m playwright show-trace test-results/<test>/trace.zip
```

CI uploads failure artifacts from `test-results/` for seven days. Use synthetic
inputs only: traces can contain page data and network bodies.

## Coverage And Safety

- [TCM baseline](tests/test_tcm_baseline.py): real Flask route, subscription
  parsing/enrichment, credential validation, TSV output, and extraction-input schema
  through a controlled double, not native Hyper execution.
- [Browser smoke](tests/test_browser_smoke.py): real page, utility forms and Back
  navigation, local API connection check, and blocked synthetic external fetch.
- [Offline guards](tests/test_offline_guards.py): network/process/native/write
  canaries and loopback server handling of idle connections.
- [Fixture harness](tests/conftest.py): guard lifecycle, controlled upstream
  responses, temporary output containment, local server, browser routing, and traces.

Keep upstream responses controlled and credentials/data synthetic. Keep application
outputs in test-owned temporary directories; deny native extraction and publication
except explicit controlled doubles. Do not connect tests to real services or submit
unrelated utility forms. Unexpected effects must fail even when application code
catches the error. Only the test-owned loopback endpoint and installed Playwright
driver are allowed for their respective network/process boundaries.

These guards are not an OS sandbox: Python monkeypatches do not intercept
Chromium/Node internals or arbitrary foreign-library syscalls. This suite does not
prove real-service integration, native Hyper correctness, publication, operational
volume, or consumer compatibility. Production requirements include unpinned
dependencies, so the environment is not fully transitively locked.
