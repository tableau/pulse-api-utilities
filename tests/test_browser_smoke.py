from __future__ import annotations

import pytest
from playwright.sync_api import Page, expect

from conftest import OfflineSafety


pytestmark = pytest.mark.browser

PANELS: dict[str, list[str]] = {
    "copy-definitions": ["copyDefinitionsForm"],
    "manage-followers": ["manageFollowersForm"],
    "swap-datasources": ["swapDatasourcesForm"],
    "update-preferences": ["updatePreferencesForm"],
    "check-certified": ["checkCertifiedForm"],
    "bulk-scoped": ["bulkScopedForm"],
    "analytics": ["analyticsForm"],
    "tcm-logs": ["tcmLogsForm"],
    "zero-followers": ["zeroFollowersForm"],
    "remove-all-followers": ["removeAllFollowersForm"],
    "export-definitions": ["exportDefinitionsForm"],
    "favorite-metrics": ["favoriteMetricsForm"],
    "backup-restore": ["backupForm", "restoreForm"],
    "custom-calendar-validator": ["calendarValidatorForm"],
}


def test_every_utility_and_local_api(
    offline_page: tuple[Page, list[str]], live_server: str, session_safety: OfflineSafety,
) -> None:
    """Check every utility panel and the local API response using one driver."""
    page, blocked = offline_page
    assert len(session_safety.driver_starts) == 1
    page.goto(live_server)
    expect(page.locator("form")).to_have_count(15)
    for panel, forms in PANELS.items():
        page.locator(f".tab-button[onclick=\"showTab('{panel}')\"]").click()
        for form in forms:
            expect(page.locator(f"#{form}")).to_be_visible()
        page.get_by_role("button", name="← Back to Home").filter(visible=True).first.click()
        expect(page.locator(".utility-card")).to_have_count(14)
        expect(page.locator(".utility-card").first).to_be_visible()
    with page.expect_response(f"{live_server}/api/hello") as response:
        page.get_by_role("button", name="🧪 Test API Connection").click()
    assert response.value.json() == {"message": "Hello World from API!", "status": "success"}
    expect(page.locator("#apiResponse")).to_be_visible()
    expect(page.locator("#apiResponse")).to_contain_text("API Connection Test Successful")
    expect(page.locator("#apiResponse")).to_contain_text('"message": "Hello World from API!"')
    assert blocked == []


def test_browser_guard_blocks_synthetic_external_fetch(
    offline_page: tuple[Page, list[str]], live_server: str,
) -> None:
    """Verify external fetches fail and appear in the browser denial ledger."""
    page, blocked = offline_page
    page.goto(live_server)
    result = page.evaluate("""async () => {
        try { await fetch('https://unexpected.invalid/canary'); return 'escaped'; }
        catch (_) { return 'blocked'; }
    }""")
    assert result == "blocked"
    assert blocked.pop() == "GET https://unexpected.invalid/canary"
