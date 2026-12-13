"""Check the demo's enrolled Dex identity and compare attempt-log downloads."""

import argparse
import re
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4

from etl_craft.core.text import parse_env_file
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import expect, sync_playwright

from run_group_b_ui import API, PROJECT, ROOT, record, screenshot, sign_in

ACCOUNT = "sso-test@example.test"


def sso_sign_in(page, origin, screenshot_path):
    page.goto(f"{origin}/ui/signin", wait_until="domcontentloaded")
    site = page.get_by_role("button", name="Visit Site", exact=True)
    sso = page.get_by_role("button", name="Sign in with SSO", exact=True)
    site.or_(sso).first.wait_for()
    if site.is_visible():
        site.click()
    sso.click()
    page.wait_for_url(re.compile(re.escape(origin) + r"/dex/.*"))
    password = page.locator('input[type="password"]')
    email = page.get_by_text("Log in with Email", exact=False)
    password.or_(email).first.wait_for()
    if email.is_visible():
        email.click()
    page.locator('input[name="login"]').fill(ACCOUNT)
    password.fill(Path(".state/sso-test-password").read_text().strip())
    with page.expect_response(
        lambda response: response.url.endswith("/api/v1/login/browser/callback")
    ) as completed:
        page.locator('button[type="submit"]').click()
    assert completed.value.ok, (
        f"SSO callback refused with HTTP {completed.value.status}"
    )
    page.wait_for_url(re.compile(re.escape(origin) + r"/ui/?$"))
    response = page.request.get(f"{origin}/api/v1/whoami")
    assert response.ok, f"SSO browser session returned HTTP {response.status}"
    identity = response.json()
    assert identity.get("role") == "viewer", (
        "SSO account did not receive the viewer role"
    )
    assert identity.get("email") == ACCOUNT, (
        "SSO session resolved to a different account"
    )
    assert identity.get("local_password") is False, "SSO session has a local password"
    expect(page.get_by_role("navigation", name="Main")).to_be_visible()
    screenshot(page, screenshot_path)
    return {"counts": {"sso_sessions": 1}}


def change_membership(page, origin, group, reason, screenshot_path):
    account = parse_env_file(Path(".env.demo-users").read_text())[
        "DEMO_STEWARD_A_USERNAME"
    ]
    sign_in(
        page,
        origin,
        "/ui",
        "admin",
        Path(".state/admin-password").read_text().strip(),
    )
    page.goto(f"{origin}/ui/admin?tab=groups")
    dialog = page.get_by_role("dialog")
    page.get_by_role("button", name="Add group", exact=True).click()
    dialog.get_by_label("Group name").fill(group)
    dialog.get_by_label("Description").fill(reason)
    dialog.get_by_role("button", name="Add group", exact=True).click()
    expect(dialog).to_be_hidden()
    try:
        page.get_by_label("Filter Groups", exact=True).fill(group)
        row_button = page.get_by_role("button", name=group, exact=True)
        expect(row_button).to_be_visible()
        row_button.click()
    except (AssertionError, PlaywrightError):
        raise AssertionError(
            f"the Groups table did not expose generated group {group}"
        ) from None
    members = page.get_by_role("region", name="Members", exact=True)
    stage = "open the add member dialog"
    try:
        page.get_by_role("button", name="Add member", exact=True).click()
        stage = "select the generated group"
        dialog.get_by_label("Group", exact=True).select_option(group)
        stage = "submit the add member dialog"
        dialog.get_by_label("Account name", exact=True).fill(account)
        dialog.get_by_role("button", name="Add member", exact=True).click()
        stage = "read the added member from the group"
        expect(members.get_by_text(account, exact=True)).to_be_visible()
        screenshot(page, screenshot_path)
        stage = "remove the added member"
        members.get_by_role("button", name="Remove", exact=True).click()
        dialog.get_by_role("button", name="Remove", exact=True).click()
        expect(members.get_by_text(account, exact=True)).to_have_count(0)
    except (AssertionError, PlaywrightError):
        raise AssertionError(f"could not {stage} for generated group {group}") from None
    finally:
        if dialog.is_visible():
            page.keyboard.press("Escape")
        row = page.get_by_role("row").filter(has=row_button)
        row.get_by_role("button", name="Disable", exact=True).click()
        dialog.get_by_role("button", name="Disable", exact=True).click()
        expect(dialog).to_be_hidden()
    return {"counts": {"added_members": 1, "removed_members": 1}, "group": group}


def compare_download(page, origin, run_id, attempt_id, screenshot_path):
    sign_in(
        page, origin, "/ui", "admin", Path(".state/admin-password").read_text().strip()
    )
    page.goto(
        f"{origin}{ROOT}/runs/SI_S8H_REDACTION/{run_id}/tasks/redact_probe/attempts/{attempt_id}"
    )
    download_button = page.get_by_role("button", name="Download log", exact=True)
    with page.expect_download() as downloaded:
        download_button.click()
    response = page.request.get(f"{origin}{API}/attempts/{attempt_id}/log")
    assert response.ok, f"attempt log API returned HTTP {response.status}"
    data = downloaded.value.path().read_bytes()
    assert data == response.body(), "the UI and API returned different log bytes"
    assert b"S8.H connector canary: [REDACTED]" in data, (
        "download omitted the masked canary"
    )
    assert f"synthetic-s8h-redaction:{run_id}".encode() not in data, (
        "download exposed the canary"
    )
    screenshot(page, screenshot_path)
    return {
        "counts": {"matching_downloads": 1, "bytes": len(data)},
        "runs": [run_id],
        "attempt_id": attempt_id,
    }


def cross_project_refusal(browser, origin, denied_project, screenshot_path):
    users = parse_env_file(Path(".env.demo-users").read_text())
    project_path = f"/ui/projects/{denied_project}/pipelines"
    endpoint = f"/api/v1/projects/{denied_project}/pipelines"
    with browser.new_context() as admin:
        page = admin.new_page()
        sign_in(
            page,
            origin,
            "/ui",
            "admin",
            Path(".state/admin-password").read_text().strip(),
        )
        response = page.request.get(f"{origin}{endpoint}")
        assert response.ok, f"admin fixture project returned HTTP {response.status}"
    with browser.new_context() as steward:
        page = steward.new_page()
        sign_in(
            page,
            origin,
            "/ui",
            users["DEMO_STEWARD_A_USERNAME"],
            users["DEMO_STEWARD_A_PASSWORD"],
        )
        response = page.request.get(f"{origin}{endpoint}")
        assert response.status in {403, 404}, (
            f"cross-project request returned HTTP {response.status}"
        )
        page.goto(f"{origin}{project_path}")
        expect(page.get_by_role("heading", name="Monitor", exact=True)).to_have_count(0)
        screenshot(page, screenshot_path)
    return {"counts": {"cross_project_refusals": 1}, "fixture_project": denied_project}


def state_actions(page, origin, active_run, failed_run, reason, screenshot_path):
    sign_in(
        page, origin, "/ui", "admin", Path(".state/admin-password").read_text().strip()
    )
    page.goto(f"{origin}{ROOT}/runs/SI_CLIENT_GAMMA/{active_run}")
    expect(page.get_by_role("button", name="Cancel", exact=True)).to_be_enabled()
    page.goto(f"{origin}{ROOT}/runs/SI_S8H_TRIGGER_RETRY/{failed_run}")
    expect(
        page.get_by_role("heading", name=f"Run #{failed_run}", exact=True)
    ).to_be_visible()
    expect(page.get_by_role("button", name="Cancel", exact=True)).to_have_count(0)
    page.get_by_role("button", name="Recover", exact=True).click()
    page.get_by_text("Recover failed tasks", exact=True).click()
    dialog = page.get_by_role("dialog")
    dialog.get_by_label("Reason", exact=False).fill(reason)
    dialog.get_by_label("This is PRODUCTION.", exact=False).fill(PROJECT)
    with page.expect_response(
        lambda response: (
            response.url.endswith(f"{API}/controls")
            and response.request.method == "POST"
        )
    ) as previewed:
        dialog.get_by_role("button", name="Preview recovery", exact=True).click()
    preview = previewed.value
    assert preview.ok, f"recovery preview returned HTTP {preview.status}"
    assert preview.request.post_data_json["dry_run"] is True
    expect(
        dialog.get_by_text("trigger_failing_child", exact=True).first
    ).to_be_visible()
    screenshot(page, screenshot_path)
    return {
        "counts": {"cancel_available": 1, "cancel_hidden": 1, "recovery_plans": 1},
        "runs": [active_run, failed_run],
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--membership", action="store_true")
    parser.add_argument("--denied-project")
    parser.add_argument(
        "--state-runs", type=int, nargs=2, metavar=("ACTIVE_GAMMA", "FAILED_TRIGGER")
    )
    parser.add_argument(
        "--attempt", type=int, nargs=2, metavar=("RUN_ID", "ATTEMPT_ID")
    )
    args = parser.parse_args()
    origin = Path(".state/sso-domain.txt").read_text().strip().rstrip("/")
    url = urlsplit(origin)
    if url.scheme != "https" or not url.hostname or url.username or url.path:
        parser.error("the saved SSO origin must be an HTTPS origin")
    evidence = args.results / "scenarios"
    shots = args.results / "screenshots"
    evidence.mkdir(parents=True, exist_ok=True)
    shots.mkdir(parents=True, exist_ok=True)
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        page = browser.new_page()
        page.set_default_timeout(20_000)
        passed = record(
            evidence,
            "s8h-b-ui-sso",
            ACCOUNT,
            "S8.H sign in with the enrolled demo identity over HTTPS",
            lambda: sso_sign_in(page, origin, shots / "sso-signed-in.png"),
        )
        if args.membership:
            admin_page = browser.new_page()
            admin_page.set_default_timeout(20_000)
            group = f"s8h-{uuid4().hex[:12]}"
            reason = f"S8.H add and remove a member of the ungranted group {group}"
            member_passed = record(
                evidence,
                "s8h-b-ui-group-membership",
                "admin",
                reason,
                lambda: change_membership(
                    admin_page,
                    "http://localhost:8080",
                    group,
                    reason,
                    shots / "group-member.png",
                ),
            )
            passed = passed and member_passed
        if args.attempt:
            log_page = browser.new_page(accept_downloads=True)
            log_page.set_default_timeout(20_000)
            log_passed = record(
                evidence,
                "s8h-b-ui-attempt-log",
                "admin",
                "S8.H compare the UI download and API response for the generated canary",
                lambda: compare_download(
                    log_page,
                    "http://localhost:8080",
                    *args.attempt,
                    shots / "attempt-log.png",
                ),
            )
            passed = passed and log_passed
        if args.denied_project:
            reason = "S8.H compare admin and steward access to the generated project"
            refused = record(
                evidence,
                "s8h-b-ui-cross-project",
                "demo-steward-a",
                reason,
                lambda: cross_project_refusal(
                    browser,
                    "http://localhost:8080",
                    args.denied_project,
                    shots / "cross-project.png",
                ),
            )
            passed = passed and refused
        if args.state_runs:
            reason = "S8.H inspect cancellation and preview recovery of the generated trigger"
            actions = record(
                evidence,
                "s8h-b-ui-state-actions",
                "admin",
                reason,
                lambda: state_actions(
                    browser.new_page(),
                    "http://localhost:8080",
                    *args.state_runs,
                    reason,
                    shots / "state-actions.png",
                ),
            )
            passed = passed and actions
        browser.close()
    return 0 if passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
