"""Run Group B browser checks with the existing demo admin and steward accounts."""

import argparse
import json
import re
from functools import partial
from pathlib import Path
from urllib.parse import quote
from uuid import uuid4

from etl_craft.core.text import parse_env_file
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import expect, sync_playwright

# run_group_b_data puts ci/ on the path and imports these demo helpers from acceptance.
from run_group_b_data import (
    CheckFailed,
    await_end,
    cli,
    load,
    start_run,
    tasks_of,
    verify,
)

PROJECT = "support_insights"
PIPELINE = "SI_S8H_TRANSACTIONS"
ROOT = f"/ui/projects/{PROJECT}"
PIPELINE_URL = f"{ROOT}/pipelines/{PIPELINE}"
API = f"/api/v1/projects/{PROJECT}"
UPLOADS = {
    "SI_STEWARD_DS_AGENTS",
    "SI_STEWARD_DS_CUSTOMER_TYPES",
    "SI_STEWARD_DS_SUPPORT_AREAS",
    "SI_STEWARD_BUSINESS",
}
STEWARD_PREFIXES = ("DEMO_STEWARD_A", "DEMO_STEWARD_B", "S8D_STEWARD")


def sign_in(page, base_url, destination, name, password):
    page.goto(f"{base_url}/ui/signin?return_to={quote(destination, safe='')}")
    page.get_by_label("Account name", exact=True).fill(name)
    page.get_by_label("Password", exact=True).fill(password)
    page.get_by_role("button", name="Sign in", exact=True).click()
    page.wait_for_url(f"{base_url}{destination}")


def screenshot(page, path):
    page.screenshot(path=path, animations="disabled")


def admin_browse(page, base_url, shots):
    page.goto(f"{base_url}/ui")
    expect(page.get_by_role("heading", name="Projects", exact=True)).to_be_visible()
    page.get_by_role("link", name=PROJECT, exact=True).click()
    page.get_by_role("navigation", name="Main").get_by_role(
        "link", name="Pipelines"
    ).click()
    expect(page.get_by_role("heading", name="Monitor", exact=True)).to_be_visible()
    page.goto(f"{base_url}/ui/admin?tab=roles")
    roles = page.get_by_role("table", name="Roles", exact=True)
    expect(roles.get_by_role("row").filter(has_text="CAN_MANAGE")).to_be_visible()
    screenshot(page, shots / "admin-roles.png")
    return {"counts": {"home": 1, "monitor": 1, "admin_role_tables": 1}}


def start_generated_run(page, base_url, reason, shots):
    page.goto(f"{base_url}{PIPELINE_URL}")
    expect(
        page.get_by_role("heading", name=PIPELINE, exact=True, level=1)
    ).to_be_visible()
    page.get_by_role("button", name="Run now", exact=True).click()
    dialog = page.get_by_role("dialog")
    dialog.get_by_label("Reason", exact=False).fill(reason)
    confirm = dialog.get_by_label("This is PRODUCTION.", exact=False)
    if confirm.count():
        confirm.fill(PROJECT)
    with page.expect_response(
        lambda response: (
            response.url.endswith(f"{API}/runs") and response.request.method == "POST"
        )
    ) as admitted:
        dialog.get_by_role("button", name="Run now", exact=True).click()
    response = admitted.value
    assert response.ok, f"generated run refused with HTTP {response.status}"
    run_id = response.json()["run"]["pipeline_run_id"]
    page.goto(f"{base_url}{ROOT}/runs/{PIPELINE}/{run_id}")
    expect(
        page.get_by_role("heading", name=f"Run #{run_id}", exact=True)
    ).to_be_visible()
    selector = page.get_by_role("tab", name="List", exact=True)
    expect(selector).to_be_visible()
    selector.click()
    task = page.get_by_role("button", name="load_transactions", exact=True)
    expect(task).to_be_visible()
    task.click()
    expect(
        page.get_by_role("heading", name="load_transactions", exact=True)
    ).to_be_visible()
    screenshot(page, shots / "admin-generated-run.png")
    return {"counts": {"admitted_runs": 1, "task_details": 1}, "runs": [run_id]}


def trigger_link(page, base_url, parent, shots):
    """Follow the parent's triggered-run link to the exact child and back."""
    api = page.request.get(f"{base_url}{API}/runs/{parent}")
    assert api.ok, f"parent run {parent} returned HTTP {api.status}"
    run = api.json()
    parent_code = run["pipeline_code"]
    [child] = run["child_run_ids"]
    child_api = page.request.get(f"{base_url}{API}/runs/{child}")
    assert child_api.ok, f"child run {child} returned HTTP {child_api.status}"
    child_code = child_api.json()["pipeline_code"]
    page.goto(f"{base_url}{ROOT}/runs/{parent_code}/{parent}")
    link = page.get_by_role("link", name=f"{child_code} #{child}", exact=True)
    expect(link).to_be_visible()
    expect(page.get_by_text(re.compile(r"^Loading"))).to_have_count(0)
    screenshot(page, shots / "trigger-parent.png")
    link.click()
    page.wait_for_url(f"{base_url}{ROOT}/runs/{child_code}/{child}")
    expect(
        page.get_by_role("heading", name=f"Run #{child}", exact=True)
    ).to_be_visible()
    back = page.get_by_role("link", name=f"{parent_code} #{parent}", exact=True)
    expect(back).to_be_visible()
    expect(page.get_by_text(re.compile(r"^Loading"))).to_have_count(0)
    screenshot(page, shots / "trigger-child.png")
    back.click()
    page.wait_for_url(f"{base_url}{ROOT}/runs/{parent_code}/{parent}")
    expect(
        page.get_by_role("heading", name=f"Run #{parent}", exact=True)
    ).to_be_visible()
    return {"counts": {"child_links": 1, "parent_links": 1}, "runs": [parent, child]}


def submit_control(page, base_url, pipeline, run_id, reason, open_dialog, action):
    """Open a run's control dialog, give the reason and submit it; return the control."""
    open_run_pane(page, base_url, pipeline, run_id)
    open_dialog()
    dialog = page.get_by_role("dialog")
    dialog.get_by_label("Reason", exact=False).fill(reason)
    confirm = dialog.get_by_label("This is PRODUCTION.", exact=False)
    if confirm.count():
        confirm.fill(PROJECT)
    with page.expect_response(
        lambda response: (
            response.url.endswith(f"{API}/controls")
            and response.request.method == "POST"
        )
    ) as submitted:
        dialog.get_by_role("button", name=action, exact=True).click()
    response = submitted.value
    assert response.ok, f"{action} on run {run_id} refused with HTTP {response.status}"
    return response.json()["control_id"]


def open_run_pane(page, base_url, pipeline, run_id):
    """Open the run in its pipeline's workspace, where the run's controls are."""
    page.goto(f"{base_url}{ROOT}/pipelines/{pipeline}?run={run_id}")
    expect(page.get_by_role("heading", name="Run identifier", exact=True)).to_have_text(
        f"Run #{run_id}"
    )


def settled(page, base_url, pipeline, run_id, shots, name):
    open_run_pane(page, base_url, pipeline, run_id)
    expect(page.get_by_text(re.compile(r"^Loading"))).to_have_count(0)
    screenshot(page, shots / name)


def cancel_run(page, base_url, reason, shots):
    """Abort a held SI_S8H_RECOVERY run from the UI; the pipeline is resumed afterwards."""
    pipeline = "SI_S8H_RECOVERY"
    run_id = start_run(pipeline, f"s8h-cancel-{uuid4().hex}", f"{reason}: admit")
    cli(
        "pause",
        "--pipeline-code",
        pipeline,
        "--active-runs",
        "DRAIN",
        "--reason",
        f"{reason}: hold the run in progress",
    )
    try:
        held = cli("status", "--pipeline-code", pipeline, "--run-id", str(run_id))[
            "run"
        ]
        verify(
            held["status"] == "IN-PROGRESS",
            f"{pipeline} run {run_id} ended {held['status']} before the hold",
        )

        def open_abort():
            page.get_by_role("button", name="Run actions, logs and key").click()
            page.get_by_role("menuitem", name="Abort", exact=True).click()

        control = submit_control(
            page, base_url, pipeline, run_id, reason, open_abort, "Abort"
        )
        ended = await_end(pipeline, run_id, minutes=5)
        verify(
            ended["status"] == "CANCELLED",
            f"{pipeline} run {run_id} ended {ended['status']} after abort",
        )
        settled(page, base_url, pipeline, run_id, shots, "cancel-run.png")
    finally:
        cli(
            "resume",
            "--pipeline-code",
            pipeline,
            "--reason",
            f"{reason}: release the fixture",
        )
    children = cli("status", "--pipeline-code", pipeline, "--run-id", str(run_id))[
        "run"
    ]["child_run_ids"]
    for child in children:
        await_end("SI_S8H_TRANSACTIONS", child, minutes=5)
    return {
        "counts": {"aborted": 1, "child_runs": len(children)},
        "control_id": control,
        "runs": [run_id, *children],
    }


def recover_run(page, base_url, reason, shots):
    """Recover a failed SI_S8H_RECOVERY run from the UI after its input is repaired."""
    pipeline, check = "SI_S8H_RECOVERY", "check_generated_input"
    run_id = start_run(
        pipeline, f"s8h-recover-{uuid4().hex}", f"{reason}: admit bad generated input"
    )
    verify(
        await_end(pipeline, run_id, minutes=5)["status"] == "FAILED",
        f"{pipeline} run {run_id} did not fail on the generated input",
    )
    first = tasks_of(pipeline, run_id)
    repair = "SI_S8H_RECOVERY_REPAIR"
    repair_id = start_run(
        repair, f"s8h-repair-{uuid4().hex}", f"{reason}: correct only the generated key"
    )
    verify(
        await_end(repair, repair_id, minutes=5)["status"] == "SUCCESS",
        f"{repair} run {repair_id} did not correct the generated key",
    )
    try:
        control = submit_control(
            page,
            base_url,
            pipeline,
            run_id,
            reason,
            lambda: page.get_by_role("button", name="Recover run", exact=True).click(),
            "Recover run",
        )
        ended = await_end(pipeline, run_id, minutes=5)
        after = tasks_of(pipeline, run_id)
        verify(
            ended["status"] == "SUCCESS",
            f"{pipeline} run {run_id} ended {ended['status']} after recovery",
        )
        verify(
            after[check]["attempt_count"] > first[check]["attempt_count"],
            f"{pipeline} run {run_id} did not start a new attempt for {check}",
        )
        verify(
            after["trigger_transactions"]["attempt_count"]
            == first["trigger_transactions"]["attempt_count"],
            f"{pipeline} run {run_id} repeated the completed trigger",
        )
        settled(page, base_url, pipeline, run_id, shots, "recover-run.png")
    finally:
        restored = load(f"{reason}: restore original generated rows")
    return {
        "counts": {"recovered": 1, "repairs": 1},
        "control_id": control,
        "runs": [run_id, repair_id, restored],
    }


def explain_run(account):
    return cli(
        "access",
        "explain",
        "--account",
        account,
        "--action",
        "run",
        "--pipeline",
        PIPELINE,
    )


def run_now_for(browser, base_url, name, password, shots, shot):
    """Whether the steward's own session offers Run now on the generated pipeline."""
    with browser.new_context() as context:
        page = context.new_page()
        page.set_default_timeout(20_000)
        sign_in(page, base_url, PIPELINE_URL, name, password)
        button = page.get_by_role("button", name="Run now", exact=True)
        expect(button).to_be_visible()
        expect(page.get_by_text(re.compile(r"^Loading"))).to_have_count(0)
        enabled = button.is_enabled()
        screenshot(page, shots / shot)
        return enabled


def grant_inheritance(browser, base_url, name, password, reason, shots):
    """A group binding reaches a steward only while the steward is a member."""
    group = f"s8h-{uuid4().hex[:12]}"
    cli("group", "add", "--name", group, "--description", reason)
    binding = (
        "--group",
        group,
        "--role",
        "CAN_RUN",
        "--project",
        PROJECT,
        "--pipeline",
        PIPELINE,
    )
    states = []
    try:
        cli("access", "grant", *binding, "--reason", f"{reason}: bind {group}")
        for stage, change in (
            ("before", None),
            ("member", "add-member"),
            ("removed", "remove-member"),
        ):
            if change:
                cli("group", change, "--name", group, "--account", name)
            explained = explain_run(name)
            offered = run_now_for(
                browser, base_url, name, password, shots, f"grant-{stage}.png"
            )
            states.append(
                (stage, explained["allowed"], offered, explained["allowed_by"])
            )
    finally:
        cli("access", "revoke", *binding, "--reason", f"{reason}: unbind {group}")
        cli("group", "disable", "--name", group)
    expected = [
        ("before", False, False),
        ("member", True, True),
        ("removed", False, False),
    ]
    actual = [state[:3] for state in states]
    assert actual == expected, (
        f"run permission by stage (stage, explain, Run now): {actual}"
    )
    return {
        "counts": {"granted_stages": 1, "refused_stages": 2},
        "group": group,
        "allowed_by": states[1][3],
    }


def steward_matrix(page, base_url, shots, label):
    with page.expect_response(
        lambda response: response.url.endswith("/api/v1/roles")
    ) as roles:
        page.goto(f"{base_url}/ui/admin?tab=roles")
    public_roles = roles.value
    if public_roles.ok:
        expect(
            page.get_by_role("button", name="Create role", exact=True)
        ).to_be_disabled()
    else:
        assert public_roles.status in {403, 404}, (
            f"{label}: roles returned HTTP {public_roles.status}"
        )

    page.goto(f"{base_url}{PIPELINE_URL}")
    expect(
        page.get_by_role("heading", name=PIPELINE, exact=True, level=1)
    ).to_be_visible()
    expect(page.get_by_role("button", name="Run now", exact=True)).to_be_disabled()
    page.goto(f"{base_url}{ROOT}/uploads")
    expect(page.get_by_text("Upload a file", exact=True)).to_be_visible()
    picker = page.get_by_role("combobox", name="Pipeline", exact=True)
    expect(picker).to_be_enabled()
    actual = set(
        picker.locator("option").evaluate_all(
            "options => options.map(option => option.value)"
        )
    )
    assert actual == UPLOADS, f"{label}: eligible pipelines are {sorted(actual)}"
    screenshot(page, shots / f"{label.lower()}-uploads.png")
    return {
        "counts": {
            "upload_grants": len(actual),
            "run_refusals": 1,
            "role_admin_refusals": 1,
        }
    }


def record(folder, case, actor, reason, action):
    try:
        outcome = {"outcome": "passed", **action()}
    except (AssertionError, CheckFailed, PlaywrightError, OSError, ValueError) as error:
        outcome = {
            "outcome": "failed",
            "counts": {"failures": 1},
            "failure": type(error).__name__,
        }
        if isinstance(error, (AssertionError, CheckFailed)):
            outcome["failure"] = str(error)[:850]
        elif isinstance(error, PlaywrightError):
            outcome["failure"] += ": " + " ".join(str(error).splitlines()[:3])[:850]
    data = {"actor": actor, "reason": reason, **outcome}
    (folder / f"{case}.json").write_text(json.dumps(data, indent=2) + "\n")
    print(f"{case}: {outcome['outcome']} {outcome.get('failure', '')}", flush=True)
    return outcome["outcome"] == "passed"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("results", type=Path)
    parser.add_argument("--base-url", default="http://localhost:8080")
    parser.add_argument(
        "--check",
        action="append",
        choices=(
            "navigation",
            "run",
            "roles",
            "trigger-link",
            "cancel",
            "recover",
            "grant-inheritance",
        ),
    )
    parser.add_argument(
        "--trigger-run", type=int, help="A trigger parent run with one child."
    )
    args = parser.parse_args()
    folder, shots = (args.results / child for child in ("scenarios", "screenshots"))
    folder.mkdir(parents=True, exist_ok=True)
    shots.mkdir(parents=True, exist_ok=True)
    passwords = parse_env_file(Path(".env.demo-users").read_text())
    reason = f"S8.H Group B Playwright generated run {uuid4().hex}"
    results = []
    checks = set(args.check or ("navigation", "run", "roles"))
    if "trigger-link" in checks and args.trigger_run is None:
        parser.error("--check trigger-link needs --trigger-run")
    with sync_playwright() as playwright:
        browser = playwright.chromium.launch()
        with browser.new_context() as context:
            page = context.new_page()
            page.set_default_timeout(20_000)
            try:
                sign_in(
                    page,
                    args.base_url,
                    "/ui",
                    "admin",
                    Path(".state/admin-password").read_text().strip(),
                )
            except (PlaywrightError, OSError, KeyError):
                raise SystemExit("The demo admin could not sign in") from None
            if "navigation" in checks:
                results.append(
                    record(
                        folder,
                        "s8h-b-ui-navigation",
                        "admin",
                        "S8.H inspect navigation and roles",
                        lambda: admin_browse(page, args.base_url, shots),
                    )
                )
            if "trigger-link" in checks:
                results.append(
                    record(
                        folder,
                        "s8h-b-ui-trigger-link",
                        "admin",
                        "S8.H follow the triggered child run link and return to its parent",
                        lambda: trigger_link(
                            page, args.base_url, args.trigger_run, shots
                        ),
                    )
                )
            for check, case, why, action in (
                (
                    "cancel",
                    "s8h-b-ui-cancel",
                    "S8.H abort a held run from the UI",
                    cancel_run,
                ),
                (
                    "recover",
                    "s8h-b-ui-recover",
                    "S8.H recover a repaired failed run from the UI",
                    recover_run,
                ),
            ):
                if check in checks:
                    results.append(
                        record(
                            folder,
                            case,
                            "admin",
                            why,
                            partial(action, page, args.base_url, why, shots),
                        )
                    )
            if "run" in checks:
                results.append(
                    record(
                        folder,
                        "s8h-b-ui-run",
                        "admin",
                        reason,
                        lambda: start_generated_run(page, args.base_url, reason, shots),
                    )
                )
        if "grant-inheritance" in checks:
            name = passwords["DEMO_STEWARD_A_USERNAME"]
            why = "S8.H bind CAN_RUN to a generated group and change the steward's membership"
            results.append(
                record(
                    folder,
                    "s8h-b-ui-grant-inheritance",
                    "demo-host",
                    why,
                    partial(
                        grant_inheritance,
                        browser,
                        args.base_url,
                        name,
                        passwords["DEMO_STEWARD_A_PASSWORD"],
                        why,
                        shots,
                    ),
                )
            )
        for prefix in STEWARD_PREFIXES if "roles" in checks else ():
            name = passwords[f"{prefix}_USERNAME"]
            with browser.new_context() as context:
                page = context.new_page()
                page.set_default_timeout(20_000)
                try:
                    sign_in(
                        page,
                        args.base_url,
                        PIPELINE_URL,
                        name,
                        passwords[f"{prefix}_PASSWORD"],
                    )
                except (PlaywrightError, OSError, KeyError):
                    print(f"{prefix}: demo steward could not sign in", flush=True)
                    results.append(False)
                    continue
                results.append(
                    record(
                        folder,
                        f"s8h-b-ui-{prefix.lower().replace('_', '-')}",
                        name,
                        "S8.H compare the steward UI with its existing grants",
                        partial(steward_matrix, page, args.base_url, shots, prefix),
                    )
                )
        browser.close()
    return 0 if all(results) else 1


if __name__ == "__main__":
    raise SystemExit(main())
