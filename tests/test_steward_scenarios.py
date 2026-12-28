"""Exercise project stewardship and its audits on an isolated SQLite/DuckDB deployment."""

import secrets
import sys
from dataclasses import replace
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
for folder in (ROOT / "tests", ROOT / "generators"):
    if str(folder) not in sys.path:
        sys.path.insert(0, str(folder))

import pytest
from etl_craft.api.app import create_app
from etl_craft.config import load_config
from etl_craft.core.actor import Actor
from etl_craft.core.enums import ActionName, ActorKind, ApiRole, RunStatus
from etl_craft.core.enums_protection import ProtectionKind
from etl_craft.core.enums_uploads import UploadStatus
from etl_craft.core.errors import PermissionDeniedError, UsageError
from etl_craft.engine.connection import engine_db
from etl_craft.services.operations.accounts import AccountAdd
from etl_craft.services.operations.actions import invoke
from etl_craft.services.operations.context import OperationContext
from etl_craft.services.operations.uploads import UploadRequest
from etl_craft.services.operations.values import ValueEdit, ValueKey, ValueUnlock
from fastapi.testclient import TestClient
from pipeline_oracle import expected
from scenarios import catalog
from steward_fixture import FILES, fixture_rows
from test_load_rejects import Client, local_project
from test_rejectable_generation import TRUTH

BUSINESS = "SI_STEWARD_BUSINESS"
AGENTS = "SI_STEWARD_DS_AGENTS"
TYPES = "SI_STEWARD_DS_CUSTOMER_TYPES"
AREAS = "SI_STEWARD_DS_SUPPORT_AREAS"
LANDING = {
    BUSINESS: "steward_cs_data",
    AGENTS: "steward_ds_agents",
    TYPES: "steward_ds_customer_types",
    AREAS: "steward_ds_support_areas",
}
A, B, VIEW = "demo-steward-a", "demo-steward-b", "demo-viewer"
ADMIN = "demo-admin"


@pytest.fixture(scope="module")
def demo(tmp_path_factory):
    project = local_project(tmp_path_factory.mktemp("stewardship"), stewardship=True)
    return Client(project, "alpha")


@pytest.fixture(scope="module")
def owner(demo):
    demo.cli(
        "access",
        "grant",
        "--account",
        "tester",
        "--role",
        "CAN_VIEW",
        "--reason",
        "offline test",
    )
    for name in (A, B, VIEW, "demo-feed"):
        service = name == "demo-feed"
        demo.cli(
            "account",
            "add",
            "--name",
            name,
            "--kind",
            "SERVICE" if service else "USER",
            "--role",
            "viewer",
            *([] if service else ["--password-stdin"]),
            password=None if service else secrets.token_urlsafe(24) + "\n",
        )
        demo.cli(
            "access",
            "grant",
            "--account",
            name,
            "--role",
            "CAN_VIEW",
            "--reason",
            "offline test",
        )
        for pipeline in (BUSINESS, AGENTS, TYPES, AREAS) if name != VIEW else ():
            demo.cli(
                "access",
                "grant",
                "--account",
                name,
                "--pipeline",
                pipeline,
                "--role",
                "CAN_UPLOAD",
                "--reason",
                "offline test",
            )
    with pytest.MonkeyPatch.context() as environment:
        environment.setenv("PRIVACY_HMAC", "offline-test")
        config = load_config(demo.path / "craft-connector.yml")
        engine = engine_db(config)
        try:
            yield OperationContext(
                engine, config, Actor("tester", ActorKind.USER), role=ApiRole.ADMIN
            )
        finally:
            engine.dispose()


@pytest.fixture(scope="module")
def admin_post(owner):
    password = secrets.token_urlsafe(24)
    invoke(
        owner,
        ActionName.ACCOUNT_ADD,
        AccountAdd(
            name=ADMIN,
            role=ApiRole.ADMIN,
            password=password,
        ),
    )
    with TestClient(create_app(owner)) as client:
        login = client.post("/api/v1/login/password", json={"name": ADMIN, "password": password})
        assert login.status_code == 200
        client.headers["Authorization"] = f"Bearer {login.json()['access_token']}"

        def post(path, body):
            response = client.post("/api/v1/projects/support_insights/values" + path, json=body)
            assert response.status_code == 200, response.text
            return response.json()

        yield post


def principal(owner, name):
    kind = ActorKind.SERVICE if name == "demo-feed" else ActorKind.USER
    return replace(owner, actor=Actor(name, kind), role=ApiRole.VIEWER)


def send(ctx, pipeline, path):
    with invoke(ctx, ActionName.UPLOAD, UploadRequest(pipeline_code=pipeline)) as receipt:
        receipt.begin_file(path.name, "application/octet-stream")
        with path.open("rb") as stream:
            while chunk := stream.read(65536):
                receipt.write(chunk)
    return receipt.result["upload_id"], receipt.result["pipeline_run_id"]


def run_upload(demo, pipeline, run_id, *, ok=True):
    return demo.cli(
        "run",
        "--pipeline-code",
        pipeline,
        "--run-id",
        str(run_id),
        "--reason",
        "offline upload check",
        ok=ok,
    )


def check_refusal(demo, path, pipeline, *message):
    status, reason, upload_id = demo.audit(
        "SELECT status, reason, upload_id FROM aud_uploads WHERE file_name=?",
        (path.name,),
    )[0]
    assert status == UploadStatus.REFUSED
    assert all(fragment in reason for fragment in (path.name, *message)), reason
    assert demo.warehouse(
        f"SELECT COUNT(*) FROM lnd.{LANDING[pipeline]} WHERE upload_id=?", (upload_id,)
    ) == [(0,)]


@pytest.mark.parametrize(
    "case,pipeline,extension,fragments",
    [
        ("separator", BUSINESS, "csv", ("header=", "expected", "pipe-delimited")),
        ("txt-separator", TYPES, "txt", ("header=", "expected", "pipe-delimited")),
        ("missing", BUSINESS, "csv", ("header=", "query_status", "corrected")),
        ("workbook-column", AGENTS, "xlsx", ("header=", "first_name", "corrected")),
        (
            "type",
            BUSINESS,
            "csv",
            ("handle_time", "'bad-duration'", "BIGINT", "correct"),
        ),
        (
            "duplicate",
            BUSINESS,
            "csv",
            ("row 3", "CLIENT_ALPHA-90000", "unique", "correct"),
        ),
        (
            "csv-to-xlsx",
            AGENTS,
            "csv",
            ("extension='.csv'", "expected .xlsx", "corrected"),
        ),
        (
            "xlsx-to-csv",
            BUSINESS,
            "xlsx",
            ("extension='.xlsx'", "expected .csv", "corrected"),
        ),
        (
            "pipeline-limit",
            BUSINESS,
            "csv",
            ("size=2097153", "at most 2097152", "MAX_FILE_MB"),
        ),
    ],
)
def test_upload_refusals(demo, owner, tmp_path, case, pipeline, extension, fragments):
    path = tmp_path / f"{case}.{extension}"
    header, row, *_ = (FILES / "business-a.csv").read_text().splitlines()
    if case == "pipeline-limit":
        with path.open("wb") as stream:
            stream.truncate(2 * 1024 * 1024 + 1)
    elif extension == "xlsx":
        from openpyxl import Workbook

        wb = Workbook()
        wb.active.append(["agent_id", "middle_name"])
        wb.active.append([1, case])
        wb.save(path)
    else:
        if "separator" in case:
            text = f"{header},{case}\n{row},{case}\n".replace("|", ",")
        elif case == "missing":
            text = header.replace("|query_status", "") + "\n"
        elif case == "type":
            text = header + "\n" + row.replace("|60|", "|bad-duration|") + "\n"
        else:
            text = f"{header}\n{row}\n{row}\n"
        path.write_text(text)
    _, run_id = send(principal(owner, A), pipeline, path)
    run_upload(demo, pipeline, run_id, ok=False)
    check_refusal(demo, path, pipeline, *fragments)


def test_blanket_upload_limit(demo, owner, tmp_path):
    path = tmp_path / "blanket.csv"
    maximum = owner.config.uploads.max_file_mb
    with path.open("wb") as stream:
        stream.truncate(maximum * 1024 * 1024 + 1)
    with pytest.raises(UsageError, match=f"size exceeds .*expected Uploads.Max_file_mb={maximum}"):
        send(principal(owner, A), BUSINESS, path)
    check_refusal(demo, path, BUSINESS, "size exceeds", "upload a smaller corrected file")


def test_manual_run_without_upload(demo):
    output = demo.cli(
        "run",
        "--pipeline-code",
        BUSINESS,
        "--run-key",
        "without-file",
        "--reason",
        "offline validation check",
        ok=False,
    )
    assert "no uploaded files in this run" in output
    assert "REQUIRE_UPLOADS=Y" in output and "start the run from an upload" in output
    (run_id,) = demo.audit(
        "SELECT pipeline_run_id FROM aud_pipelines_run_log WHERE run_key='without-file'"
    )[0]
    assert demo.warehouse(
        "SELECT COUNT(*) FROM lnd.steward_cs_data WHERE pipeline_run_id=?", (run_id,)
    ) == [(0,)]


def test_permission_to_upload_is_required(demo, owner):
    path = FILES / "business-a.csv"
    with pytest.raises(PermissionDeniedError) as refusal:
        send(principal(owner, VIEW), BUSINESS, path)
    reason = str(refusal.value)
    for part in (
        VIEW,
        BUSINESS,
        "action 'upload'",
        "roles that include it: CAN_UPLOAD, CAN_RUN, CAN_MANAGE",
        "ask an administrator or CAN_MANAGE holder to bind one of them",
    ):
        assert part in reason
    assert demo.audit(
        "SELECT account, status, pipeline_run_id, reason FROM aud_uploads WHERE account=?", (VIEW,)
    ) == [(VIEW, UploadStatus.REFUSED, None, reason)]


def business_key(client, native):
    return {
        "source_id": {"alpha": 1, "beta": 2, "gamma": 3}[client],
        "source_system_identifier": f"CLIENT_{client.upper()}-{native}",
    }


def interaction_request():
    return {
        "pipeline_code": BUSINESS,
        "task_code": "steward_preods_to_ods_interactions",
        "key": business_key("alpha", 90000),
    }


@pytest.mark.parametrize(
    "action,request_type,arguments",
    [
        (ActionName.DATA_EDIT, ValueEdit, {"values": {"query_status": "unauthorized"}}),
        (ActionName.DATA_UNLOCK, ValueUnlock, {"columns": ("query_status",)}),
    ],
    ids=["edit", "unlock"],
)
def test_viewer_cannot_change_values(demo, owner, action, request_type, arguments):
    request = request_type(**interaction_request(), **arguments, reason="offline refusal")
    with pytest.raises(PermissionDeniedError, match=f"{VIEW}.*admin"):
        invoke(principal(owner, VIEW), action, request)
    assert demo.audit(
        "SELECT actor, outcome FROM aud_actions WHERE actor=? AND command=?",
        (VIEW, action),
    ) == [(VIEW, "REFUSED")]


@pytest.mark.parametrize("uploader,scenario", [("a", "valid"), ("b", "correction")])
def test_steward_fixtures_correct_generator_records(uploader, scenario):
    wanted = TRUTH["stewardship"]
    uploads = fixture_rows(FILES / f"business-{uploader}.csv")
    restores = fixture_rows(FILES / f"business-{uploader}-restore.csv")
    for client in TRUTH["clients"]:
        baseline = expected(client, catalog(client)[scenario][-1][0])
        key = baseline["source_system_identifier"]
        for rows, correction, lock in [
            (uploads, wanted[key], "true"),
            (restores, {}, "false"),
        ]:
            expected_row = baseline | correction | {"LOCKED": lock}
            normalized = {
                k: str(v).lower() if isinstance(v, bool) else str(v)
                for k, v in expected_row.items()
            }
            assert [row for row in rows if row["source_system_identifier"] == key] == [normalized]
    assert len(uploads) == len(restores) == len(TRUTH["clients"])


def evidence(ctx, **target):
    return invoke(ctx, ActionName.DATA_PROVENANCE, ValueKey(**target))


def locks(result):
    return {row["column_name"]: row["writer"] for row in result.records if row["locked"]}


def assert_receipt(result, upload_id, actor, column):
    assert any(
        event["upload_id"] == upload_id
        and event["actor"] == actor
        and event["column_name"] == column
        for event in result.history
    )


def apply_upload(demo, owner, account, pipeline, path):
    upload_id, run_id = send(principal(owner, account), pipeline, path)
    run_upload(demo, pipeline, run_id)
    assert demo.audit(
        "SELECT status, account FROM aud_uploads WHERE upload_id=?", (upload_id,)
    ) == [(UploadStatus.LOADED, account)]
    if pipeline != BUSINESS:
        child_id, status = demo.audit(
            "SELECT child.pipeline_run_id, child.status FROM aud_pipelines_run_log AS child "
            "JOIN aud_task_run_log AS parent ON parent.task_run_id=child.triggered_by_task_run_id "
            "WHERE parent.pipeline_run_id=?",
            (run_id,),
        )[0]
        if status != RunStatus.SUCCESS:
            run_upload(demo, "SI_REFERENCE", child_id)
    return upload_id


def test_customer_type_txt_and_support_area_csv_land(demo, owner):
    for pipeline, table, filename, key, field in (
        (TYPES, "customer_types", "customer_types.txt", "customer_type_id", "description"),
        (AREAS, "support_areas", "support_areas.csv", "support_area_id", "description"),
    ):
        path = FILES / filename
        upload_id = apply_upload(demo, owner, A, pipeline, path)
        row = fixture_rows(path)[0]
        assert demo.warehouse(
            f"SELECT {field}, updated_by, upload_id FROM ds.{table} WHERE {key}=?",
            (int(row[key]),),
        ) == [(row[field], A, upload_id)]


def deliver(demo, client, label, rows):
    feed = Client((demo.path, demo.cli), client)
    feed.deliver(rows)
    return feed.run(label)


def protection_counts(demo, run_id, task, *, rows, values):
    (task_log,) = demo.audit(
        "SELECT audit.task_log FROM aud_task_run_log AS audit "
        "JOIN cfg_tasks AS tasks ON tasks.task_id=audit.task_id "
        "WHERE audit.pipeline_run_id=? AND tasks.task_code=?",
        (run_id, task),
    )[0]
    assert {f"PROTECTED_ROWS = {rows}", f"PROTECTED_VALUES = {values}"} <= set(
        task_log.splitlines()
    ), task_log


def release_column(post, target, column):
    result = post("/unlock", target | {"columns": [column], "reason": "Return field to source"})
    assert unlock_recorded(result["history"], ADMIN, column)


def unlock_recorded(history, actor, column):
    return any(
        item["actor"] == actor
        and item["event_kind"] == ProtectionKind.UNLOCK
        and item["column_name"] == column
        for item in history
    )


def test_business_corrections_through_refresh(demo, owner, admin_post, tmp_path):
    for client in TRUTH["clients"]:
        cases = catalog(client)
        deliver(demo, client, "before-steward", cases["valid"][0] + cases["correction"][1])
    first = apply_upload(demo, owner, A, BUSINESS, FILES / "business-a.csv")
    apply_upload(demo, owner, B, BUSINESS, FILES / "business-b.csv")
    target = interaction_request()
    protected = evidence(owner, **target)
    initial_locks = locks(protected)
    upload_fields = set(fixture_rows(FILES / "business-a.csv")[0]) - {
        "LOCKED",
    }
    assert upload_fields <= initial_locks.keys()
    assert initial_locks["query_status"] == A
    release_column(admin_post, target, "work_time")
    assert_receipt(protected, first, A, "query_status")
    assert demo.warehouse(
        "SELECT updated_by, upload_id FROM ods.interactions WHERE source_system_identifier=?",
        (target["key"]["source_system_identifier"],),
    ) == [(A, first)]

    cases = catalog("alpha")
    machine = cases["replay"][0]
    deliver(demo, "alpha", "first-machine", machine)

    run_id = deliver(demo, "alpha", "locked-refresh", cases["steward_refresh"][0] + machine)
    protection_counts(demo, run_id, "alpha_preods_to_ods_interactions", rows=2, values=11)
    unstewarded = evidence(owner, **(target | {"key": business_key("alpha", 90022)}))
    assert unstewarded.records and not locks(unstewarded)
    assert demo.warehouse(
        "SELECT query_status, customer_rating FROM ods.interactions "
        "WHERE source_system_identifier='CLIENT_ALPHA-90022'"
    ) == [("RESOLVED", 3)]
    refreshed = evidence(owner, **target)
    assert locks(refreshed) == {
        name: actor for name, actor in initial_locks.items() if name != "work_time"
    }
    assert_receipt(refreshed, first, A, "query_status")
    assert demo.warehouse(
        "SELECT query_status, customer_rating, work_time FROM ods.interactions "
        "WHERE source_system_identifier='CLIENT_ALPHA-90000'"
    ) == [("OWNER CHECKED A", 4, 35)]

    second_file = tmp_path / "second-steward.csv"
    header, row, *_ = (FILES / "business-a.csv").read_text().splitlines()
    second_row = row.split("|")
    columns = header.split("|")
    second_row[columns.index("query_status")] = "SECOND CHECK"
    second_row[columns.index("work_time")] = "35"
    second_file.write_text(header + "\n" + "|".join(second_row) + "\n")
    second = apply_upload(demo, owner, B, BUSINESS, second_file)
    reedited = evidence(owner, **target)
    assert locks(reedited)["query_status"] == B
    assert_receipt(reedited, second, B, "query_status")
    assert demo.warehouse(
        "SELECT query_status, updated_by, upload_id FROM ods.interactions "
        "WHERE source_system_identifier='CLIENT_ALPHA-90000'"
    ) == [("SECOND CHECK", B, second)]

    released = tmp_path / "business-release.csv"
    second_row[columns.index("LOCKED")] = "false"
    released.write_text(header + "\n" + "|".join(second_row) + "\n")
    release_id = apply_upload(demo, owner, B, BUSINESS, released)
    unlocked = evidence(owner, **target)
    assert not locks(unlocked)
    assert unlock_recorded(unlocked.history, B, "query_status")
    assert_receipt(unlocked, release_id, B, "query_status")
    deliver(demo, "alpha", "after-unlock", [cases["steward_refresh"][0][0]])
    assert demo.warehouse(
        "SELECT query_status, customer_rating, work_time FROM ods.interactions "
        "WHERE source_system_identifier='CLIENT_ALPHA-90000'"
    ) == [("RESOLVED", 3, 35)]


def test_admin_edit_locks_only_changed_value(demo, owner, admin_post):
    original, later = catalog("alpha")["late_update"]
    deliver(demo, "alpha", "before-value-edit", original)
    target = interaction_request() | {"key": business_key("alpha", 90023)}
    result = admin_post(
        "",
        target
        | {
            "values": {"query_status": "ADMIN VERIFIED"},
            "reason": "Verify the contact record",
        },
    )
    assert {
        cell["column_name"]: cell["writer"] for cell in result["records"] if cell["locked"]
    } == {
        "query_status": ADMIN,
    }
    run_id = deliver(demo, "alpha", "after-value-edit", later)
    protection_counts(demo, run_id, "alpha_preods_to_ods_interactions", rows=1, values=1)
    assert locks(evidence(owner, **target)) == {"query_status": ADMIN}
    assert demo.warehouse(
        "SELECT query_status, CAST(interaction_date AS VARCHAR) FROM ods.interactions "
        "WHERE source_system_identifier='CLIENT_ALPHA-90023'"
    ) == [("ADMIN VERIFIED", "2026-01-01 12:00:00")]


def test_reference_refresh_with_xlsx(demo, owner, admin_post, tmp_path):
    from openpyxl import Workbook

    target = {"pipeline_code": AGENTS, "task_code": "steward_to_ds_agents", "key": {"agent_id": 1}}
    first = apply_upload(demo, owner, A, AGENTS, FILES / "agents.xlsx")
    uploaded = evidence(owner, **target)
    initial_locks = locks(uploaded)
    assert set(fixture_rows(FILES / "agents.xlsx")[0]) - {"LOCKED"} <= initial_locks.keys()
    assert initial_locks["first_name"] == A
    release_column(admin_post, target, "middle_name")
    assert_receipt(uploaded, first, A, "first_name")
    assert demo.warehouse("SELECT updated_by, upload_id FROM ds.agents WHERE agent_id=1") == [
        (A, first),
    ]

    def apply(name, actor, first_name, middle_name, locked=True):
        book = Workbook()
        row = fixture_rows(FILES / "agents.xlsx")[0]
        book.active.append(list(row))
        book.active.append(
            list(
                (
                    row | {"first_name": first_name, "middle_name": middle_name, "LOCKED": locked}
                ).values()
            )
        )
        path = tmp_path / f"{name}.xlsx"
        book.save(path)
        book.close()
        return apply_upload(demo, owner, actor, AGENTS, path)

    def values():
        return demo.warehouse("SELECT first_name, middle_name FROM ds.agents WHERE agent_id=1")

    refresh = apply("feed-refresh", "demo-feed", "JOHN", "B.")
    (refresh_run,) = demo.audit(
        "SELECT pipeline_run_id FROM aud_uploads WHERE upload_id=?", (refresh,)
    )[0]
    protection_counts(demo, refresh_run, "steward_to_ds_agents", rows=1, values=1)
    assert values() == [("JOHN S8B", "B.")]
    assert locks(evidence(owner, **target)) == {
        name: actor for name, actor in initial_locks.items() if name != "middle_name"
    }
    second = apply("second-steward", B, "JOHN VERIFIED", "B.")
    assert values() == [("JOHN VERIFIED", "B.")]
    assert locks(evidence(owner, **target))["first_name"] == B
    assert_receipt(evidence(owner, **target), second, B, "first_name")
    release_id = apply("agent-release", B, "JOHN VERIFIED", "B.", locked=False)
    unlocked = evidence(owner, **target)
    assert not locks(unlocked)
    assert unlock_recorded(unlocked.history, B, "first_name")
    assert_receipt(unlocked, release_id, B, "first_name")
    apply("after-unlock", "demo-feed", "JOHN", "C.")
    assert values() == [("JOHN", "C.")]
    assert not locks(evidence(owner, **target))
