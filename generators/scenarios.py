"""Fixed source deliveries. Scenarios own ±90_000..90_099, below the generated sequence."""

BASE = {
    "alpha": {
        "key": ("INTERACTION_ID", 90000),
        "agent_id": ("AGENT_PSEUDO_NAME", "JDOE"),
        "interaction_date": ("CONTACT_DATE", "02/01/2026 12:00:00"),
        "support_area_id": ("SUPPORT_CATEGORY", "ORDER ISSUES"),
        "interaction_status": ("INTERACTION_STATUS", "COMPLETED"),
        "interaction_type": ("INTERACTION_TYPE", "CALL"),
        "customer_type_id": ("TYPE_OF_CUSTOMER", "FIRST-TIME SHOPPER"),
        "handle_time": ("INTERACTION_DURATION", 60),
        "work_time": ("TOTAL_TIME", 75),
        "first_contact_resolution": ("RESOLVED_IN_FIRST_CONTACT", "YES"),
        "query_status": ("STATUS_OF_CUSTOMER_INCIDENT", "RESOLVED"),
        "solution_type": ("SOLUTION_TYPE", "SELF-HELP OPTION"),
        "customer_rating": ("RATING", 6),
    },
    "beta": {
        "key": ("SUPPORT_IDENTIFIER", "90000"),
        "agent_id": ("AGENT_CODE", "IGONZALEZ"),
        "interaction_date": ("DATE_OF_INTERACTION", "20260102120000"),
        "support_area_id": ("CONTACT_REGARDING", "RIDE ISSUES"),
        "interaction_status": ("STATUS_OF_INTERACTION", "INTERACTION COMPLETED"),
        "interaction_type": ("TYPE_OF_INTERACTION", "CALL"),
        "customer_type_id": ("CUSTOMER_TYPE", "FIRST-TIME RIDER"),
        "handle_time": ("CONTACT_DURATION", "0:01:00"),
        "work_time": ("AFTER_CONTACT_WORK_TIME", "0:00:15"),
        "first_contact_resolution": ("FIRST_CONTACT_SOLVE", "TRUE"),
        "query_status": ("INCIDENT_STATUS", "RESOLVED"),
        "solution_type": ("TYPE_OF_RESOLUTION", "SELF-HELP OPTION"),
        "customer_rating": ("SUPPORT_RATING", "3"),
    },
    "gamma": {
        "key": ("TICKET_IDENTIFIER", "90000"),
        "agent_id": ("AGENT_NAME", "STHOMPSON"),
        "interaction_date": ("DATE_OF_CALL", "01022026120000"),
        "support_area_id": ("SUPPORT_CATEGORY", "ACCOUNT MANAGEMENT"),
        "interaction_status": ("CALL_STATUS", "COMPLETED"),
        "interaction_type": ("CALL_TYPE", "CALL"),
        "customer_type_id": ("TYPE_OF_CUSTOMER", "NEW CUSTOMER"),
        "handle_time": ("DURATION", "60"),
        "work_time": ("WORK_TIME", "15"),
        "first_contact_resolution": ("RESOLVED_IN_FIRST_CONTACT", "1"),
        "query_status": ("TICKET_STATUS", "RESOLVED"),
        "solution_type": ("RESOLUTION_CATEGORY", "SELF-HELP OPTION"),
        "customer_rating": ("RATING", "NEUTRAL"),
    },
}
FOLLOWUPS = ("replay", "late_update", "deletion", "correction")
# Keep failing cases and the explicit refresh of existing keys out of mixed batches.
ISOLATED = ("load_reject_over_limit", "reject_table_spike", "steward_refresh", "erasure_resend")


def catalog(client):
    """Each case has one batch, or two batches submitted in separate client runs."""
    native = {name: field for name, (field, _) in BASE[client].items()}
    base = dict(BASE[client].values())
    if client == "beta":
        base["TIME_STAMP"] = "2026/01/02 12:00:00"

    def row(key, **changes):
        record = base | {native["key"]: key if client == "alpha" else str(key)}
        record.update((native[field], value) for field, value in changes.items())
        return record

    cases = {"valid": [[row(90000)]]}
    for i, name in enumerate((name for name in native if name != "key"), 1):
        record = row(90000 + i, **{name: None})
        if name == "agent_id" and client != "gamma":
            del record[native[name]]
        cases["incomplete_" + name] = [[record]]
    negative = {"alpha": -1, "beta": "-1:00:00", "gamma": "-1"}[client]
    bad = {"alpha": 12, "beta": "6", "gamma": "UNKNOWN"}[client]
    low, high = {"alpha": (1, 10), "beta": ("1", "5"), "gamma": ("WORST", "BEST")}[client]
    zero = {"alpha": 0, "beta": "0:00:00", "gamma": "0"}[client]
    older = {
        "alpha": "01/01/2026 12:00:00",
        "beta": "20260101120000",
        "gamma": "01012026120000",
    }[client]
    cases.update(
        {
            "reject_identity": [[row(-90013)]],
            "reject_negative_duration": [[row(90014, handle_time=negative)]],
            "reject_rating": [[row(90015, customer_rating=bad)]],
            "multi_flag": [
                [
                    row(
                        90016,
                        handle_time=negative,
                        customer_rating=bad,
                        solution_type=None,
                    )
                ]
            ],
            "report_transferred": [[row(90017, interaction_status="TRANSFERRED")]],
            "boundary_rating_min": [[row(90018, customer_rating=low)]],
            "boundary_rating_max": [[row(90019, customer_rating=high)]],
            "boundary_duration_zero": [[row(90020, handle_time=zero, work_time=zero)]],
            "duplicate_in_batch": [[row(90021), row(90021)]],
            "replay": [[row(90022)], [row(90022)]],
            "late_update": [[row(90023)], [row(90023, interaction_date=older)]],
            "deletion": [[row(90024)], [row(90026)]],
            "load_reject": [[row(90027, handle_time="abc"), row(90028)]],
            "load_reject_over_limit": [[row(90029, handle_time="abc")], [row(90029)]],
            "correction": [[row(90025, handle_time=negative)], [row(90025)]],
            "steward_refresh": [
                [
                    row(
                        key,
                        work_time={"alpha": 95, "beta": "0:00:35", "gamma": "35"}[client],
                    )
                    for key in (90000, 90025)
                ]
            ],
            "reject_table_spike": [[row(key, handle_time=negative) for key in range(90030, 90035)]],
            # Delivered, erased, then sent again: the resend must not be written anywhere erasure covers.
            "erasure_resend": [[row(90035)], [row(90035)]],
        }
    )
    return cases


def select(parser, client):
    cases = catalog(client)
    parser.add_argument(
        "--scenario",
        action="append",
        choices=[
            *cases,
            "all",
            *(name + ":2" for name in (*FOLLOWUPS, "load_reject_over_limit", "erasure_resend", "all")),
        ],
        help="Named source batch; :2 emits its later delivery",
    )
    args = parser.parse_args()
    if args.input is not None and args.scenario:
        parser.error("use either a record count or --scenario")
    for alone in ISOLATED:
        if (
            any(s.split(":")[0] == alone for s in args.scenario or [])
            and len(args.scenario) > 1
        ):
            parser.error(f"deliver {alone} in its own batch")
    records = []
    for selection in args.scenario or ():
        name, _, second = selection.partition(":")
        names = (
            [c for c in cases if c not in ISOLATED]
            if name == "all"
            else [name]
        )
        for case in names:
            batches = cases[case]
            if not second or len(batches) == 2:
                records.extend(batches[int(bool(second))])
    return args.input, records
