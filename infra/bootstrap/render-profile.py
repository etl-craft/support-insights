"""Render the package's flat store selectors for the chosen environment."""

import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def main():
    guard = subprocess.run(["sh", str(ROOT / "project/require-profile.sh")], check=False)
    if guard.returncode:
        raise SystemExit(guard.returncode)
    profile = os.environ["ETL_CRAFT_PROFILE"]
    if sys.argv[1:] == ["--alert-recipient"]:
        print("on-call@example.test" if profile == "prod" else "dev-team@example.test")
        return
    arguments = sys.argv[1:]
    if arguments not in ([], ["engine"], ["ui"], ["agent"]):
        raise SystemExit("usage: render-profile.py [engine|ui|agent|--alert-recipient]")
    text = (ROOT / "project/craft-connector.yml").read_text()
    suffix = "" if profile == "prod" else f"-{profile}"
    # Render only the flat location/profile pair, keeping the connector's comments.
    text, stores = re.subn(
        r"(?m)(^  Store: s3://(?:bundles|logs)/support-insights)(  # value\n  Profile: )lake-prod",
        rf"\g<1>{suffix}\g<2>lake-{profile}",
        text,
    )
    if stores != 2:
        raise SystemExit("expected exactly two flat store selectors in project/craft-connector.yml")
    if arguments == ["agent"]:
        sections = re.split(r"(?m)(?=^[A-Z][a-z_]*:$)", text)
        text = "".join(
            "Orchestration:\n  Project: support_insights  # value\n"
            if section.startswith("Orchestration:")
            else section
            for section in sections
            if section.startswith(("Secrets:", "Orchestration:", "Deployment:", "Warehouse:"))
        )
    if arguments in (["engine"], ["ui"]):
        text = text.replace(
            "  Source_type: ENVIRONMENT  # value",
            "  Source_type: FILE  # value\n  Path: /secrets/provider.env  # value",
        )
        text = text.replace(
            "Orchestration:\n",
            "Orchestration:\n  Allowed_auto_restarts: NONE  # value\n",
        )
    if arguments == ["ui"]:
        text = text.replace(
            "    Jdbc_url: jdbc:postgresql://engine-rw.",
            "    Jdbc_url: jdbc:postgresql://engine-ui.",
        )
    print(text, end="")


if __name__ == "__main__":
    main()
