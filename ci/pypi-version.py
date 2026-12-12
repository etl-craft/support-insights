"""Resolve the newest usable PyPI version, preferring the stable channel once it exists."""

import json
from urllib.request import urlopen

from packaging.version import Version


def newest(files):
    versions = {
        Version(version)
        for version, artifacts in files.items()
        if any(not artifact.get("yanked", False) for artifact in artifacts)
    }
    stable = {version for version in versions if not (version.is_prerelease or version.is_devrelease)}
    if not versions:
        raise SystemExit("PyPI has no usable etl-craft release")
    return str(max(stable or versions))


if __name__ == "__main__":
    with urlopen("https://pypi.org/pypi/etl-craft/json", timeout=30) as response:
        print(newest(json.load(response)["releases"]))
