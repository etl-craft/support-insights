#!/bin/sh
# Guard every application role before it reads credentials or connects.
set -eu
case "${ETL_CRAFT_PROFILE-}" in
  dev|sit|uat|prod) ;;
  *)
    printf 'ETL_CRAFT_PROFILE=%s; expected one of dev, sit, uat, prod. Set ETL_CRAFT_PROFILE for this environment.\n' "${ETL_CRAFT_PROFILE-<unset>}" >&2
    exit 3
    ;;
esac
if [ "$#" -gt 0 ]; then
  exec "$@"
fi
