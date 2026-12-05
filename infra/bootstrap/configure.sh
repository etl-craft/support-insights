#!/bin/sh
set -eu
if [ "${ETL_CRAFT_PROFILE:-}" != prod ]; then
  echo "ETL_CRAFT_PROFILE=${ETL_CRAFT_PROFILE:-<unset or empty>}: this bootstrap targets the existing PROD platform; provision the isolated namespace before applying a lower profile" >&2
  exit 3
fi
python3 - <<'PY_REQUIRE'
import os
for name in ("LAKE_PROD_ACCESS_KEY_ID", "LAKE_PROD_SECRET_ACCESS_KEY"):
    value = os.environ.get(name, "")
    if not value or "\n" in value or "\r" in value:
        raise SystemExit(f"{name}: expected a nonempty single-line credential; provision it before bootstrap")
PY_REQUIRE
# Run after CNPG has initialized its generated application Secret.
kubectl wait --for=condition=Ready cluster/engine --timeout=300s
mkdir -p .state
chmod 700 .state
umask 077
kubectl get secret engine-app -o jsonpath='{.data.password}' | base64 -d > .state/engine-password
printf 'ENGINE_PASSWORD=%s\n' "$(cat .state/engine-password)" > .state/engine.env
python3 - <<'PY_SECRETS' >> .state/engine.env
import os
for name in ("LAKE_PROD_ACCESS_KEY_ID", "LAKE_PROD_SECRET_ACCESS_KEY"):
    print(f"{name}={os.environ[name]}")
PY_SECRETS
[ -f .state/privacy-hmac ] || openssl rand -hex 32 > .state/privacy-hmac
printf 'PRIVACY_HMAC=%s\n' "$(cat .state/privacy-hmac)" >> .state/engine.env
if [ -s .state/host-token ]; then
  printf 'ETL_CRAFT_TOKEN=%s\n' "$(cat .state/host-token)" >> .state/engine.env
fi
kubectl create secret generic etl-craft-engine --from-env-file=.state/engine.env --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap support-insights-environment \
  --from-literal=ETL_CRAFT_PROFILE="$ETL_CRAFT_PROFILE" \
  --from-literal=ALLOWED_AUTO_RESTARTS="${ALLOWED_AUTO_RESTARTS:-SCHEDULE|ALWAYS}" --dry-run=client -o yaml | kubectl apply -f -
kubectl create configmap etl-craft-config \
  --from-file=craft-connector.yml=project/craft-connector.yml \
  --from-literal=engine-jdbc-url=jdbc:postgresql://engine-rw.default.svc.cluster.local:5432/etl_craft \
  --from-literal=ui-jdbc-url=jdbc:postgresql://engine-ui.default.svc.cluster.local:5432/etl_craft \
  --from-literal=api-url=https://traefik.kube-system.svc --dry-run=client -o yaml | kubectl apply -f -

python3 - <<'PYTHON'
import json
import os
import subprocess
from pathlib import Path
obj=json.loads(subprocess.check_output(["kubectl","get","deployment","generator","-o","json"]))
container=obj["spec"]["template"]["spec"]["containers"][0]
values={item["name"]:item["value"] for item in container["env"] if "value" in item}
path=Path(".state/source-reader.env")
path.write_text("".join(f"{name}={values[name]}\n" for name in
                       ("MONGO_USER","MONGO_PASSWORD","MINIO_USER","MINIO_PASSWORD")))
os.chmod(path,0o600)
PYTHON
kubectl create secret generic etl-craft-provider --from-env-file=.state/source-reader.env \
  --dry-run=client -o yaml | kubectl apply -f -
