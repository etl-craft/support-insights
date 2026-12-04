#!/bin/sh
set -eu
sh project/require-profile.sh
if [ "$ETL_CRAFT_PROFILE" != prod ]; then
  echo "ETL_CRAFT_PROFILE=$ETL_CRAFT_PROFILE: this bootstrap targets the existing PROD platform; provision the isolated namespace before applying a lower profile" >&2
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
printf 'ENGINE_PROD_SECRET=%s\n' "$(cat .state/engine-password)" > .state/engine.env
printf 'ETL_CRAFT_PROFILE=%s\n' "$ETL_CRAFT_PROFILE" >> .state/engine.env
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
for role in engine ui agent; do
  python3 infra/bootstrap/render-profile.py "$role" > ".state/$role.yml"
done
kubectl create configmap support-insights-environment --from-literal=ETL_CRAFT_PROFILE="$ETL_CRAFT_PROFILE" --dry-run=client -o yaml |
  kubectl apply -f -
kubectl create configmap etl-craft-config --from-file=engine.yml=.state/engine.yml --from-file=ui.yml=.state/ui.yml --from-file=agent.yml=.state/agent.yml --from-literal=api-url=https://traefik.kube-system.svc --dry-run=client -o yaml | kubectl apply -f -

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
python3 - <<'PYTHON'
from pathlib import Path
root=Path(".state")
engine="\n".join(line for line in (root/"engine.env").read_text().splitlines()
                 if not line.startswith("ETL_CRAFT_TOKEN="))
(root/"provider.env").write_text(engine+"\n"+(root/"source-reader.env").read_text())
(root/"provider.env").chmod(0o600)
PYTHON
kubectl create secret generic etl-craft-provider --from-file=provider.env=.state/provider.env --dry-run=client -o yaml | kubectl apply -f -
