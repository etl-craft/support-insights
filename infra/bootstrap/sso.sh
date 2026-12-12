#!/bin/sh
# Set up single sign-on for the demo: Dex as the OIDC issuer behind an HTTPS tunnel, etl-craft pointed at it.
#   sh infra/bootstrap/sso.sh https://<your-domain>.ngrok-free.dev
# Optional Google sign-in: put the OAuth client in .state/google-client-id.txt and .state/google-client-secret.txt
# first; its authorized redirect URI is <domain>/dex/callback. A local test user always exists so the
# device flow can be tried without Google; its password is written to .state/sso-test-password.
set -eu
mode=${1:-}
if [ "$mode" = --saved ]; then
  domain=$(tr -d "[:space:]" < .state/sso-domain.txt)
else
  domain=${1:-$(tr -d "[:space:]" < .state/sso-domain.txt 2>/dev/null || true)}
fi
umask 077
mkdir -p .state
connector=project/craft-connector.yml
if [ "$mode" = --saved ]; then
  connector=.state/sso-connector.yml
fi
[ -n "$domain" ] || { echo "usage: sso.sh https://<domain> (or write it to .state/sso-domain.txt)" >&2; exit 2; }
domain=${domain%/}
python3 - "$domain" <<'PY_DOMAIN'
from urllib.parse import urlsplit
import sys
url = urlsplit(sys.argv[1])
if url.scheme != "https" or not url.hostname or url.path not in ("", "/") or url.username or url.password or url.query or url.fragment:
    raise SystemExit("SSO domain must be an HTTPS origin without credentials, query or fragment")
PY_DOMAIN
uv run --no-project --quiet --with pyyaml python - "$domain" "$connector" <<'PY_CONNECTOR'
from pathlib import Path
import sys
import yaml

path = Path("project/craft-connector.yml")
domain, output = sys.argv[1:]
connector = yaml.safe_load(path.read_text())
expected = {
    "Auth": {
        "Oidc_issuer": domain + "/dex",
        "Oidc_client_id": "etl-craft",
        "Oidc_bind_by_email": True,
        "Browser_state_secret": "BROWSER_STATE_SECRET",
    },
    "Docs_site": {"External_url": domain},
}
for section, settings in expected.items():
    for key, value in settings.items():
        settings_in_file = connector.setdefault(section, {})
        if output != str(path):
            settings_in_file.setdefault(key, value)
        if settings_in_file.get(key) != value:
            raise SystemExit(f"{path}: expected {section}.{key}={value!r}; edit the shared connector before enabling SSO")
if output != str(path):
    auth = connector.pop("Auth")
    ordered = {}
    for section, settings in connector.items():
        ordered[section] = settings
        if section == "Docs_site":
            ordered["Auth"] = auth
    Path(output).write_text(yaml.safe_dump(ordered, sort_keys=False))
PY_CONNECTOR
mkdir -p .state
chmod 700 .state
umask 077
printf '%s\n' "$domain" > .state/sso-domain.txt
[ -f .state/sso-test-password ] || { head -c 18 /dev/urandom | base64 | tr -d '/+=' > .state/sso-test-password; }
hash=$(uv run --quiet --with bcrypt python -c \
  'import bcrypt,sys;print(bcrypt.hashpw(open(".state/sso-test-password","rb").read().strip(),bcrypt.gensalt(10)).decode())')
google_id=$(tr -d "[:space:]" < .state/google-client-id.txt 2>/dev/null || true)
google_secret=$(tr -d "[:space:]" < .state/google-client-secret.txt 2>/dev/null || true)
connectors=""
if [ -n "$google_id" ] && [ -n "$google_secret" ]; then
  connectors="connectors:
- type: google
  id: google
  name: Google
  config:
    clientID: \$GOOGLE_CLIENT_ID
    clientSecret: \$GOOGLE_CLIENT_SECRET
    redirectURI: $domain/dex/callback"
fi
cat > .state/dex.yaml <<YAML
issuer: $domain/dex
storage:
  type: sqlite3
  config:
    file: /data/dex.db
web:
  http: 0.0.0.0:5556
oauth2:
  skipApprovalScreen: true
  grantTypes:
  - authorization_code
  - refresh_token
  - urn:ietf:params:oauth:grant-type:device_code
staticClients:
- id: etl-craft
  name: etl-craft
  public: true
  redirectURIs:
  - /device/callback
  - $domain/ui/signin/callback
enablePasswordDB: true
staticPasswords:
- email: sso-test@example.test
  username: sso-test
  userID: 00000000-0000-4000-8000-000000000001
  hash: "$hash"
$connectors
YAML
kubectl create configmap dex-config --from-file=config.yaml=.state/dex.yaml --dry-run=client -o yaml | kubectl apply -f -
kubectl create secret generic dex-secrets \
  --from-literal=GOOGLE_CLIENT_ID="${google_id:-unset}" --from-literal=GOOGLE_CLIENT_SECRET="${google_secret:-unset}" \
  --dry-run=client -o yaml | kubectl apply -f -
uv run --no-project --quiet --with pyyaml python - "$domain" <<'PY_INGRESS'
from pathlib import Path
from urllib.parse import urlsplit
import sys, yaml
url = urlsplit(sys.argv[1])
paths = [{"path": path, "pathType": "Prefix", "backend": {"service": {"name": service, "port": {"number": port}}}}
         for path, service, port in (("/dex", "dex", 5556), ("/", "etl-craft-ui", 8730))]
ingress = {"apiVersion": "networking.k8s.io/v1", "kind": "Ingress", "metadata": {"name": "support-insights-sso"},
           "spec": {"ingressClassName": "traefik", "rules": [{"host": url.hostname, "http": {"paths": paths}}]}}
Path(".state/sso-ingress.yml").write_text(yaml.safe_dump(ingress, sort_keys=False))
users = Path(".env.demo-users")
lines = users.read_text().splitlines() if users.exists() else []
lines = [line for line in lines if not line.startswith(("SSO_TEST_USERNAME=", "SSO_TEST_PASSWORD="))]
lines += ["SSO_TEST_USERNAME=sso-test@example.test", "SSO_TEST_PASSWORD=" + Path(".state/sso-test-password").read_text().strip()]
users.write_text("\n".join(lines) + "\n")
users.chmod(0o600)
PY_INGRESS
kubectl apply -f .state/sso-ingress.yml
kubectl apply -f infra/kubernetes/dex.yml
kubectl rollout restart deployment/dex
# The team configures the registered issuer and public origin in its shared connector.
python3 - <<'PY_SECRET'
import secrets
from pathlib import Path

key_file = Path(".state/browser-state-secret")
if not key_file.exists():
    key_file.write_text(secrets.token_urlsafe(48))
key_file.chmod(0o600)
if len(key_file.read_text().strip().encode()) < 32:
    raise SystemExit(".state/browser-state-secret must contain at least 32 bytes; replace it with a random secret")
PY_SECRET
kubectl create secret generic etl-craft-browser-state \
  --from-file=BROWSER_STATE_SECRET=.state/browser-state-secret \
  --dry-run=client -o yaml | kubectl apply -f -
python3 - "$connector" <<'PY_CONFIGMAP' | kubectl patch configmap etl-craft-config --type merge --patch-file /dev/stdin
import json
import sys
from pathlib import Path

print(json.dumps({"data": {"craft-connector.yml": Path(sys.argv[1]).read_text()}}))
PY_CONFIGMAP
roles=$(kubectl get deployments etl-craft-controller etl-craft-ui --ignore-not-found -o name)
if [ -n "$roles" ]; then
  kubectl rollout restart $roles
fi
kubectl rollout status deployment/dex --timeout=180s
if [ "$mode" = --saved ]; then
  if ! curl -fsS --max-time 10 "$domain/dex/.well-known/openid-configuration" 2>/dev/null |
    jq -e --arg issuer "$domain/dex" '.issuer == $issuer' >/dev/null; then
    if ! systemctl --user is-active --quiet support-insights-sso; then
      systemd-run --user --quiet --unit=support-insights-sso --property=Restart=on-failure \
        "$(command -v ngrok)" http --url="$domain" 8080
    fi
  fi
  timeout 45 sh -c '
    until curl -fsS --max-time 5 "$1/dex/.well-known/openid-configuration" 2>/dev/null |
      jq -e --arg issuer "$1/dex" ".issuer == \$issuer" >/dev/null 2>&1; do sleep 2; done
  ' _ "$domain" || { echo 'Saved SSO issuer is unreachable; inspect the support-insights-sso user service' >&2; exit 1; }
  echo "Dex discovery verified at the saved HTTPS origin"
else
  echo "Dex is running. Serve it at $domain with:"
  echo "  ngrok http --url=$domain 8080"
fi
