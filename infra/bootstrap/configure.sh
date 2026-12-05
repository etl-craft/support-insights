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

# Provision a separate Gamma read identity without passing its values in kubectl arguments.
if [ ! -s .state/gamma-reader-user ]; then
  printf 'si-gamma-read-%s\n' "$(openssl rand -hex 8)" > .state/gamma-reader-user
fi
[ -s .state/gamma-reader-password ] || openssl rand -hex 32 > .state/gamma-reader-password
if ! cat .state/gamma-reader-user .state/gamma-reader-password | kubectl exec -i deploy/minio-gamma -- sh -ec '
  read -r username
  read -r password
  mc alias set gamma http://localhost:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD"
  printf "%s\n" "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\",\"Action\":[\"s3:GetObject\"],\"Resource\":[\"arn:aws:s3:::gamma/*\"]}]}" |
    mc admin policy create gamma "$username" /dev/stdin
  mc admin user add gamma "$username" "$password"
  mc admin policy attach gamma "$username" --user "$username"
' > .state/gamma-reader-bootstrap.log 2>&1; then
  echo "Gamma source: could not provision the read-only identity. Inspect the private bootstrap log" >&2
  exit 1
fi

# Give Alpha ingestion its own reader instead of mounting the generator's writer.
if [ ! -s .state/alpha-reader-user ]; then
  printf 'si-alpha-read-%s\n' "$(openssl rand -hex 8)" > .state/alpha-reader-user
fi
[ -s .state/alpha-reader-password ] || openssl rand -hex 32 > .state/alpha-reader-password
if ! cat .state/alpha-reader-user .state/alpha-reader-password | kubectl exec -i deploy/mongodb -- sh -ec '
  read -r ALPHA_READER_USER
  read -r ALPHA_READER_PASSWORD
  export ALPHA_READER_USER ALPHA_READER_PASSWORD
  mongosh --quiet --nodb --eval "
    const admin = new Mongo(\"mongodb://localhost:27017\").getDB(\"admin\");
    admin.auth(process.env.MONGO_INITDB_ROOT_USERNAME, process.env.MONGO_INITDB_ROOT_PASSWORD);
    const user = process.env.ALPHA_READER_USER;
    const details = {
      pwd: process.env.ALPHA_READER_PASSWORD,
      roles: [{role: \"read\", db: \"support_insights\"}]
    };
    if (admin.getUser(user)) {
      admin.updateUser(user, details);
    } else {
      admin.createUser({user, ...details});
    }
  "
' > .state/alpha-reader-bootstrap.log 2>&1; then
  echo "Alpha source: could not provision the read-only identity. Inspect the private bootstrap log" >&2
  exit 1
fi

{
  printf 'MONGO_USER=%s\n' "$(cat .state/alpha-reader-user)"
  printf 'MONGO_PASSWORD=%s\n' "$(cat .state/alpha-reader-password)"
  printf 'GAMMA_SOURCE_USER=%s\n' "$(cat .state/gamma-reader-user)"
  printf 'GAMMA_SOURCE_PASSWORD=%s\n' "$(cat .state/gamma-reader-password)"
} > .state/source-reader.env
kubectl create secret generic etl-craft-source-credentials --from-env-file=.state/source-reader.env \
  --dry-run=client -o yaml | kubectl apply -f -
