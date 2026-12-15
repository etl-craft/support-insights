#!/bin/sh
# Gamma-at-PRS drill: kill Trino once a Gamma run's PRS starts; restore it once that run ends.
set -u
q() { kubectl exec engine-1 -c postgres -- psql -d etl_craft -At -F '|' -c "SET search_path=etl_craft; SET default_transaction_read_only=on;" -c "$1" 2>/dev/null | tail -n +3; }
log() { echo "$(date -u +%H:%M:%S) $*"; }
PRS="SELECT tr.PIPELINE_RUN_ID FROM AUD_TASK_RUN_LOG tr JOIN CFG_TASKS t USING (TASK_ID) JOIN CFG_PIPELINES p USING (PIPELINE_ID) JOIN AUD_PIPELINES_RUN_LOG r ON r.PIPELINE_RUN_ID=tr.PIPELINE_RUN_ID WHERE p.PIPELINE_CODE='SI_CLIENT_GAMMA' AND t.TASK_CODE='gamma_lnd_to_prs' AND tr.STATUS='IN-PROGRESS' AND r.STATUS='IN-PROGRESS' ORDER BY 1 DESC LIMIT 1"
log "waiting for a Gamma PRS task to start"
run=""
for i in $(seq 1 900); do run=$(q "$PRS"); [ -n "$run" ] && break; sleep 2; done
[ -n "$run" ] || { log "no Gamma PRS started in 30 min"; exit 1; }
log "run $run PRS started; killing Trino"
kubectl scale deploy/trino --replicas=0 >/dev/null
kubectl delete pod -l app=trino --grace-period=0 --force >/dev/null 2>&1
log "held at kill:"; q "SELECT KIND, count(*) FROM AUD_HELD_POSITIONS WHERE PIPELINE_RUN_ID=$run GROUP BY 1"
status=""
for i in $(seq 1 120); do status=$(q "SELECT STATUS FROM AUD_PIPELINES_RUN_LOG WHERE PIPELINE_RUN_ID=$run"); [ "$status" != IN-PROGRESS ] && [ "$status" != QUEUED ] && break; sleep 10; done
log "run $run ended $status; restoring Trino"
kubectl scale deploy/trino --replicas=1 >/dev/null; kubectl rollout status deploy/trino --timeout=300s >/dev/null && log "Trino back"
for i in $(seq 1 30); do kubectl exec deploy/trino -- trino --execute "select 1" >/dev/null 2>&1 && break; sleep 10; done
log "Trino answers queries"
echo "$run" > "$(dirname "$0")/failed-run"
log "waiting for a later Gamma run to end SUCCESS"
for i in $(seq 1 180); do nxt=$(q "SELECT r.PIPELINE_RUN_ID FROM AUD_PIPELINES_RUN_LOG r JOIN CFG_PIPELINES p USING (PIPELINE_ID) WHERE p.PIPELINE_CODE='SI_CLIENT_GAMMA' AND r.PIPELINE_RUN_ID>$run AND r.STATUS='SUCCESS' ORDER BY 1 LIMIT 1"); [ -n "$nxt" ] && break; sleep 10; done
log "next successful Gamma run: ${nxt:-none}"
