#!/usr/bin/env bash
# Activate a prebuilt release on the crawler ECS. Keep the previous release and SQL backup for rollback.
set -euo pipefail
umask 077
root=${MEDIACRAWLER_ROOT:-/home/brand/birdie-return-home-crawler}
export MEDIACRAWLER_RELEASE=${1:?Supply a release tag}
[[ $MEDIACRAWLER_RELEASE =~ ^[a-zA-Z0-9._-]+$ ]]
dir=$root/releases/$MEDIACRAWLER_RELEASE
previous=$(readlink -f "$root/current")
export MEDIACRAWLER_STATE_DIR=$root/shared
[[ $dir == "$root/releases/"* && $MEDIACRAWLER_RELEASE != . && $MEDIACRAWLER_RELEASE != .. ]]
cd "$dir"
exec 8>"$root/deploy.lock"
flock -n 8
compose=(docker compose -p birdie-return-home-crawler -f "$dir/source/deploy/ecs/docker-compose.yml")
old=(docker compose -p birdie-return-home-crawler -f "$previous/source/deploy/ecs/docker-compose.yml")
[[ $dir != "$previous" && -f $dir/image-id.txt ]]
[[ $(docker image inspect -f '{{.Id}}' "birdie-return-home-crawler:$MEDIACRAWLER_RELEASE") == "$(cat image-id.txt)" ]]
# The frontend is built in Docker. Validate the exact shipped assets before stopping services.
if [[ ! -f $dir/source/api/webui/index.html ]]; then
  ui_container=$(docker create "$(cat image-id.txt)")
  trap 'docker rm "$ui_container" >/dev/null' EXIT
  ui_tmp=$(mktemp -d "$dir/webui.XXXXXXXX")
  docker cp "$ui_container:/app/api/webui/." "$ui_tmp/"
  test -s "$ui_tmp/index.html"
  docker rm "$ui_container" >/dev/null
  trap - EXIT
  mkdir -p "$dir/source/api"
  if [[ -d $dir/source/api/webui ]]; then
    mv "$dir/source/api/webui" "$dir/webui.incomplete"
  fi
  mv "$ui_tmp" "$dir/source/api/webui"
fi
test -s "$root/shared/douyin-pc/device.key"
staging=${MEDIACRAWLER_STAGING_DIR:-/srv/birdieminio/birdie-crawler-staging}
if [[ ! -d $staging || ! -w $staging || -L $staging || $(stat -c %d "$staging") == $(stat -c %d /) ]]; then
  echo 'Media staging requires a writable directory on the mounted data disk.' >&2
  exit 1
fi
# Validate file contents inside the final image, including the generated entry page.
docker run --rm -i --network none --workdir /app "birdie-return-home-crawler:$MEDIACRAWLER_RELEASE" sh -c 'sha256sum --quiet -c -' < "$dir/source/sources.sha256"
oldcompose(){ MEDIACRAWLER_RELEASE=$(basename "$previous") "${old[@]}" "$@"; }
fallback=$previous
if [[ -n ${MEDIACRAWLER_ROLLBACK_RELEASE:-} ]]; then
  [[ $MEDIACRAWLER_ROLLBACK_RELEASE =~ ^[a-zA-Z0-9][a-zA-Z0-9._-]*$ ]]
  fallback=$root/releases/$MEDIACRAWLER_ROLLBACK_RELEASE
  [[ $(docker image inspect -f '{{.Id}}' "birdie-return-home-crawler:$MEDIACRAWLER_ROLLBACK_RELEASE") == "$(cat "$fallback/image-id.txt")" ]]
  docker run --rm -i --network none --workdir /app "birdie-return-home-crawler:$MEDIACRAWLER_ROLLBACK_RELEASE" sh -c 'sha256sum --quiet -c -' < "$fallback/source/sources.sha256"
fi
printf '%s\n' "$fallback" > rollback-release.txt
# Prevent changing versions in the middle of a user run.
python3 - <<'PY'
import json, urllib.request, urllib.error
base='http://127.0.0.1:8790/api/'
def get(path):return json.load(urllib.request.urlopen(base+path,timeout=4))
assert get('crawler/status')['status'] in ('idle','error'), 'active legacy crawler'
assert not get('workers/workbuddy-pc/status')['current'], 'active Workbuddy import'
try:
 for status in ('queued','running','pausing','stopping'):
  assert not get('tasks?limit=1&status='+status)['total'], 'active tasks'
 waiting=get('tasks?limit=200&status=awaiting_login')
 assert waiting['total'] <= 200, 'too many waiting tasks to verify'
 assert not any(s.get('worker_id') for t in waiting['items'] for s in t['shards']), 'active login sessions'
except urllib.error.HTTPError as e:
 if e.code!=404: raise
PY
printf '%s\n' "$previous" > previous-release.txt
if [[ ! -s $root/shared/sessions.env ]]; then
  (set -o noclobber; python3 -c 'import base64,secrets;print("MEDIACRAWLER_SESSION_KEY="+base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())' > "$root/shared/sessions.env")
fi
"${compose[@]}" config -q
mkdir -p "$root/backups"
raw_dir=$root/shared/data/raw_responses
raw_store=${MEDIACRAWLER_RAW_BACKUP_DIR:-$root/backups/raw-store}
raw_snapshot(){ python3 "$dir/source/deploy/ecs/raw_backup.py" snapshot "$raw_dir" "$raw_store" "$@"; }
if [[ -d $raw_dir ]]; then
  raw_snapshot > raw-precopy.txt
elif [[ -f $raw_store/latest ]]; then
  echo 'Previous raw response directory missing' >&2
  exit 1
fi
rollback(){
  printf 'Release failed; restoring %s\n' "$(basename "$fallback")" >&2
  "${compose[@]}" stop >/dev/null || true
  if [[ -s "$dir/profile-backup.txt" ]]; then
    # Keep upgraded profiles for diagnosis and restore the matching pre-upgrade snapshot.
    saved_profile=$(cat "$dir/profile-backup.txt")
    [[ $saved_profile == "$root/backups/"* && -f $saved_profile ]]
    sha256sum -c "$saved_profile.sha256"
    mv "$root/shared/browser_data" "$root/shared/browser_data.failed-${MEDIACRAWLER_RELEASE}-$(date -u +%s)"
    mkdir -p "$root/shared/browser_data"
    tar -C "$root/shared/browser_data" -xzf "$saved_profile"
  fi
  if MEDIACRAWLER_RELEASE=$(basename "$fallback") docker compose -p birdie-return-home-crawler -f "$fallback/source/deploy/ecs/docker-compose.yml" up -d --no-build --wait --wait-timeout 120; then
    ln -s "$fallback" "$dir/rollback.next" && mv -Tf "$dir/rollback.next" "$root/current"
  fi
}
trap rollback ERR
oldcompose stop
# Preserve resumable transfers during the first switch to the data disk.
old_staging=$root/shared/workbuddy-pc/staging
if [[ -d $old_staging && ! -e $staging/.migrated ]]; then
  for part in "$old_staging"/*.part; do
    [[ -f $part && ! -L $part ]] || continue
    cp -n -- "$part" "$staging/"
    cmp "$part" "$staging/$(basename "$part")"
  done
  touch "$staging/.migrated"
fi
profile_backup=$root/backups/browser_profiles_${MEDIACRAWLER_RELEASE}_$(date -u +%Y%m%dT%H%M%SZ).tar.gz
tar -C "$root/shared/browser_data" -czf "$profile_backup" .
gzip -t "$profile_backup"
sha256sum "$profile_backup" > "$profile_backup.sha256"
sha256sum -c "$profile_backup.sha256"
printf '%s\n' "$profile_backup" > profile-backup.txt
docker image inspect -f '{{.Id}}' "birdie-return-home-crawler:$(basename "$previous")" > rollback-image-id.txt
docker tag "$(cat rollback-image-id.txt)" "birdie-return-home-crawler:rollback-${MEDIACRAWLER_RELEASE}"
backup=$root/backups/media_crawler_${MEDIACRAWLER_RELEASE}_$(date -u +%Y%m%dT%H%M%SZ).sql.gz
docker exec birdie-mysql sh -c 'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; exec mysqldump --default-character-set=utf8mb4 --set-gtid-purged=OFF --single-transaction --no-tablespaces --routines --triggers -uroot media_crawler' | gzip > "$backup"
gzip -t "$backup"
sha256sum "$backup" > "$backup.sha256"
sha256sum -c "$backup.sha256"
printf '%s\n' "$backup" > database-backup.txt
# MySQL database grants are patterns. Use the same literal underscore scope as the existing ECS grant.
app_account="'mediacrawler'@'172.18.0.0/16'"
scoped_db='`media\_crawler`.*'
admin_sql(){ docker exec birdie-mysql sh -c 'export MYSQL_PWD="$MYSQL_ROOT_PASSWORD"; exec mysql -uroot --batch --skip-column-names -e "$1"' sh "$1"; }
raw_table=$(admin_sql "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='media_crawler' AND table_name='crawler_raw_responses'")
if [[ -d $raw_dir || -s raw-precopy.txt ]]; then
  if [[ $raw_table == 1 ]]; then
    admin_sql 'SELECT archive_path FROM media_crawler.crawler_raw_responses' | raw_snapshot --index-stdin --checkpoint "$backup" --checkpoint "$profile_backup" > raw-backup.txt
  else
    raw_snapshot --checkpoint "$backup" --checkpoint "$profile_backup" > raw-backup.txt
  fi
elif [[ $raw_table == 1 ]]; then
  raw_count=$(admin_sql 'SELECT COUNT(*) FROM media_crawler.crawler_raw_responses')
  [[ $raw_count == 0 ]]
fi
revision=$("${compose[@]}" run --no-deps --rm -T api python -m database.migrate --check)
if [[ $revision == pending ]]; then
  granted=false
  altered=false
  revoke_temp(){
    if [[ $granted == true ]]; then
      admin_sql "REVOKE REFERENCES ON $scoped_db FROM $app_account" || return 1
      granted=false
    fi
    if [[ $altered == true ]]; then
      admin_sql "REVOKE ALTER ON $scoped_db FROM $app_account" || return 1
      altered=false
    fi
  }
  trap revoke_temp EXIT
  # Preserve a pre-existing database-scoped REFERENCES grant.
  if ! admin_sql "SELECT References_priv FROM mysql.db WHERE User='mediacrawler' AND Host='172.18.0.0/16' AND REPLACE(Db, CHAR(92), '')='media_crawler'" | grep -qx Y; then
    admin_sql "GRANT REFERENCES ON $scoped_db TO $app_account"
    granted=true
  fi
  if ! admin_sql "SELECT Alter_priv FROM mysql.db WHERE User='mediacrawler' AND Host='172.18.0.0/16' AND REPLACE(Db, CHAR(92), '')='media_crawler'" | grep -qx Y; then
    admin_sql "GRANT ALTER ON $scoped_db TO $app_account"
    altered=true
  fi
  "${compose[@]}" run --no-deps --rm -T api python -m database.migrate
  revoke_temp
  trap - EXIT
elif [[ $revision != current ]]; then
  echo 'Unexpected Alembic revision check output' >&2; false
fi
# Task deletion removes exclusively owned results and task metadata.
admin_sql "GRANT DELETE ON media_crawler.crawler_content_sources TO $app_account"
admin_sql "GRANT DELETE ON media_crawler.crawler_workbuddy_media TO $app_account"
for table in crawler_accounts crawler_sources crawler_tasks crawler_task_shards crawler_task_logs crawler_events crawler_proxy_leases crawler_artifact_cleanup crawler_checkpoints crawler_task_content_map crawler_task_comment_map crawler_query_hits crawler_content_changes crawler_account_switches crawler_task_runs crawler_media_jobs crawler_content_exclusions crawler_intake_reviews xhs_note xhs_note_comment douyin_aweme douyin_aweme_comment tieba_note tieba_comment weibo_note weibo_note_comment; do
  admin_sql "GRANT DELETE ON media_crawler.$table TO $app_account"
done
"${compose[@]}" up -d --no-build --wait --wait-timeout 120
curl -fsS http://127.0.0.1:8790/api/health | python3 -c 'import sys,json; h=json.load(sys.stdin);print(h);assert h["workers"]>=2 and h["schedulers"]>=1 and h["database"]=="mysql"'
curl -fsS 'http://127.0.0.1:8790/api/data/records?platform=xhs&limit=1' | python3 -c 'import sys,json; print("Queryable notes",json.load(sys.stdin)["total"])'
python3 source/deploy/ecs/verify_webui.py "$dir/source/api/webui" http://127.0.0.1:8790
if docker container inspect mediacrawler-nginx >/dev/null 2>&1; then
  python3 source/deploy/ecs/verify_webui.py "$dir/source/api/webui" "${MEDIACRAWLER_PUBLIC_URL:-http://10.101.2.39:8791}"
fi
ln -s "$dir" "$dir/current.next"
mv -Tf "$dir/current.next" "$root/current"
trap - ERR
python3 - <<'PY'
import json, os
from pathlib import Path
from datetime import datetime, timezone
def read(file): return Path(file).read_text().strip()
manifest = dict(release=os.environ['MEDIACRAWLER_RELEASE'], previous_release=read('previous-release.txt'),
                rollback_release=read('rollback-release.txt'), image_id=read('image-id.txt'), archive_sha256=read('archive.sha256').split()[0],
                database_backup=read('database-backup.txt'), profile_backup=read('profile-backup.txt'),
                raw_backup=read('raw-backup.txt') if Path('raw-backup.txt').exists() else None,
                activated_at=datetime.now(timezone.utc).isoformat())
Path('release-manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
PY
