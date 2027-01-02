#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

die() {
  echo "$*" >&2
  exit 1
}

inspect_history() {
  local file name
  last=0
  for file in "$dir"/*; do
    name=${file##*/}
    [[ -f "$file" && ! -L "$file" && -s "$file" && $name =~ ^([0-9]{5})_[a-z][a-z0-9_]*\.sql$ ]] || die "Invalid migration: $file"
    ((10#${BASH_REMATCH[1]} > last)) || die "Zero or duplicate migration version: $name"
    last=$((10#${BASH_REMATCH[1]}))
  done
}

snapshot() {
  local name=$1 source=internal/platform/$2 prerequisite=${3:-} existing installed=false
  [[ -s "$source" ]] || die "Missing snapshot: $source"
  for existing in "$dir"/*; do
    if [[ ${existing##*/} == ?????_"$prerequisite".sql ]]; then prerequisite=; fi
    if [[ ${existing##*/} == ?????_"$name".sql ]]; then
      [[ -z "$prerequisite" ]] || die "Missing earlier $prerequisite snapshot for $existing"
      cmp -s -- "$existing" "$source" || die "Conflicting snapshot: $existing. Keep released snapshots and append corrections separately."
      if $installed; then die "Duplicate snapshot: $existing"; fi
      installed=true
    elif cmp -s -- "$existing" "$source"; then
      die "Already present: $existing. Keep released snapshots and append corrections separately."
    elif [[ $? != 1 ]]; then
      die "Cannot compare snapshot: $existing"
    fi
  done
  if $installed; then return; fi
  names+=("$name")
  sources+=("$source")
}

add_snapshots() {
  local receipts=false sessions=false inbox=false river=false app=false mail=false sender=false subscriber=false mail_status=false exports=false webhooks=false resend_delivery=false
  local feature i target
  for feature in "$@"; do
    case "$feature" in
      receipts) receipts=true ;;
      sessions) sessions=true ;;
      inbox) inbox=true ;;
      jobs-worker) river=true ;;
      jobs-app)
        river=true
        app=true
        ;;
      mail-app)
        river=true
        app=true
        mail=true
        sender=true
        ;;
      mail-worker)
        river=true
        mail=true
        subscriber=true
        ;;
      mail-status)
        mail=true
        mail_status=true
        ;;
      mail-resend-delivery)
        river=true
        app=true
        mail=true
        sender=true
        webhooks=true
        resend_delivery=true
        ;;
      exports)
        river=true
        app=true
        exports=true
        ;;
      webhooks)
        river=true
        app=true
        webhooks=true
        ;;
      *) die "Unknown feature: $feature" ;;
    esac
  done
  names=()
  sources=()
  if $receipts; then snapshot receipts idempotency/schema.sql; fi
  if $sessions; then
    snapshot sessions identity/browser/schema.sql
    snapshot grant_sessions identity/browser/grant_app.sql sessions
  fi
  if $inbox; then snapshot inbox messaging/inbox/schema.sql; fi
  if $river; then snapshot river jobs/jobsmigrate/schema.sql; fi
  if $app; then snapshot enqueue_app jobs/jobsmigrate/enqueue_app.sql river; fi
  if $mail; then snapshot mail mail/mailenqueue/schema.sql; fi
  if $sender; then snapshot mail_app mail/mailenqueue/enqueue_app.sql mail; fi
  if $subscriber; then snapshot mail_worker mail/mailenqueue/enqueue_worker.sql mail; fi
  if $mail_status; then snapshot mail_status mail/mailstate/acceptance.sql mail; fi
  if $webhooks; then
    snapshot webhooks webhook/ingest/schema.sql enqueue_app
    snapshot webhook_redrive webhook/ingest/redrive.sql webhooks
  fi
  if $resend_delivery; then
    snapshot resend_delivery mail/resenddelivery/schema/schema.sql mail
    snapshot resend_delivery_status mail/resenddelivery/schema/status.sql resend_delivery
  fi
  if $exports; then snapshot exports exports/exportjob/schema.sql; fi
  ((${#names[@]} > 0)) || die "All requested snapshots are already present."
  ((last + ${#names[@]} <= 99999)) || die "Migration version exhausted"
  mkdir -p -- "$dir"
  set -C
  for i in "${!names[@]}"; do
    printf -v target '%s/%05d_%s.sql' "$dir" "$((last + i + 1))" "${names[i]}"
    cat "${sources[i]}" >"$target"
    echo "$target"
  done
  echo "Embed the directory, select the matching migration checks and inspect --plan before release."
}

lint_files() {
  local f
  in_tx=()
  no_tx=()
  while IFS= read -r -d '' f; do
    if [[ $f =~ /[0-9]{5}_ ]]; then
      goose -env=none -dir "$f" validate
    elif [[ $f != internal/platform/* && $f != */migrations/* ]]; then
      continue
    fi
    if grep -F -- '-- +goose NO TRANSACTION' "$f" >/dev/null; then
      no_tx+=("$f")
    elif [[ $? == 1 ]]; then
      in_tx+=("$f")
    else
      exit 1
    fi
  done
  if ((${#in_tx[@]} > 0)); then squawk check --include=require-table-schema "${in_tx[@]}"; fi
  if ((${#no_tx[@]} > 0)); then squawk check --include=require-table-schema --no-assume-in-transaction "${no_tx[@]}"; fi
}

shopt -s nullglob dotglob
case "${1:-}" in
  add)
    (($# >= 3)) || die "Usage: bash dev/migrations.sh add DIR FEATURE..."
    dir=${2%/}
    [[ -n $dir ]] || die "Invalid migration directory"
    shift 2
    inspect_history
    add_snapshots "$@"
    ;;
  check)
    (($# == 2)) || die "Usage: bash dev/migrations.sh check DIR"
    dir=${2%/}
    [[ -n $dir ]] || die "Invalid migration directory"
    inspect_history
    ((last)) || die "Empty migration history: $dir"
    printf '%s\0' "$dir"/* | lint_files
    ;;
  lint)
    shift
    (($#)) || die "Expected repository roots"
    find "$@" -name '.*' -prune -o -type f -name '*.sql' -print0 | lint_files
    ;;
  *)
    die "Usage: bash dev/migrations.sh add DIR {receipts|sessions|inbox|jobs-worker|jobs-app|mail-app|mail-worker|mail-status|mail-resend-delivery|webhooks|exports}... | check DIR"
    ;;
esac
