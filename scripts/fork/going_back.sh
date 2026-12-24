#!/usr/bin/env bash
# Temporary: what happens when the former version starts again on the data of the new one.
# usage: going_back.sh <profile>; needs base-binaries.tar.zst and fv-binaries.tar.zst in RUNNER_TEMP
set -uo pipefail
P=$1; T=$RUNNER_TEMP; V=scripts/selective_barriers/ci_validate.sh
export RESTART_TIMEOUT=300 UPSTREAM_CHANGES=0
RES=$OUT/going-back-results.txt; : >"$RES"
use() {
  ./risedev k >/dev/null 2>&1 || true
  if [[ $1 == base ]]; then
    git checkout --force --detach "$UPGRADE_BASE" 2>&1 | tail -1
    rm -rf scripts/selective_barriers; cp -r "$T/selective_barriers" scripts/selective_barriers
    mkdir -p .github; cp -rn "$T/actions" .github/
    $V unpack "$T/base-binaries.tar.zst"
  else
    git checkout --force --detach "$GITHUB_SHA" 2>&1 | tail -1
    $V unpack "$T/fv-binaries.tar.zst"
  fi
  cp "$T/selective_barriers/risedev-profiles.yml" risedev-profiles.user.yml
}
run() { # run <stage> <args of ci_validate.sh>
  local stage=$1 rc; shift
  echo "##### $stage: $*"
  $V "$@"; rc=$?
  echo "$stage | $* | $([[ $rc == 0 ]] && echo ok || echo "FAILED ($rc)")" >>"$RES"
  if [[ $1 == restart || $1 == matrix-after || $1 == upgrade-views ]]; then
    mkdir -p "$OUT/gb-logs-$stage"; cp .risingwave/log/*.log "$OUT/gb-logs-$stage/" 2>/dev/null
    if grep -a -l 'panicked at' .risingwave/log/*.log >/dev/null 2>&1; then
      echo "$stage | $* | PANIC $(grep -a -h -A1 'panicked at' .risingwave/log/*.log | head -2 | tr '\n' ' ' | cut -c1-300)" >>"$RES"
    fi
    if [[ $rc != 0 ]]; then grep -a -h ' ERROR \| WARN ' .risingwave/log/{meta,compute,frontend}*.log | grep -v 'slow' | cut -c1-500 | sort -t' ' -k2 | awk '{k=substr($0,30,140)} !s[k]++' | head -40; fi
  fi
  return $rc
}
checks() { # checks <stage> <row id>
  run "$1" upgrade-views check
  [[ -n "${2:-}" ]] && run "$1" matrix-after "$P" "$2"
}

# 1. The state left by the upgrade test: views altered in place.
use new
if run altered-new restart "$P"; then
  run altered-new upgrade-views dump "$OUT/altered.json"
  use base
  if run altered-back restart "$P"; then
    run altered-back upgrade-views compare "$OUT/altered.json"
    checks altered-back 9100
  fi
  use new
  run altered-again restart "$P" && checks altered-again 9200
fi

# 2. An upgrade without any alteration.
use base
UPGRADE_VIEWS=1 $V matrix "$P" | grep -v '^\[OK\]'
use new
if UPSTREAM_CHANGES=1 run plain-new restart "$P"; then
  checks plain-new 9000
  run plain-new upgrade-views dump "$OUT/plain.json"
  use base
  if run plain-back restart "$P"; then
    run plain-back upgrade-views compare "$OUT/plain.json"
    checks plain-back 9100
  fi
  use new
  run plain-again restart "$P" && checks plain-again 9200 && run plain-again upgrade-views alter
fi

# 3. An alteration interrupted in the middle of its switch-over.
for v in before-switch switched-same-output switched-widened; do
  use base; $V fresh "$P" && $V upgrade-views create | grep -v '^\[OK\]'
  use new
  run "unfinished-$v" restart "$P" || continue
  run "unfinished-$v" upgrade-views unfinished "$v"
  use base
  run "unfinished-$v-back" restart "$P" && checks "unfinished-$v-back"
  use new
  run "unfinished-$v-again" restart "$P" && checks "unfinished-$v-again"
done
./risedev k >/dev/null 2>&1
echo; echo "===== RESULTS"; cat "$RES"
