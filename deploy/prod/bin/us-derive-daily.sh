#!/usr/bin/env bash
# US 일일 scoring에 필요한 raw 뒤 derived snapshot만 갱신한다.
# 유니버스는 월간 판정이므로 여기서 rebuild하지 않는다.
set -euo pipefail

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$script_dir/lib/sdc-wrapper.sh"

# listing-snapshots-v2: 15:00 us-daily가 받은 nasdaqtrader 원문을 16:30 universe v2 증분 전에 굳힌다.
# v1 입력(listing-snapshots)은 일부러 넣지 않는다 — 4차 전진 등록 §9.
TABLES="${SDC_US_DERIVE_DAILY_TABLES:-prices-daily,corp-actions,volatility-daily,short-interest,short-volume,earnings-calendar,nasdaq-analyst-estimates,dolt-eps-estimates,dolt-sales-estimates,fundamentals,submissions,insider,filings-sub,midas,ftd,thirteenf,trading-calendar,listing-snapshots-v2}"
BUDGET_SECONDS="${SDC_US_DERIVE_DAILY_BUDGET_SECONDS:-7200}"

args=(us-derive run --tables "$TABLES" --budget-seconds "$BUDGET_SECONDS")
args+=("$@")


# 컨테이너를 호출 사용자(whi) uid:gid로 돌려 레이크 파일이 root 소유로 안 남게 한다.
# 쓸 수 없는 파일·디렉터리가 레이크에 남아 있으면(예전 root 실행) 컨테이너를 띄우기 전에
# 종료 코드 73으로 끝낸다. 탈출구: SDC_RUN_AS_ROOT=1. `--dry-run`은 검사하지 않는다.
sdc_prepare_us_run "raw derived output" "$@" || exit $?

# 기존 15시 US 수집과 같은 `us` lock을 쓴다. 일일 derive가 raw를 읽는 동안
# 다음 수집이 동시에 원천 파일을 바꾸지 않게 한다.
SDC_LOCK_WAIT_SECONDS="${SDC_LOCK_WAIT_SECONDS:-2400}"
sdc_run_daily_collector us "${args[@]}"
