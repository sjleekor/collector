# SDC production deployment

이 디렉터리는 `sj2-server:/home/whi/apps/sdc`에 배포되는 SDC 운영 파일의 source of truth다.

- 마지막 확인: **2026-10-07 KST** (v0.16.0 · 이미지 Python 3.14)
- 확인한 원천: Cronicle API `GET /api/app/get_schedule/v1`, `GET /api/app/get_event/v1`, 원격 파일 `whi@sj2-server:/home/whi/apps/sdc/{compose.yaml,bin/}`
- Cronicle UI: `http://sj2-server:3012/#Schedule`
- 배포 경로: `whi@sj2-server:/home/whi/apps/sdc`
- 현재 compose image: **`ghcr.io/sjleekor/collector:v0.16.0`** (2026-10-07 07:03 KST 배포 · Python 3.14.8 런타임)
- 현재 상시 기동 서비스: `db`만 기동. `collector`는 Cronicle wrapper가 `docker compose run --rm collector ...`로 작업마다 실행한다.
- **2026-09-21에 `us-derive.sh`를 더했다.** raw→derived를 굳히는 자리가 없었다 — 아래 이벤트 표의 `sdc_daily_us_derive` 행. **`v0.15.1`로 릴리즈·배포·Cronicle 등록까지 끝냈다.** 첫 실행에서 `prices_daily`가 2026-09-09 → **2026-09-18**로 따라잡았다 (+87,693행).
- **2026-09-20부터 미국 수집도 여기서 돈다** (미국 계획 D18). 이벤트 `sdc_daily_us`, 래퍼 `bin/us-daily.sh`, 볼륨 `/home/whi/data/stock_data:/stock_data`.
  이미지에 **`dolt` 2.3.5**가 들어갔다 (1.32GB → 1.43GB) — 미국 가격·IV/HV 원천이다.
- **`us-nasdaq-analyst.sh`를 더했다 (2026-09-24, `v0.15.11`).** Nasdaq 애널리스트 추정치(`analyst/{symbol}/earnings-forecast`) 주 1회 전진 축적 — 아래 "`sdc_daily_us_nasdaq_analyst`" 절 참고. **같은 날 `v0.15.11` 배포 뒤 Cronicle에 등록했다.**
- **DoltHub 컨센서스 두 표를 derive에 더했다 (2026-12-24, `v0.18.6`).** `dolt_eps_estimates`·`dolt_sales_estimates`. raw(`raw/dolt/earnings`)는 2026-09-18부터 `us-daily.sh`가 매일 당기고 있어 **새 Cronicle 이벤트가 없다.** `us-derive-daily.sh` 기본 `--tables`에 들어가고, `us-derive.sh`(일 16:00)는 전체 표를 보므로 저절로 포함된다. 원천이 주 1회쯤 갱신돼 새 스냅샷도 그만큼만 생긴다(두 표 합쳐 약 100MB). PIT 축은 `date`가 아니라 `committed_at`이다.
- **`v0.16.0`으로 이미지 런타임을 Python 3.14로 올렸다 (2026-10-07).** 최종 단계가 `python:3.14-slim-trixie`(3.14.8)이고, `UV_PYTHON_DOWNLOADS=never`·`UV_PYTHON=/usr/local/bin/python3`로 이미지 안 Python만 쓴다. 이미지 안 uv는 0.6.14 → 0.12.23이다. sj2가 2026-10-06 밤 Ubuntu 26.04로 올라가 serving venv(3.14.8)와 맞췄다. `src/`와 `deploy/prod/bin/`은 `v0.15.23`과 같다. CI는 3.12와 3.14에서 돈다.

원격 `compose.yaml`과 `bin/*.sh` checksum은 현재 로컬 `deploy/prod`와 일치한다.

> 리팩터 메모(2026-07): sj2는 raw 수집 전용이다. `sdc_daily_common_build`,
> `sdc_daily_common_coverage`, `sdc_daily_common_readiness`, `sdc_daily_metrics_normalize`
> 이벤트는 P4에서 Cronicle에서 제거됐다. 파생 metric/common marts와 readiness는 compute
> 노드에서 `bin/parquet-compute-all.sh`로 실행한다.

## 배포 방법

운영 파일은 서버에서 직접 수정하지 않는다. 이 디렉터리를 수정한 뒤 아래 스크립트로 반영한다.

```bash
./deploy/deploy_to_sj2.sh
```

이 스크립트는 `deploy/prod/compose.yaml`과 `deploy/prod/bin/`을 `sj2-server:/home/whi/apps/sdc`로 `rsync --delete`한다.

> ### ⚠ 배포 전에 이미지 태그를 반드시 맞춘다
>
> **릴리즈 스크립트(`sdc-release`)는 원격 `compose.yaml`만 갱신하고 이 저장소의 파일은
> 건드리지 않았다.** 그래서 릴리즈를 할수록 둘이 벌어지고, **문서대로
> `deploy_to_sj2.sh`를 돌리면 prod가 조용히 롤백된다** — 에러도 안 난다.
>
> 실제로 v0.9.3 릴리즈 시점에 원격은 `v0.9.3`, 저장소는 `v0.8.16`이었다.
> **네 개 릴리즈만큼 뒤처져 있었고 아무것도 그 사실을 보고하지 않았다.**
>
> ```bash
> # 배포 전 확인 — 두 값이 같아야 한다
> grep 'image: ghcr' deploy/prod/compose.yaml
> ssh whi@sj2-server 'grep "image: ghcr" /home/whi/apps/sdc/compose.yaml'
> ```
>
> 로컬 스킬 스크립트에는 저장소 파일도 같이 갱신하도록 고쳐뒀지만, `.agents/`와
> `.claude/`가 `.gitignore`에 있어 **그 수정은 공유되지 않는다.**
> 다른 사람의 환경에서는 여전히 원격만 갱신되므로 위 확인을 거른 채 배포하면 안 된다.

## Cronicle event chain

2026-08-28 Cronicle API 기준 event는 19개다. 정기 event 16개와 수동 one-time event 3개가
있으며 모두 `enabled=1`, `plugin=shellplug`, `category=general`, `target=maingrp`,
`timezone=Asia/Seoul`, `max_children=1`, `multiplex=0`, `catch_up=0`이다. `chain_error`는
모두 비어 있으므로 실패 시 별도 실패 분기로 가지 않고 그 지점에서 chain이 멈춘다.

```mermaid
flowchart TD
  subgraph KRX["KRX daily chain (Mon-Fri 18:30)"]
    U["sdc_daily_fdr_universe<br/>universe-sync.sh<br/>FDR universe"]
    P["sdc_daily_pykrx_prices<br/>prices-backfill-incremental.sh<br/>PYKRX prices"]
    F["sdc_daily_krx_flows<br/>flows-sync.sh<br/>KRX flows"]
    KC["sdc_daily_krx_common<br/>common-sync-krx.sh<br/>KRX common features"]
    U --> P --> F --> KC
  end

  subgraph CommonSync["Common source sync (Mon-Fri 20:30)"]
    CFDR["sdc_daily_fdr_common<br/>common-sync-fdr.sh"]
    CFRED["sdc_daily_fred_common<br/>common-sync-fred.sh"]
    CECOSD["sdc_daily_ecos_common_daily<br/>common-sync-ecos-daily.sh"]
    CECOSM["sdc_daily_ecos_common_macro<br/>common-sync-ecos-macro.sh"]
    CECOSD --> CECOSM
  end

  subgraph OpenDART["OpenDART daily chain (Every day 04:00)"]
    DC["sdc_daily_opendart_corp<br/>dart-sync-corp.sh"]
    DF["sdc_daily_opendart_financials<br/>dart-sync-financials.sh"]
    DS["sdc_daily_opendart_share_info<br/>dart-sync-share-info.sh"]
    DX["sdc_daily_opendart_xbrl<br/>dart-sync-xbrl.sh"]
    DC --> DF --> DS --> DX
  end
```

시간대별로 보면 아래와 같다.

```text
04:00 daily     OpenDART Corp -> Financials -> Share Info -> XBRL
18:30 Mon-Fri  FDR Universe -> PYKRX Prices -> KRX Flows -> KRX Common
19:00 Mon-Fri  KIS Foreign Holding
20:00 Mon-Fri  KRX Open API Market Cap (최근 30일 gap scan, 원천 T+1)
20:30 Mon-Fri  FDR Common, FRED Common, ECOS Daily -> ECOS Macro
20:30 Monday    KIS Investor/Shorting
23:00 daily     Raw Freshness Gate
```

`common_build`/coverage/readiness와 `metrics_normalize`는 더 이상 sj2 compute 책임이 아니다. raw 미러/export 후 compute 노드에서 Parquet/DuckDB 게이트를 실행한다.

## Event 목록

| Event id | Trigger | Chain next | Wrapper | 설명 |
|---|---:|---|---|---|
| `sdc_daily_fdr_universe` | Mon-Fri 18:30 | `sdc_daily_pykrx_prices` | `universe-sync.sh` | FDR 기준 KOSPI/KOSDAQ universe를 동기화한다. |
| `sdc_daily_pykrx_prices` | chain-only | `sdc_daily_krx_flows` | `prices-backfill-incremental.sh` | 전체 시장 일봉 가격을 증분 backfill한다. 기본 lookback은 0일, 자동 range guard는 10일이다. |
| `sdc_daily_krx_flows` | chain-only | `sdc_daily_krx_common` | `flows-sync.sh` | 가격 최신일을 기준으로 KRX 수급 데이터를 증분 동기화한다. 기본 lookback은 14일, 자동 range guard는 30일이다. |
| `sdc_daily_krx_common` | chain-only | 없음 | `common-sync-krx.sh` | KRX 계열 common feature raw series를 증분 동기화한다. 현재는 `krx_flows` 성공 후에만 실행된다. |
| `sdc_kis_flows_trial` | Mon-Fri 19:00 | 없음 | `flows-sync-kis.sh` | KIS `foreign_holding`을 전 종목 동기화한다. 같은 `inquire-price` 응답에서 관리종목·거래정지·시장경보 플래그도 `kis_stock_status_daily`에 같이 쌓는다(추가 요청 0, 10월 계획 4.2-b; 끄려면 `KIS_FLOW_NO_STATUS=1`). 컨테이너는 호출자 uid로 돈다 — 배포 전에 아래 "KIS 토큰 캐시 소유권"을 한 번 한다. |
| `sdc_daily_market_cap` | Mon-Fri 20:00 | 없음 | `prices-market-cap-backfill.sh` | 최근 30일의 `daily_market_cap` gap을 확인하고 T+1 원천의 빠진 세션을 채운다. |
| `sdc_weekly_kr_price_vintage_trigger` | Saturday 09:30 | 없음 | `kr-price-vintage-trigger.sh` | 주식 수 변화로 과거 가격이 다시 쓰였을 종목 목록(`targets.txt`·`events.csv`·`summary.json`)을 `stock_data/kr/output/price_vintage_trigger/<as_of>/`에 남긴다. 인자 없이 돌리면 창은 14일이다. 재수집은 하지 않는다 — 사람이 승인한 뒤 `prices backfill --source naver --refetch`를 돌린다. 운영 DB 읽기 전용이라 소스 락을 잡지 않는다. 첫 수동 실행은 2026-10-16(30일 창)이다. |
| `sdc_daily_krx_index` | Mon-Fri 20:10 (**예정**) | 없음 | `index-sync-krx-openapi.sh` | KRX Open API 업종·규모·대표지수(`krx_index_daily`)를 증분 동기화한다. 기본 lookback 7일, 끝은 어제(KST)까지다(당일분은 공개되지 않는다). Cronicle 등록은 별도로 한다. |
| `sdc_daily_krx_baseline` | Mon-Fri 20:40 (**꺼진 채 등록**) | 없음 | `krx-baseline-sync.sh` | R-4 기준선 수집: KRX Open API의 ETF 일봉·채권지수·파생상품지수(코스피 200 TR)를 `$STOCK_DATA_ROOT/kr/raw/krx_baseline`(parquet)에 쌓는다. 어제(KST)까지 **최근 평일 20일 창** 안의 빈·대기 날짜만 받고(`--max-calls 60`은 실제 HTTP 수) 창 밖은 받지 않는다. 락 도메인 `krx_baseline`(일회성 import·backfill도 같은 락). `memory_limit`을 비우지 말고 명시한다. **켜는 순서: release 때 꺼진 채 등록 → ETF 조사 사본 import → `KRX_BASELINE_MODE=verify` → 이 이벤트 켜기.** |
| `sdc_weekly_seibro_dist` | Sunday 10:30 (**꺼진 채 등록**) | 없음 | `seibro-dist-sync.sh` | R-4 기준선 수집: SEIBro ETF 분배금을 같은 레이크에 쌓는다. 창은 마지막 완료 창의 끝에서 90일 앞부터 오늘까지이고, 1·4·7·10월 첫 일요일은 전체 재확인이다. 락 도메인 `seibro`. 스위치 `SDC_SEIBRO_ENABLED`(0이면 요청 없이 종료), 전체 받기 강제 `SEIBRO_DIST_FULL=1`. 최초 전체 받기를 끝낸 뒤 켠다. `memory_limit` 명시. |
| `sdc_weekly_etf_fee_dis` | Sunday 10:40 (**10-21 release, 꺼진 채 등록**) | 없음 | `etf-fee-dis-sync.sh` | R-4 #6 ETF 총보수: 금투협 DIS "펀드별 보수비용비교" 월말 기준일을 같은 레이크(`etf_fee_snapshot`)에 쌓는다. 저장된 마지막 달 뒤에 새 월말이 올라왔는지 보고 받는다(`ETF_FEE_DIS_DISCOVERY=latest`면 새 달이 없을 때 요청 1건, `direct`면 4건). 월 1회 값이라 **주 1회 권고**이고, 매일 돌려도 가볍지만 얻는 것은 공개 지연의 일 단위 해상도뿐이다(사용자 결정). 락 도메인 `kofia_dis`. `memory_limit` 명시. **켜는 순서: 연구용 사본 import(`ETF_FEE_DIS_MODE=import-research`) → `verify` → 이 이벤트 켜기.** 10-21 release에 넣는다(2026-10-16 사용자 결정, 10-11의 "다음 release"를 당김). |
| `sdc_daily_fdr_common` | Mon-Fri 20:30 | 없음 | `common-sync-fdr.sh` | FDR common feature raw series를 증분 동기화한다. |
| `sdc_daily_fred_common` | Mon-Fri 20:30 | 없음 | `common-sync-fred.sh` | FRED common feature raw series를 증분 동기화한다. |
| `sdc_daily_ecos_common_daily` | Mon-Fri 20:30 | `sdc_daily_ecos_common_macro` | `common-sync-ecos-daily.sh` | ECOS 일간 common feature raw series를 증분 동기화한다. |
| `sdc_daily_ecos_common_macro` | chain-only | 없음 | `common-sync-ecos-macro.sh` | ECOS 월간 macro series(`macro_cpi`, `macro_ppi`, `macro_m2`, `macro_consumer_sentiment`)를 긴 lookback으로 동기화한다. |
| `sdc_kis_flows_weekly` | Monday 20:30 | 없음 | `flows-sync-kis.sh` | KIS investor/shorting 지표를 주 1회 동기화한다. |
| `sdc_kis_status_daily` | Mon-Fri 22:15 (**예정 → 19:00 `sdc_kis_flows_trial`에 합쳐 보류**) | 없음 | `flows-sync-kis-status.sh` | 19:00 잡이 플래그를 같이 쌓으므로(위) 평소에는 등록하지 않는다. 19:00 잡이 놓친 종목(실패·수급이 이미 저장돼 건너뛴 종목)을 채우는 수동·보충용이다. KIS `inquire-price`의 관리종목·거래정지·시장경보 플래그를 전 종목 일간 스냅샷(`kis_stock_status_daily`)으로 쌓는다. 종목당 1요청, 약 47분. `kis` 락을 `sdc_kis_flows_*`와 같이 쓰므로 직렬로 돈다. 다시 돌리면 빠진 종목만 받는다. 배포 전에 `db init`(또는 `sql/migrations/20261008_*`)로 테이블을 만든다. Cronicle 등록은 별도로 한다. |
| `sdc_daily_freshness` | daily 23:00 | 없음 | `ops-freshness-report.sh` | 저녁 수집이 끝난 뒤 raw 최신일을 검사하고 stale이면 실패한다. |
| `sdc_daily_opendart_corp` | daily 04:00 | `sdc_daily_opendart_financials` | `dart-sync-corp.sh` | OpenDART corp master를 동기화한다. 마지막 실제 다운로드(`fetched_records`가 양수인 SUCCESS 실행)가 KST 날짜로 7일 이상 지났을 때만 다시 받고, 그 전에는 건너뛴다(`skipped_existing=1`). 갱신이 실패해도 마지막 다운로드가 14일 미만이면 기존 master를 유지하고 SUCCESS로 끝낸다(`refresh_failed=1`, `error_summary`에 원인). 그 이상이면 실패(종료 1)해 뒤 체인이 멈춘다. `--max-age-days`·`--stale-fail-days`로 바꾼다. 상폐로 활성 목록에서 빠진 회사는 `is_active=false`가 되지만 `market`은 지우지 않는다(modeler vintage 마트가 `market`으로 거른다). |
| `sdc_daily_opendart_financials` | chain-only | `sdc_daily_opendart_share_info` | `dart-sync-financials.sh` | OpenDART 재무제표를 증분 동기화한다. 기본 lookback은 1년, attempt guard는 10,000건이다. |
| `sdc_daily_opendart_share_info` | chain-only | `sdc_daily_opendart_xbrl` | `dart-sync-share-info.sh` | 주식수, 배당, 자기주식 관련 OpenDART 데이터를 증분 동기화한다. Cronicle script에 `DART_SHARE_INFO_MAX_ATTEMPT_TARGETS=35000` override가 있다. |
| `sdc_daily_opendart_xbrl` | chain-only | 없음 | `dart-sync-xbrl.sh` | OpenDART XBRL 데이터를 증분 동기화한다. 기본 attempt guard는 10,000건이다. |
| `sdc_daily_opendart_exchange_notices` | daily 22:10 | 없음 | `dart-sync-exchange-notices.sh` | DART 거래소공시(`pblntf_ty=I`) 일간 증분, 최근 7일 다시 받기(하루 약 20요청). 2008\~ 전체는 일회성 `dart-backfill-exchange-notices.sh`로 받았다(2026-10-16, 행 831,260, `dart check-exchange-notices` Missing quarters 0). 23:30 `sdc_daily_opendart_filings`·04:00 DART chain과 같은 `opendart` 락이라 겹치지 않게 22:10에 둔다. |
| **`sdc_daily_us`** | **daily 15:00** | 없음 | **`us-daily.sh`** | **미국 raw를 하루치 받는다** (미국 계획 C8). 원천 아홉(dolt·Nasdaq 실적·FINRA regsho·FINRA 잔고·SEC 벌크·SEC 분기·**SEC FTD**·**SEC 13F**·FRED/Wikipedia)을 한 명령이 순서대로 본다 (`src/collector/us/ops/daily.py`의 `SOURCES`). **평일이 아니라 매일이다** — 할 일을 일정이 아니라 `raw/`에 무엇이 있나로 만들어서 주말 실행이 거의 공짜고, 주 1회짜리 SEC 벌크 3GB에 조용한 슬롯을 준다. `catch_up=0`인 이유도 같다: 잡 자체가 마지막으로 받은 것부터 어제까지 메꾼다. **SEC FTD**(2026-09-24 추가)는 반월 파일이라 URL을 규칙으로 못 만들어 목록 페이지를 매번 다시 읽는다 — 새 원천 요청은 반월당 하나뿐이다(`collector/src/collector/us/sources/sec_ftd.py`).**SEC 13F**(`sec_13f`, v0.15.12부터)는 분기 ZIP이다. **SEC 분기**(`sec_quarterly`)의 분기 ZIP은 마감 뒤 일정 기간 안의 404를 "발표 전"으로 보고 실패로 세지 않는다 (아래 "SEC 분기 ZIP의 발표 유예"). |
| **`sdc_daily_us_derive`** | **Sunday 16:00** | 없음 | **`us-derive.sh`** | **미국 raw를 derived 스냅샷으로 굳힌다** (미국 계획 05 §4.1). **2026-09-21 등록. `catch_up=0`·`max_children=1`.** `sdc_daily_us`는 raw만 받아서 `dolt pull`은 매일 도는데 `prices_daily` 스냅샷이 2026-09-09에 멈춰 있었다. **무엇을 굳힐지는 일정이 아니라 입력이 정한다** — dolt는 커밋 해시, 나머지는 `raw/` mtime을 스냅샷과 비교한다. 그래서 주 1회로 걸어도 분기짜리 SEC 표는 분기에 한 번만 쌓인다. 회당 약 1.5GB다. 락 도메인이 `us`라 15:00 수집과 겹치지 않는다. **유니버스는 여기 없다** — 월 1회라 `us-universe rebuild`가 따로 한다 (03 §5.3). **2026-09-24부터 `ftd_fails`·`cusip_symbol_pit`도 여기서 굳는다** — `us-load ftd`와 같은 recipe(`RECIPES["ftd"]`)를 쓴다. `SDC_US_DERIVE_TABLES` override가 `.env`에 없으므로(2026-09-24 확인) 별도 설정 없이 자동으로 포함된다. |
| **`sdc_daily_us_nasdaq_analyst`** | **Saturday 09:00** | 없음 | **`us-nasdaq-analyst.sh`** | **Nasdaq 애널리스트 추정치를 주 1회 전진 축적한다** (source_expansion 04·99 순번 4). **2026-09-24 등록. `catch_up=0`·`max_children=1`.** 아래 절 참고. |
| **`sdc_daily_us_nasdaq_earnings_forward`**, **`sdc_weekly_us_nasdaq_earnings_forward`** | **daily 15:30 · Sunday 12:00 (예정, 미등록)** | 없음 | **`us-nasdaq-earnings-forward.sh`** | **Nasdaq 실적 캘린더의 미래 날짜 칸을 관측일마다 raw로 쌓는다** (`raw/nasdaq/earnings_calendar_forward/observed=<T>/date=<d>.json`). 매일 `--horizon-days 14`(평일 약 10요청), 주 1회 `--horizon-days 100`(약 71요청), 주 약 131요청이다. 같은 (T, d)는 덮어쓰지 않는다. **막히면 두드리지 않는다** — 요청 하나라도 실패하면(HTTP 오류·JSON 아님·`data` 없음, 네트워크 오류는 한 번 더 해 보고) 남은 날짜를 받지 않고 종료 코드 1로 끝나며 `earnings_calendar_forward/_blocked.json`에 쉬는 기한을 적는다. 기한 안 실행은 요청 없이 0으로 끝나고, 연달아 막히면 2·4·8·16·30일로 늘며, 한 번 다 성공하면 지운다. `api.nasdaq.com` robots.txt는 `Disallow: /`이고 수집은 사용자 결정(2026-10-17)이다. 락 도메인 `us_nasdaq_earnings_forward`(자기 도메인), `catch_up=0`·`max_children=1`·**재시도 0**. 요청 간격은 5초(`us-daily`의 실적 캘린더·애널리스트 잡과 같은 값)다. 15:30은 `sdc_daily_us`(15:00)가 끝난 뒤를 가정한 값이고 실제 소요 시간을 보고 정한다. 주 1회는 일요일 12:00이다 — 토요일은 애널리스트 잡(09:00, 최대 8.5시간)이 같은 호스트를 5초 간격으로 오래 쓰므로 겹치지 않게 했다. 호스트 Python으로 걸면 `memory_limit`을 명시한다(애널리스트 이벤트와 같게). 등록은 release 뒤 따로 한다. |

### `sdc_daily_us_nasdaq_analyst` (2026-09-24 등록)

**2026-09-24에 `create_event`로 등록했다** (`v0.15.11` 배포 직후). 첫 실행은 같은 날
`run_event`로 손으로 걸었다. 아래가 등록한 값이다.

| 항목 | 등록 값 | 이유 |
|---|---|---|
| Event id | `sdc_daily_us_nasdaq_analyst` | `sdc_daily_us_derive`처럼 실제로는 주 1회지만 기존 명명(`sdc_daily_*`)을 따른다 |
| Timing | **Saturday 09:00 KST** | 한국 체인(Mon-Fri 18:30)·`sdc_daily_us`(매일 15:00)·`sdc_daily_us_derive`(일 16:00) 어느 것과도 겹치지 않는다. 토요일 09:00에 시작하면 예산(8.5시간)을 다 써도 17:30에 끝나 일요일 16:00 derive에 그 주 데이터가 들어간다. 15:00 `sdc_daily_us`와 겹치지만 락 도메인도 원천 호스트도 다르다 |
| Wrapper | `bin/us-nasdaq-analyst.sh` | `us-nasdaq-analyst run --budget-seconds "$SDC_US_NASDAQ_ANALYST_BUDGET_SECONDS"` (기본 30600=8.5시간. 처음 6시간은 첫 실행에서 모자랐다 — 아래) |
| Lock domain | **`us_nasdaq_analyst` (자기 도메인, `us`와 다르다)** | 종목당 1요청이라 전체를 돌면 몇 시간이 걸린다(04 §4). `us` 도메인을 같이 쓰면 그동안 `sdc_daily_us`(15:00)·`sdc_daily_us_derive`가 lock 대기에서 막힌다. 건드리는 raw 하위 트리(`raw/nasdaq/analyst_earnings_forecast/`)도 겹치지 않아 같은 도메인일 이유가 없다 |
| `catch_up` | `0` | 다른 미국 event와 같다. 잡 자체가 "이번 주 유니버스 중 아직 못 받은 심볼"로 할 일을 정하므로 놓친 주가 있어도 다음 실행이 자연히 이어받는다 |
| `max_children` | `1` | 다른 미국 event와 같다 |

**남은 문제 — 예산을 넘기면 다음 주까지 기다린다.** `us-daily`/`us-derive`는
매일 도는 래퍼가 내부에서 "주 1회면 충분"을 판단하므로 예산을 못 채워도 다음 날
이어받는다. 이 잡은 **주 1회 트리거 자체**라서, 한 번의 실행이 예산 안에 유니버스
전체를 못 끝내면 나머지는 **다음 토요일**까지 `pending`으로 남는다 — 그리고 다음
토요일은 새 ISO 주 파티션이라 **그 주 몫은 영영 안 채워진다.** 순서가 알파벳이라
**매주 같은 뒤쪽 종목이 빠진다.** 처음에는 6시간 예산으로 끝날 것으로 봤는데
**첫 실행(2026-09-24)에서 틀렸다** — 유니버스 4,081종목 · 실측 종목당 약 6초라
한 바퀴가 약 6.8시간이다. 그래서 기본 예산을 8.5시간으로 올렸다.
운영자가 `pending > 0`을 job 출력에서 보면 같은 주 안에 손으로 다시 돌려도
안전하다(이미 받은 심볼은 건너뛴다) — 필요하면 나중에 수요일 등에 가벼운 catch-up
트리거를 하나 더 추가하는 것도 고려할 수 있다.

### SEC 13F 원천·파생 표 — 등록됨

`us-daily`의 아홉째 원천 `sec_13f`(SEC Form 13F 기관 보유, `src/collector/us/sources/sec_13f.py`)와
`us-derive`의 `thirteenf` recipe(`thirteenf_submissions`·`inst_holdings_q`)는 **v0.15.12부터 배포돼 돌고 있다**
(2026-09-28 제안 → 배포·등록 완료). 별도 Cronicle event는 없다 — 기존 `us-daily.sh`·`us-derive.sh`·`us-derive-daily.sh`가
같은 `us` lock 안에서 처리한다. `us-derive-daily.sh`의 기본 `--tables`에도 `thirteenf`가 들어 있다.

### SEC 분기 ZIP의 발표 유예 (v0.15.19)

`sec_quarterly`는 분기 ZIP(재무제표 FSDS·내부자·MIDAS)을 받는다. 분기 마감 직후에는 ZIP이 아직 안 올라와서 404가 나는데,
예전에는 이것도 실패로 세었다 (collector `ce66ce7`). 이제 갈래별 유예 일수(`QUARTERLY_PUBLISH_GRACE_DAYS`,
`src/collector/us/ops/daily.py`) 안의 404는 "발표 전"으로 보고 실패로 세지 않는다. 유예가 지난 404는 경로가 바뀐 것일 수 있어 실패로 센다.

| 갈래 | 유예 | 근거 (2026-10-05 sj2에서 잰 마감 대비 `Last-Modified` 지연) |
|---|---:|---|
| `financial` | 90일 | 보통 8\~16일, 2025q3는 62일 · 2026q2는 50일 |
| `insider` | 90일 | 보통 7\~9일, 2025q3는 49일 |
| `midas` | 300일 | 2025q1부터 128\~289일 |

표에 없는 갈래는 유예가 없다 — 404가 곧 실패다. 유예 값은 코드 상수라 바꾸려면 릴리스가 필요하다.

**유예는 경로가 바뀐 것도 그동안 가린다.** 내부자 2026q3는 SEC가 2026-10-07에 새 디렉터리(`datastandardsinnovation`)에만
올려서 규칙 경로가 404였고, `sec_quarterly`는 이것을 "발표 전"으로 넘겼다(2026-10-09 목록 페이지로 발견). `note`의
"발표 전인 분기"에 평소 지연(위 표 "보통")보다 오래 남은 분기가 있으면 목록 페이지의 `href`를 본다. 내부자는
`v0.17.0`부터 2026q2 이후를 새 디렉터리로 만든다(`INSIDER_NEW_DIR_FROM`, `src/collector/us/sources/sec.py`).

## Wrapper와 lock/throttle

대부분의 daily wrapper는 `bin/lib/sdc-wrapper.sh`를 source하고 `docker compose run --rm collector ...`를 호출한다. wrapper의 주요 실행 함수는 아래와 같다.

- `sdc_run_collector`: source lock 없이 collector command를 실행한다.
- `sdc_run_daily_collector <domain> ...`: host-side source lock을 잡고 실행한다. **기본이 ON**이며 `SDC_DAILY_USE_SOURCE_LOCK=0`으로만 끌 수 있다.
- `sdc_run_collector_with_lock <domain> ...`: 항상 source lock을 잡고 실행한다. manual backfill wrapper에서 주로 쓴다.

> **2026-08-15 변경.** `sdc_run_daily_collector`의 락은 원래 opt-in(`=1`일 때만)이었고,
> **prod은 켠 적이 없었다** — `.env`에도, 호스트 env에도, Cronicle 이벤트 스크립트에도 없었고
> `/tmp/sdc-locks` 자체가 존재하지 않았다. 락을 잡는 것처럼 읽히는 wrapper 7개가 실제로는
> 아무것도 잡고 있지 않았다는 뜻이다. 기본값을 ON으로 뒤집었다. 스케줄 시간대 분리는
> 대체재가 아니다 — 창을 넘기는 run(flows 실측 775s, 백필은 구조적으로 수 시간)이
> 조용히 동시 실행을 되살린다.

source lock은 `/tmp/sdc-locks/<domain>.lock`에 `flock`을 걸고, lock 획득 직후 `/tmp/sdc-throttle/<domain>.last`를 이용해 source별 최소 간격을 둔다. lock conflict 기본 mode는 `fail`이며 conflict 시 exit code 75를 반환한다.

| Domain | 주로 쓰는 wrapper | 기본 throttle |
|---|---|---:|
| `fdr` | `universe-sync.sh`, `common-sync-fdr.sh` | 10s |
| `fred` | `common-sync-fred.sh` | 10s |
| `ecos` | `common-sync-ecos-daily.sh`, `common-sync-ecos-macro.sh` | 10s |
| `krx_baseline` | `krx-baseline-sync.sh`(sync·backfill·import-research. `verify`는 락 없음) | 없음 (throttle 안 둠) |
| `seibro` | `seibro-dist-sync.sh` | 없음 (throttle 안 둠) |
| `kofia_dis` | `etf-fee-dis-sync.sh`(sync·backfill·import-research. `verify`는 락 없음) | 없음 (클라이언트 안 3초 간격) |
| `krx_marketdata` | `prices-backfill-incremental.sh`, `flows-sync.sh`, `common-sync-krx.sh`, `common-sync-pykrx.sh` | 60s |
| `opendart` | OpenDART sync wrappers, OpenDART backfill | 5s |
| **`us`** | **`us-daily.sh`** | **0s** — 원천별 간격은 각 클라이언트 안에 있다 (SEC 5s · FINRA·Wikipedia·FRED 1s · Nasdaq 1.5s) |
| **`us_nasdaq_analyst`** | **`us-nasdaq-analyst.sh`** | **0s** — 종목당 간격(기본 5초)이 Python 클라이언트 안에 있다. `us`와 다른 도메인을 쓰는 이유는 위 "`sdc_daily_us_nasdaq_analyst`" 절 참고 |

### 중단 신호와 중단 훈련 (2026-10-07)

Cronicle abort는 이벤트 스크립트의 자식 pid 하나에 TERM을 보내고, `child_kill_timeout` 10초 뒤 KILL을 보낸다. 프로세스 그룹에는 보내지 않는다.

| | 전 | 후 |
|---|---|---|
| wrapper | `docker compose run`을 포그라운드로 불러 TERM trap이 compose가 끝난 뒤에야 돌았다 | 백그라운드로 띄우고 `wait`한다. TERM·INT를 받으면 바로 `docker stop -t 5 <컨테이너>` 후 `docker rm -f`, 종료 코드 143(INT는 130) |
| 컨테이너 | Python이 PID 1이라 TERM이 무시됐다 | `init: true`(tini)가 PID 1이라 TERM을 Python에 넘긴다. `stop_signal: SIGTERM`, `stop_grace_period: 5s` |

grace 5초인 이유: wrapper가 신호를 받은 뒤 `docker stop`(최대 5초) + compose 정리 대기(최대 2초) + `docker rm`이 Cronicle의 10초 안에 끝나야 하기 때문이다. `SDC_STOP_GRACE_SECONDS`로 wrapper 쪽 값을 바꿀 수 있다. 컨테이너 안 Python이 5초 안에 못 끝나면 KILL된다.

**이 변경은 Cronicle 이벤트 스크립트가 wrapper를 `exec`로 부를 때만 끝까지 이어진다.** `exec` 없이 부르면 TERM은 이벤트 스크립트 bash에만 가고 wrapper는 신호를 받지 못한다 (이 경우 다음 실행의 고아 컨테이너 수거가 여전히 유일한 정리다).

#### 배포 뒤 중단 훈련 (실행은 배포 담당자가, 코드 변경 때는 하지 않는다)

1. 이미지·compose·wrapper가 배포됐는지 본다: `grep -n 'init: true' ~/apps/sdc/compose.yaml`, `grep -n _sdc_on_stop_signal ~/apps/sdc/bin/lib/sdc-wrapper.sh`.
2. 데이터를 건드리지 않는 오래 도는 테스트 이벤트를 하나 만든다. 이벤트 스크립트는 `exec ~/apps/sdc/bin/<wrapper>.sh ...` 형태여야 한다. 실제 수집 wrapper(예: `us-derive-daily.sh --dry-run`)나, 컨테이너만 띄워 `sleep`하는 확인용 명령을 쓴다. 락 도메인이 운영 이벤트와 겹치지 않게 한다.
3. 실행해서 컨테이너가 뜬 것을 본다: `docker ps --filter name=sdc-collector- --format '{{.Names}} {{.Status}}'`.
4. Cronicle에서 그 job을 Abort 하고 시간을 잰다.
5. 확인한다.
   - 10초 안에 `docker ps --filter name=sdc-collector-`에 컨테이너가 없다.
   - job 로그 끝에 `signal TERM received; stopping sdc-collector-<도메인>`과 `lock released ... status=143`이 있다.
   - `docker ps -a`에 `Exited` 잔재가 없다 (`--rm`).
   - `/tmp/sdc-locks/<도메인>.lock`을 바로 다시 잡을 수 있다 (같은 이벤트를 즉시 재실행해 `lock acquired`).
6. 실패하면(컨테이너가 남으면) `exec` 여부와 Cronicle `child_kill_timeout`을 먼저 본다. 남은 컨테이너는 `docker rm -f sdc-collector-<도메인>`으로 치운다.

### KRX 요청 페이스 (2026-08-16 정정)

**`data.krx.co.kr`을 때리는 모든 수집기는 하나의 정책을 쓴다.** 어떤 라이브러리를
경유하든 상대는 같은 포털이다.

| 설정 | 기본값 | 의미 |
|---|---:|---|
| `KRX_MIN_DELAY_SECONDS` / `KRX_MAX_DELAY_SECONDS` | 1.5 / 4.0 | 요청 간격(랜덤) |
| `KRX_LONG_REST_EVERY` | 15 | 롱 레스트 주기 |
| `KRX_LONG_REST_MIN_SECONDS` / `_MAX_` | 30 / 90 | 롱 레스트 길이 |
| `KRX_ERROR_BACKOFF_MIN_SECONDS` / `_MAX_` | 45 / 180 | **에러 후 백오프** |
| `KRX_AUTH_COOLDOWN_SECONDS` | 10 | 로그인 후 쿨다운 |

이전에는 pykrx 계열(`prices market-cap-backfill`, `universe backfill-snapshots`)만
따로 `--rate-limit-seconds`로 **0.1~0.4초**를 썼고 **에러 백오프가 아예 없었다.**
같은 호스트에 두 개의 페이스가 있었던 셈이고, 2026-08-16에 KRX가
`자동화 수단을 통한 비정상 대량 조회`로 이 호스트의 IP를 제한했다.

두 명령의 per-run override는 `--min-delay-seconds` / `--max-delay-seconds`뿐이다.
나머지는 위 설정을 따른다. 래퍼는 더 이상 페이스를 고정하지 않는다.

> `prices backfill`은 해당 없다. `adjusted=True`라 pykrx가 KRX가 아니라 **naver**로 간다.

#### 그런데 이걸로 풀리지 않았다 (같은 날 확인)

페이스를 통일한 뒤 **0.32 req/s**(직전의 1/3)로 재개했는데 **95요청 만에 다시 차단**됐다.
1차 차단은 9시간 만에 풀렸으나 재차단은 5분 만에 왔다.

**차단 사유가 속도가 아니다.** KRX Data Marketplace 약관 제10조 제2호는
자동화 수단에 의한 수집 자체를 금지한다 — 속도 조건이 붙어 있지 않다.
**위 설정은 남아 있는 KRX 수집기(`flows sync`, `common sync --sources krx`)의
최소 예의일 뿐, 차단에 대한 해결책이 아니다.**

해결은 공식 경로(KRX Open API)로 옮기는 것이다.
`docs/operations.md` "KRX 접근 제한" 절과
`docs/dev/20260731_raw_features/02_data_expansion_plan/poc/krx_open_api.md` 참고.

주의할 점:

- Cronicle event definition 자체에는 `env` 필드가 없다. event script에 직접 들어간 override는 현재 `sdc_daily_opendart_share_info`의 `DART_SHARE_INFO_MAX_ATTEMPT_TARGETS=35000`뿐이다.
- `SDC_DAILY_USE_SOURCE_LOCK`, `SDC_LOCK_WAIT_SECONDS` 같은 host-side 실행 환경값은 Cronicle process 환경까지 함께 확인해야 한다.
- 최근 KRX job log에서는 `krx_marketdata` lock 대기와 exit 75가 관찰됐다. exit 75는 같은 source domain 작업이 이미 lock을 잡고 있어 대기 시간 안에 시작하지 못했다는 뜻이다.

## 배포되어 있지만 Cronicle event가 아닌 wrapper

아래 파일은 `deploy/prod/bin/`에 배포되지만 현재 Cronicle schedule에는 등록되어 있지 않다.

| Wrapper | 용도 |
|---|---|
| `common-features-refresh.sh` | common catalog seed와 source sync만 수행하는 raw refresh wrapper. 파생 mart/readiness는 compute 노드에서 실행한다. |
| `common-seed-catalog.sh` | common feature catalog schema/data 초기화. |
| `common-sync-pykrx.sh` | PYKRX common source 동기화. 현재 운영 필수 source에는 포함되지 않고 Cronicle event도 없다. |
| `dart-backfill-all-years.sh` | OpenDART 연도별 대량 backfill. 기본은 전체 backfill 구간을 `opendart` lock으로 감싼다. |
| `flows-backfill-range.sh` | `FLOW_START`, `FLOW_END`로 지정한 수급 range를 수동 backfill한다. 항상 `krx_marketdata` lock을 사용한다. |
| `db-init.sh` | collector의 `db init` 실행. |
| `pull-image.sh` | collector image pull. |
| `up-db.sh` | DB service 기동. |
| `validate.sh` | `validate --market all` 실행. |

`flows-sync.sh.bak.20260425_2352`는 배포 디렉터리에 남아 있는 backup 파일이며 Cronicle event에서 호출하지 않는다.

## 가격 vintage 트리거 `kr-price-vintage-trigger.sh` (2026-10-07 초안 · **2026-10-16 Cronicle 등록** `sdc_weekly_kr_price_vintage_trigger` 토 09:30)

`daily_ohlcv`는 naver 조정 시계열이라 액면분할·병합이 생기면 과거 전체가 다시 쓰이는데, 증분 수집은 마지막 날짜 뒤만 받는다.
이 잡이 **재수집 대상을 골라 목록만 남긴다. 재수집은 하지 않는다** — `prices backfill --refetch`는 사람이 목록을 보고 승인한 뒤 따로 돌린다.
근거와 실측은 `my/milestones/kr/research/data/quality/01_price_adjustment_vintage.md` §7\~§9다.

| 항목 | 값 |
|---|---|
| 명령 | `collector ops price-vintage-trigger` (운영 DB 읽기 전용, 원천 호출·소스 락 없음) |
| 권장 일정 | 주 1회, 평일 저녁 수집이 끝난 뒤(예: 토요일 오전). 시총은 T+1이라 `as_of`는 마지막으로 적재된 시총 날짜다 |
| 창 | 기본 `--lookback-days 14`. 한 번 걸러도 다음 주가 이어받는다. 이미 고쳐진 사건은 `resolved`로 빠져서 겹쳐도 대상에 안 다시 든다 |
| 산출물 | `${STOCK_DATA_HOST_DIR}/kr/output/price_vintage_trigger/<as_of>/` 의 `targets.txt`(한 줄에 티커 하나)·`events.csv`·`summary.json`. 같은 `as_of`는 덮어쓴다 |
| 재수집에 쓰는 법 | `paste -sd, targets.txt` → `prices backfill --source naver --refetch --universe-scope historical --tickers <목록>` (`--start`를 주지 않는다. `sdc_run_daily_collector krx_marketdata`로 낮에) |
| 사전 검사 | 산출 디렉터리에 쓸 수 없으면 **73**. 탈출구 `SDC_RUN_AS_ROOT=1` |

**판정.** 연속 두 세션의 `listed_shares` 비 `k`와 미수정 종가 비 `p`로 `k x p ~ 1`(시총 연속)인 사건을 기계적 변경으로 본다. `p ~ 1`인 주식 수 변화(시장가 유상증자)는 뺀다.
그 뒤 `daily_ohlcv.close / source_close`(naver가 그날에 적용한 조정계수)가 사건 앞 행에서 `R_S / k`인지 본다. 아니면 `stale`이고 그 티커가 대상이다.
**`listed_shares`는 거래 재개일에야 바뀐다.** naver는 정지 시작일에 먼저 다시 쓰므로, 주식 수 사건이 없는 날의 `R` 단계(`rebase_step`)도 대상에 넣는다.

**`summary.json`의 `refetched_unresolved_tickers`는 대상이 아니다.** 사건 뒤에 이미 재수집했는데도 낡은 값이 남은 티커(003060형: naver가 그 사건을 조정하지 않는다)다.
같은 호출을 매주 되풀이하지 않도록 뺐고, 사람이 판단할 몫이다. 거래 정지로 사건 뒤 쓸 수 있는 행이 없는 사건은 `unknown`이라 대상에서 빠지고 `events.csv`에 남는다.

**못 잡는 것.** 주식 수도 가격도 안 바뀐 채 naver만 조정한 정지 종목, 주식 수 변화가 `--min-share-ratio`(기본 1.5배) 아래인 사건. 2014-07 이전 구간은 재수집으로도 못 고친다(원주가 + 차분 경로가 답).

## 컨테이너 실행 사용자와 파일 소유자 (2026-10-05)

컨테이너는 이미지 기본이 root라 호스트에 마운트한 경로에 root 소유 파일이 남는다. whi가 지우거나 순환(rotation)할 수 없고,
US 레이크에는 이미 root 소유 9,500여 개가 쌓였다(2026-10-05 실측: 전체 15,037개 중 9,551개, `us/raw/nasdaq/analyst_earnings_forecast`·`raw/wayback`·`raw/sec/{ftd,13f}`·
`raw/dolt/*/.dolt/noms`(0600이라 whi가 읽지도 못한다)·`derived/snapshots/*`·`output/{_tmp,duckdb_tmp,us_price_arrivals_v1}`).
그래서 아래 wrapper는 컨테이너를 `--user <호출자 uid>:<gid> -e HOME=/tmp`로 돌린다. 파일은 644, 디렉터리는 755(컨테이너 umask 022)라 다른 사용자도 읽는다.

| wrapper | 사전 검사하는 경로 |
|---|---|
| `kr-raw-parquet-export.sh` | `kr/raw/raw_postgres/snapshot_date=<D>` 전체, `kr/raw/_tmp` (`--dry-run`은 생략) |
| `kr-export-wait-ready.sh` | 증거 파일 `K=<K>.json`과 그 디렉터리 |
| `kr-price-vintage-trigger.sh` | `kr/output/price_vintage_trigger` (`KR_VINTAGE_TRIGGER_DIR`로 바꾼다) |
| `us-daily.sh`·`us-derive-daily.sh`·`us-derive.sh`·`us-universe-incremental.sh` | `us/raw`·`us/derived`·`us/output` (`--dry-run`은 생략) |
| `us-nasdaq-analyst.sh` | `us/raw/nasdaq`만 (`--dry-run`은 생략). 다른 경로의 소유자 문제로 이 잡이 멈추지 않게 범위를 좁혔다 |

- **사전 검사**: 쓸 수 없으면 컨테이너를 띄우지 않고 **종료 코드 73**으로 끝난다. KR은 출력 트리의 모든 파일을 셸에서 하나씩 보지만, US는 파일이 계속 늘어서(애널리스트 raw만 주 약 4천 개) `find ! -uid <내 uid>`로 남의 소유 항목만 걸러내고
  (정상이면 0건, 실측 40ms 이하) 걸린 것만 쓰기·읽기 권한을 본다. 내 소유 디렉터리가 `u+wx`를 잃은 것도 본다. 레이크가 아직 없으면 가장 가까운 상위 디렉터리를 본다.
- **탈출구**: `SDC_RUN_AS_ROOT=1`이면 모든 wrapper가 예전처럼 root로 돌리고 검사도 건너뛴다 (릴리스 없이 되돌린다). KR 두 wrapper는 옛 이름 `SDC_KR_EXPORT_RUN_AS_ROOT=1`도 같은 뜻으로 받는다. 값은 0 또는 1이다 (다르면 종료 코드 2).
- **HOME=/tmp**: uid가 passwd에 없어 `HOME`이 `/`가 되므로 준다. dolt 전역 설정(`~/.dolt`)과 임시 파일이 컨테이너 안 `/tmp`에 생기고 컨테이너와 같이 사라진다. `/app`·`/usr/local/bin`은 읽기·실행만 하면 된다. exchange_calendars·DuckDB(`output/duckdb_tmp`)·`tempfile`은 non-root로 검증했다.
- **`/state`**: US 작업은 쓰지 않는다. KIS 토큰 캐시(`state/kis_token.json`)는 `flows-sync-kis.sh`·`flows-sync-kis-status.sh`만 쓴다 — 두 wrapper도 이제 호출자 uid로 돈다 (아래).
- **lock**: `/tmp/sdc-locks`의 flock 파일은 호스트에서 whi가 만든다 (컨테이너와 무관).
- **배포 전에 한 번**: 위 경로를 root 권한으로 whi 소유로 바꿔야 한다. 안 바꾸고 배포하면 73으로 막혀 잡이 실패한다. 절차는 릴리스 노트의 배포 순서를 따른다 (`kr/` 이하와 `us/` 전체).
- 같은 문제가 남은 wrapper: 없다. `flows-sync-kis.sh`·`flows-sync-kis-status.sh`도 호출자 uid로 돈다 (아래 절).

### KIS 토큰 캐시 소유권 (배포 전에 한 번)

`flows-sync-kis.sh`와 `flows-sync-kis-status.sh`는 `sdc_prepare_kis_run`(`lib/sdc-wrapper.sh`)으로 컨테이너를 `--user <uid>:<gid> -e HOME=/tmp`로 돌린다. 컨테이너를 띄우기 전에 두 가지를 본다. 하나라도 안 되면 **종료 코드 73**으로 멈추고 토큰을 발급하지 않는다.

1. `state/kis_token.json`이 있으면 호출자가 읽을 수 있다. (못 읽으면 `KisTokenCache.load`가 PermissionError를 "캐시 없음"으로 삼켜 새 토큰을 발급한다 — 카카오톡 알림.)
2. `state/` 디렉터리에 호출자가 쓸 수 있다. (캐시는 임시 파일을 만들고 `os.replace`로 바꾼다. 못 쓰면 발급만 하고 저장에 실패한다.)

탈출구는 `SDC_RUN_AS_ROOT=1`이다(검사도 건너뛴다). 값은 0 또는 1이고 다르면 종료 코드 2다.

서버에서 **한 번** 한다 (이미지 배포 전, 두 wrapper를 배포하기 전에). 이 저장소에서는 실행하지 않았다.

```bash
# 소유자와 모드를 먼저 본다 (토큰 값은 출력하지 않는다)
ssh whi@sj2-server 'stat -c "%U:%G %a %n" /home/whi/apps/sdc/state /home/whi/apps/sdc/state/kis_token.json /home/whi/apps/sdc/state/.kis_token.* 2>/dev/null'
# root 소유면 whi로 바꾼다 (파일 내용·모드 0600은 그대로, mtime도 그대로)
ssh whi@sj2-server 'sudo chown -R whi:whi /home/whi/apps/sdc/state'
# 확인: 둘 다 whi:whi, 파일은 600
ssh whi@sj2-server 'stat -c "%U:%G %a %n" /home/whi/apps/sdc/state /home/whi/apps/sdc/state/kis_token.json'
```

**토큰 재발급 위험 판단.** `chown`은 파일 내용과 만료 시각을 바꾸지 않으므로 캐시는 그대로 유효하다. 소유자만 whi가 되고 모드는 0600이라 whi가 읽는다. 그래서 변경 자체와 배포 첫 실행은 재발급을 일으키지 않는다 (남은 시간이 `KIS_TOKEN_REFRESH_MARGIN_SECONDS`, 기본 3,600초보다 많으면 캐시를 쓴다. 적으면 평소처럼 하루 한 번 발급한다 — 옛 root 실행도 같았다). 위험이 생기는 경우는 둘이다.

- **chown을 하지 않고 wrapper만 배포**: 사전 검사가 73으로 막는다. 발급도 수집도 없다. 잡은 실패로 보이지만 알림은 가지 않는다.
- **chown 뒤에 누군가 `SDC_RUN_AS_ROOT=1`로 한 번 돌림**: 컨테이너가 root라 토큰이 갱신되면 `kis_token.json`이 다시 root 0600이 된다. 다음 whi 실행은 73으로 멈춘다. 그때 같은 `chown`을 한 번 더 한다.

## 현재 schedule에서 특히 헷갈리기 쉬운 점

- `sdc_daily_krx_common`은 현재 독립 21:30 schedule이 아니다. 2026-06-16 23:00:17 KST에 `sdc_daily_krx_flows -> sdc_daily_krx_common` chain으로 변경됐다. 그 이전 history에는 21:30 독립 실행 기록이 남아 있을 수 있다.
- `sdc_daily_opendart_share_info`는 2026-06-15 22:48:40 KST에 Cronicle script override로 `DART_SHARE_INFO_MAX_ATTEMPT_TARGETS=35000`이 들어갔다. wrapper 기본값은 10,000이므로 backlog 해소 후 계속 필요한지 재검토해야 한다.
- 모든 event는 `catch_up=0`이다. Cronicle이 꺼져 있거나 schedule 시각을 놓친 경우 자동 catch-up 실행을 기대하면 안 된다.

## 운영 점검 명령

Cronicle API key는 repo 밖의 secret 파일에서 읽고, 값 자체를 출력하거나 문서에 붙이지 않는다.

```bash
APIKEY=$(awk '$1=="APIKEY:" {print $2}' /Users/whishaw/wss_p/stock_data_collector_secrets/cronicle_info)

# 현재 schedule
curl -fsS -H "X-API-Key: $APIKEY" \
  'http://sj2-server:3012/api/app/get_schedule/v1' | jq '.rows[] | {id,title,enabled,timing,chain,modified}'

# 특정 event 최근 history
curl -fsS -H "X-API-Key: $APIKEY" \
  'http://sj2-server:3012/api/app/get_event_history/v1?id=sdc_daily_common_build&limit=5' | jq '.rows[] | {id,time_start,elapsed,code,description}'

# 특정 job log. Cronicle log API는 gzip 본문을 줄 수 있어 --compressed를 붙인다.
curl --compressed -fsS -H "X-API-Key: $APIKEY" \
  'http://sj2-server:3012/api/app/get_job_log/v1?id=<job-id>&format=text'

# 운영 compose 상태
ssh whi@sj2-server 'cd /home/whi/apps/sdc && docker compose ps'

# 운영 wrapper 확인
ssh whi@sj2-server 'cd /home/whi/apps/sdc/bin && find . -type f | sort'
```
