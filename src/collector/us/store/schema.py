"""스냅샷 parquet의 계약 — 미국 계획 03 §3·§4.

두 겹으로 잠근다.

* **pyarrow 스키마**가 parquet에 실제로 박히는 타입이다. 가격은
  ``decimal128(14,4)``, 거래량은 ``int64``다 — 부동소수점으로 두면 나중에
  대조가 어긋난다 (stockanalysis가 거래량을 ``64677043.99999999``로 준다).
* **pandera 스키마**가 값을 본다. ``close > 0``, ``high >= low``,
  파일 안에서 ``(date, symbol)`` 유일.

``observed_at``은 예외 없이 모든 테이블에 있다 (03 §3). 원천이 과거를 고치므로
그것 없이는 어느 시점 기준인지 되돌릴 수 없다.
"""

from __future__ import annotations

from decimal import Decimal

import pandas as pd
import pandera.pandas as pa
import pyarrow as pyar

#: 모든 스냅샷이 갖는다. 없으면 쓰기가 거부된다.
PROVENANCE_REQUIRED: tuple[str, ...] = ("observed_at",)

#: 원천이 주면 채우고 없으면 null이다 (03 §3의 표).
PROVENANCE_OPTIONAL: tuple[str, ...] = ("source_asof", "source_rev")

_PRICE = pyar.decimal128(14, 4)


def _is_decimal(series: pd.Series) -> pd.Series:
    """가격은 Decimal로 받는다 — float로 받으면 여기서 걸린다."""
    return series.map(lambda v: v is None or isinstance(v, Decimal))


# --- prices_daily (03 §4.1) -------------------------------------------------

PRICES_DAILY_ARROW = pyar.schema(
    [
        ("date", pyar.date32()),
        ("symbol", pyar.string()),
        ("open", _PRICE),
        ("high", _PRICE),
        ("low", _PRICE),
        ("close", _PRICE),
        ("volume", pyar.int64()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),
    ]
)

PRICES_DAILY = pa.DataFrameSchema(
    {
        "date": pa.Column("datetime64[ns]"),
        "symbol": pa.Column(str, pa.Check.str_length(min_value=1)),
        "open": pa.Column(object, pa.Check(_is_decimal, element_wise=False)),
        "high": pa.Column(object, pa.Check(_is_decimal, element_wise=False)),
        "low": pa.Column(object, pa.Check(_is_decimal, element_wise=False)),
        "close": pa.Column(
            object,
            [
                pa.Check(_is_decimal, element_wise=False),
                pa.Check(lambda s: s.map(lambda v: v > 0), element_wise=False),
            ],
        ),
        # 조정하지 않은 원시값이다. 수정주가를 저장하지 않는다 (03 §1).
        "volume": pa.Column("int64", pa.Check.ge(0)),
        "observed_at": pa.Column("datetime64[ns, UTC]"),
        "source_rev": pa.Column(str, nullable=True),
    },
    # 스냅샷 파일 하나 안에서만 유일하다. 가로질러서는
    # (date, symbol, observed_at)이다 — 원천이 과거를 고치면 같은 날짜가
    # 새 값으로 다시 온다 (03 §3.1).
    unique=["date", "symbol"],
    checks=pa.Check(
        lambda df: (df["high"] >= df["low"]).all(),
        error="high >= low 가 깨졌다",
    ),
    strict=True,
    coerce=False,
)


# --- 나머지 네 테이블 (03 §4.2~§4.5) ----------------------------------------
# 컬럼 계약만 먼저 고정한다. 값 검사는 그 원천을 실제로 받는 단계에서 채운다.

CORP_ACTIONS_ARROW = pyar.schema(
    [
        ("symbol", pyar.string()),
        ("ex_date", pyar.date32()),
        ("kind", pyar.string()),  # split | dividend
        # 원천이 decimal(10,5)다. 정수가 아니다 — FBP 2011-01-07 이 1:15 이고
        # 주식배당은 101:100 · 11:10 처럼 온다 (03 §2.1).
        ("to_factor", pyar.decimal128(10, 5)),
        ("for_factor", pyar.decimal128(10, 5)),
        ("amount", pyar.decimal128(10, 5)),
        ("declaration_date", pyar.date32()),  # Nasdaq에서만 온다. 없으면 null
        ("record_date", pyar.date32()),
        ("payment_date", pyar.date32()),
        ("source", pyar.string()),
        ("tier", pyar.string()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),
    ]
)

FUNDAMENTALS_ARROW = pyar.schema(
    [
        ("cik", pyar.int64()),
        ("taxonomy", pyar.string()),
        ("tag", pyar.string()),
        ("unit", pyar.string()),
        ("start", pyar.date32()),
        ("end", pyar.date32()),
        ("val", pyar.float64()),
        ("fy", pyar.int32()),
        ("fp", pyar.string()),
        ("form", pyar.string()),
        # filed 가 PIT의 축이다. 같은 end에 값이 여럿이면
        # filed <= 기준일 인 것 중 최신을 쓴다 (03 §4.3).
        ("filed", pyar.date32()),
        ("accn", pyar.string()),
        ("frame", pyar.string()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
    ]
)

SHORT_INTEREST_ARROW = pyar.schema(
    [
        ("settlement_date", pyar.date32()),
        ("symbol", pyar.string()),
        ("current_short_qty", pyar.int64()),
        ("previous_short_qty", pyar.int64()),
        ("avg_daily_volume_qty", pyar.int64()),
        ("days_to_cover", pyar.float64()),
        ("change_percent", pyar.float64()),
        # 원천이 주는 정정 표시. 정정본이 오면 observed_at으로 갈린다 (03 §4.4).
        ("revision_flag", pyar.bool_()),
        ("stock_split_flag", pyar.bool_()),
        ("market_class", pyar.string()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
    ]
)

UNIVERSE_DAILY_ARROW = pyar.schema(
    [
        ("date", pyar.date32()),
        ("symbol", pyar.string()),
        ("cik", pyar.int64()),
        ("in_prices", pyar.bool_()),
        ("in_listing", pyar.bool_()),
        ("listing_source", pyar.string()),
        ("is_etf", pyar.bool_()),
        ("test_issue", pyar.bool_()),
        ("exchange", pyar.string()),
        ("sic", pyar.string()),  # 분기 sub.txt — filing 시점 값이라 PIT다
        ("sic_source", pyar.string()),
        ("mcap_rank", pyar.int32()),  # MIDAS McapRank decile. 2012~
        ("adv_20d", pyar.float64()),
        ("in_universe", pyar.bool_()),
        # 생존편향 하한. 학습 코드가 이 밖을 읽으면 막는다 (07 X3).
        ("usable_from", pyar.date32()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
    ]
)


# --- volatility_daily (03 §4.6) ---------------------------------------------
# DoltHub options/volatility_history 를 그대로 받는다. 원천이 decimal(5,4)라
# 바꾸지 않는다. 연고점·연저점이 같이 와서 IV rank를 따로 계산할 필요가 없다.
#
# 커버리지가 유니버스의 절반이 안 된다 — 연 1,600여 종목뿐이고 옵션이 활발한
# 큰 종목에 쏠려 있다. 결측이 무작위가 아니므로 피쳐로 쓸 때 isna 플래그를
# 같이 둔다 (03 §4.6).

_VOL = pyar.decimal128(5, 4)

VOLATILITY_DAILY_ARROW = pyar.schema(
    [
        ("date", pyar.date32()),
        ("symbol", pyar.string()),
        ("hv_current", _VOL),
        ("hv_week_ago", _VOL),
        ("hv_month_ago", _VOL),
        ("hv_year_high", _VOL),
        ("hv_year_high_date", pyar.date32()),
        ("hv_year_low", _VOL),
        ("hv_year_low_date", pyar.date32()),
        ("iv_current", _VOL),
        ("iv_week_ago", _VOL),
        ("iv_month_ago", _VOL),
        ("iv_year_high", _VOL),
        ("iv_year_high_date", pyar.date32()),
        ("iv_year_low", _VOL),
        ("iv_year_low_date", pyar.date32()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),  # dolt 커밋 해시
    ]
)


# --- filings_sub (03 §4.7) ---------------------------------------------------
# 분기 재무 데이터셋 sub.txt 의 36컬럼 중 공시 메타만. sic 이 filing 시점
# 값이라 PIT 이고, filed 가 그 축이다.

FILINGS_SUB_ARROW = pyar.schema(
    [
        ("adsh", pyar.string()),  # accession. 행의 키
        ("cik", pyar.int64()),
        ("name", pyar.string()),
        ("sic", pyar.string()),  # 앞자리 0이 있다. 숫자로 만들지 않는다
        ("form", pyar.string()),
        ("period", pyar.date32()),
        ("fy", pyar.int32()),
        ("fp", pyar.string()),
        ("filed", pyar.date32()),  # PIT의 축
        ("fye", pyar.string()),  # MMDD. 역시 앞자리 0이 있다
        ("prevrpt", pyar.bool_()),
        ("countryba", pyar.string()),
        ("former", pyar.string()),
        ("changed", pyar.date32()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),  # 분기 태그 (2018q4)
    ]
)


# --- midas_security_daily (03 §4.8, 07_midas_unused_columns.md §8) -----------
# 19컬럼 중 처음엔 순위 넷만 뽑았다. 나머지 12개(호가 미시구조 지표)는
# 2026-09-23 조사로 "쓸 수 있다"고 판정돼 여기서 더한다 — 새로 받을 것은
# 없다, 이미 raw/ 에 있는 619MB 안에서 뽑는다.
# rank 값 형식이 연도마다 "1" / "1.0" 으로 달라 숫자로 파싱한다. 12개 칸도
# Cancels 처럼 같은 흔들림이 있다("143073" vs "129703.0", 2026-09-23 스모크
# 확인) — 같은 방식(DOUBLE로 받고 내림)으로 다룬다.
#
# **``('000)`` 칸은 원천 값(천 단위)을 그대로 두고 칸 이름에 ``_k``를 붙인다.**
# ×1000 해서 주식 수로 바꾸지 않는다 — 원시값과 이벤트만 저장하고 조정은
# 읽을 때 계산한다는 원칙(03 §1, ``90_collection_design`` §2)을 단위 변환에도
# 그대로 적용한다. 원천 자체가 이미 부동소수점 잡음을 갖고 있어서
# (예: ``LitVol('000)`` 원문이 ``822.3989999999999``) DOUBLE로 받는 것이
# 원문을 제일 그대로 옮기는 방법이다 — DECIMAL로 반올림하면 원문에 없던
# 정밀도를 만들게 된다.
#
# **``Hidden``·``HiddenVol('000)``은 음수가 나올 수 있다.** SEC 정의가
# ``SIP 체결 − 직접피드 체결``이라 두 피드의 타이밍 불일치로 드물게(0.001%
# 미만) 음수가 난다 — 결함이 아니라 정의가 그렇다. 버리거나 0으로 바꾸지
# 않는다.
#
# 나머지 여섯 칸(``Cancels``·``LitTrades``·``Hidden``·``TradesForHidden``·
# ``OddLots``·``TradesForOddLots``)은 이미 건수(count)라 단위 접미사가 없다.

MIDAS_SECURITY_DAILY_ARROW = pyar.schema(
    [
        ("date", pyar.date32()),
        ("ticker", pyar.string()),
        ("security_type", pyar.string()),  # Stock | ETF
        ("mcap_rank", pyar.int32()),  # 일별 횡단면 decile
        ("turn_rank", pyar.int32()),
        ("volatility_rank", pyar.int32()),
        ("price_rank", pyar.int32()),
        ("lit_vol_k", pyar.float64()),  # LitVol('000). Trades - Hidden 체결량
        ("order_vol_k", pyar.float64()),  # OrderVol('000). add order 주문량 합
        ("hidden", pyar.int64()),  # Hidden. 숨은 주문 체결 건수. 음수 가능
        ("trades_for_hidden", pyar.int64()),  # TradesForHidden. Hidden Rate 분모
        ("hidden_vol_k", pyar.float64()),  # HiddenVol('000). 음수 가능
        ("trade_vol_for_hidden_k", pyar.float64()),  # TradeVolForHidden('000)
        ("cancels", pyar.int64()),  # Cancels. 전체·부분 취소 메시지 건수
        ("lit_trades", pyar.int64()),  # LitTrades. Trades - Hidden 체결 건수
        ("odd_lots", pyar.int64()),  # OddLots. 소량(oddlot) 체결 건수
        ("trades_for_odd_lots", pyar.int64()),  # TradesForOddLots. Oddlot Rate 분모
        ("odd_lot_vol_k", pyar.float64()),  # OddLotVol('000)
        ("trade_vol_for_odd_lots_k", pyar.float64()),  # TradeVolForOddLots('000)
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),
    ]
)


# --- ftd_fails (01_sec_ftd.md) -----------------------------------------------
# SEC 반월 CNS Fails-to-Deliver 원문을 정규화한 것. **`settlement_date`는 결제일이지
# 거래일이 아니다** — 결제 주기가 T+2에서 T+1로 바뀌었어도 이 표에는 단서가 없다
# (01 §2). `price`는 그 **결제일 직전 거래일**의 종가라 그 자체로는 어느 거래일
# 거래에서 나온 값인지 못 센다 — 참고값이지 1차 가격 계열이 아니다. 그래서
# `prices_daily`(decimal128)와 달리 float64로 둔다. 빈 값이 "." 로 온다(01 §2.1).
#
# 파일 끝에 붙는 Trailer 두 줄(행 수·총 주식 수)은 `settlement_date`가 8자리
# 숫자가 아니라서 여기 안 들어온다 — `sources/sec_ftd.py`의 파서가 그 칸으로 가른다.

FTD_FAILS_ARROW = pyar.schema(
    [
        ("settlement_date", pyar.date32()),
        ("cusip", pyar.string()),
        ("symbol", pyar.string()),
        ("quantity", pyar.int64()),  # QUANTITY (FAILS). 그날 미결제 실패 주식 수
        ("description", pyar.string()),
        ("price", pyar.float64()),  # 결제일 직전 거래일 종가. 빈 값은 null (01 §2.1)
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),  # 반월 태그 (예: 202608b)
    ]
)


# --- cusip_symbol_pit (01_sec_ftd.md §6, 02_sec_13f.md §6) -------------------
# FTD 로 만든 CUSIP<->심볼 PIT 맵. 13F(``INFOTABLE``의 CUSIP)를 유니버스 심볼에
# 붙이는 다리다. **일대일이 아니다** — CUSIP 하나에 심볼이 여럿(티커 변경)이거나
# 심볼 하나에 CUSIP 이 여럿(합병·재상장·액면병합)이다(01 §6.1). 그래서 맵은
# `(CUSIP) -> 심볼`이 아니라 **`(CUSIP, 심볼)` 쌍마다 관측 구간**을 남긴다.
#
# `first_seen`·`last_seen`은 그 쌍이 실제로 나타난 결제일의 최소·최대다. 오늘자
# 맵 한 벌로 과거를 매기지 않는다 — FTD는 반월마다 결제일을 주므로 이 표 자체가
# PIT다. 쓰는 쪽은 `first_seen <= 기준일 <= last_seen` 또는
# `universe/build.py`의 `TICKER_PIT_JOIN`과 같은 ASOF 조인으로 기준일에 맞는
# 쌍을 고른다.

CUSIP_SYMBOL_PIT_ARROW = pyar.schema(
    [
        ("cusip", pyar.string()),
        ("symbol", pyar.string()),
        ("first_seen", pyar.date32()),
        ("last_seen", pyar.date32()),
        ("n_settlement_dates", pyar.int32()),  # 이 쌍이 나온 결제일 수
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),  # ftd_fails 스냅샷에서 만들었다는 표시
    ]
)


# --- thirteenf_submissions · inst_holdings_q (02_sec_13f.md) -----------------
# SEC Form 13F(기관 보유). ``filing_date``가 PIT의 축이고 ``period_of_report``는
# 보유 기준일(분기말)이다 — 파일 이름의 기간이 아니다. 한 파일 안에
# ``period_of_report``가 25~100개 섞여 있다(연구 §4.2). ``VALUE``는 안 담는다 —
# 단위(천 달러 -> 달러)가 도중에 바뀌는데 경계를 못 쟀다(연구 §4.1).
#
# ``thirteenf_submissions``는 SUBMISSION.tsv를 그대로 정규화한 것이다(정정 대체
# **전**). ``n_rows``는 그 accession의 INFOTABLE 원본 행 수(필터 전)라
# ``LAG_13F``·부분 정정 판정에 같이 쓴다.

THIRTEENF_SUBMISSIONS_ARROW = pyar.schema(
    [
        ("accession", pyar.string()),
        ("filing_date", pyar.date32()),  # PIT의 축
        ("submission_type", pyar.string()),  # 13F-HR | 13F-HR/A | 13F-NT | 13F-NT/A
        ("filer_cik", pyar.int64()),
        ("period_of_report", pyar.date32()),  # 보유 기준일(분기말)
        ("is_amendment", pyar.bool_()),  # submission_type 이 '/A'로 끝난다
        ("n_rows", pyar.int64()),  # 그 accession의 INFOTABLE 원본 행 수(필터 전)
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),  # 원문 파일의 기간 태그 (2018q4 | 01jun2026-31aug2026)
    ]
)

# ``inst_holdings_q``는 정정 대체·13F-NT 제외·OTHERMANAGER 중복 제거를 거친
# 종목×보고기준일 요약이다(``sources/sec_13f.py`` docstring이 규칙 전체를 갖고
# 있다). 전량을 한 번에 읽어 만들므로 ``source_rev``는 반월이 아니라
# ``13f:<N>periods``처럼 합쳐서 적는다 — ``cusip_symbol_pit``와 같은 관례다.

INST_HOLDINGS_Q_ARROW = pyar.schema(
    [
        ("cusip", pyar.string()),
        ("period_of_report", pyar.date32()),
        ("n_holders", pyar.int32()),  # 그 CUSIP을 SH·PUTCALL 빈 값으로 보유한 filer 수
        ("shares_total", pyar.int64()),  # 공동 보유 중복 제거 후 보유 주식 수 합
        ("n_filers_total_that_period", pyar.int32()),  # 그 분기 전체 13F-HR filer 수
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),  # "13f:<N>periods"
    ]
)


# --- listing_snapshots (03 §4.9) ---------------------------------------------
# Wayback 이 뜬 nasdaqtrader 심볼 디렉터리. is_etf·test_issue 의 PIT 원천이다
# (dolt symbol 은 PK가 act_symbol 하나뿐이라 오늘 값만 있다 — 03 §5.4).
#
# as_of 는 파일이 스스로 밝힌 "File Creation Time" 이다. 아카이브 timestamp 가
# 아니다 (03 §3).

LISTING_SNAPSHOTS_ARROW = pyar.schema(
    [
        ("as_of", pyar.date32()),
        ("as_of_time", pyar.timestamp("us")),  # 거래소 현지 시각. tz 표기가 없다
        ("kind", pyar.string()),  # nasdaqlisted | otherlisted
        ("snapshot", pyar.string()),  # Wayback timestamp
        ("symbol", pyar.string()),
        ("security_name", pyar.string()),
        ("exchange", pyar.string()),
        ("market_category", pyar.string()),
        ("is_etf", pyar.bool_()),  # 옛 파일에 컬럼이 없으면 null
        ("test_issue", pyar.bool_()),
        ("financial_status", pyar.string()),
        ("round_lot_size", pyar.int32()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),  # 원문 파일 이름
    ]
)


# --- insider_trans · insider_owners (03 §4.10) --------------------------------
# 분기 내부자 거래 데이터셋(Form 3·4·5) ZIP의 10개 TSV 중 셋만 쓴다:
# SUBMISSION(공시 메타) · NONDERIV_TRANS/DERIV_TRANS(거래) · REPORTINGOWNER(신고인).
# FOOTNOTES·*_HOLDING·OWNER_SIGNATURE 는 raw/ 에 두고 안 뽑는다.
#
# **PIT의 축은 `filing_date`다.** `trans_date`(거래일)와 며칠에서 몇 달까지
# 벌어진다 — 거래일 기준으로 피쳐를 만들면 공시 전 정보를 쓰는 셈이 된다.
#
# 파생(옵션·RSU)과 비파생을 한 장에 담고 `is_derivative`로 가른다. 파생에만
# 있는 컬럼 셋(행사가·기초주식수·만기)은 비파생 행에서 null이다.

INSIDER_TRANS_ARROW = pyar.schema(
    [
        ("accession", pyar.string()),
        ("is_derivative", pyar.bool_()),
        ("trans_sk", pyar.int64()),  # 원천의 대리키. 위 둘과 합쳐 행을 가른다
        ("issuer_cik", pyar.int64()),
        ("issuer_symbol", pyar.string()),
        ("doc_type", pyar.string()),  # 3 | 4 | 5 | 3/A | 4/A | 5/A
        ("filing_date", pyar.date32()),  # PIT의 축
        ("period_of_report", pyar.date32()),
        ("security_title", pyar.string()),
        ("trans_date", pyar.date32()),
        ("trans_code", pyar.string()),  # P 매수 · S 매도 · A 수여 · F 세금 · M 행사 …
        ("trans_form_type", pyar.string()),
        ("equity_swap_involved", pyar.bool_()),
        ("trans_shares", pyar.float64()),
        ("trans_pricepershare", pyar.float64()),
        ("acquired_disposed", pyar.string()),  # A | D — 방향이다
        ("shares_owned_following", pyar.float64()),
        ("direct_indirect", pyar.string()),  # D | I
        ("conv_exercise_price", pyar.float64()),  # 파생만
        ("underlying_shares", pyar.float64()),  # 파생만
        ("expiration_date", pyar.date32()),  # 파생만
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),  # 분기 태그 (2018q4)
    ]
)

# 신고인은 공시 하나에 여럿이다 (2018q4에 최대 10명). 거래 표에 붙이면 행이
# 곱해지므로 따로 둔다. `relationship`은 원천 문자열 그대로 남긴다 —
# 쉼표로 끊긴 것("Director,Officer")과 붙어 온 것("DirectorOther")이 섞여 있다.

INSIDER_OWNERS_ARROW = pyar.schema(
    [
        ("accession", pyar.string()),
        ("owner_cik", pyar.int64()),
        ("owner_name", pyar.string()),
        ("relationship", pyar.string()),  # 원천 문자열
        ("is_director", pyar.bool_()),
        ("is_officer", pyar.bool_()),
        ("is_ten_percent_owner", pyar.bool_()),
        ("is_other", pyar.bool_()),
        ("officer_title", pyar.string()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),
    ]
)


# --- filings_index · company_meta (03 §4.11·§4.12) ---------------------------
# submissions.zip. `filings_sub`(분기 재무 데이터셋)가 재무제표를 낸 공시만
# 담는 데 비해 이쪽은 **모든 공시**다 — 8-K·13D·S-1까지 날짜가 나온다.
#
# `acceptance_datetime`을 날짜로 깎지 않는다. 장 마감 뒤 접수된 공시는 그날
# 종가에 못 쓴다. 날짜만 남기면 그 판단을 영영 못 한다.

FILINGS_INDEX_ARROW = pyar.schema(
    [
        ("cik", pyar.int64()),
        ("accession", pyar.string()),
        ("form", pyar.string()),
        ("filing_date", pyar.date32()),
        ("report_date", pyar.date32()),
        ("acceptance_datetime", pyar.timestamp("us", tz="UTC")),
        ("act", pyar.string()),
        ("file_number", pyar.string()),
        ("items", pyar.string()),  # 8-K 항목 번호. 쉼표로 여럿
        ("core_type", pyar.string()),
        ("primary_document", pyar.string()),
        ("is_xbrl", pyar.bool_()),
        ("is_inline_xbrl", pyar.bool_()),
        ("size", pyar.int64()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),  # <파일>:<바이트> — 크기가 변경 신호다
    ]
)

# 발행사 한 줄. **현재값이다 — PIT가 아니다.** `former_names`만 이력을 갖는다
# (JSON 문자열 그대로 둔다). 업종 PIT는 `filings_sub`의 `sic`을 쓴다.

COMPANY_META_ARROW = pyar.schema(
    [
        ("cik", pyar.int64()),
        ("name", pyar.string()),
        ("entity_type", pyar.string()),
        ("sic", pyar.string()),
        ("sic_description", pyar.string()),
        ("category", pyar.string()),  # Large accelerated filer …
        ("fiscal_year_end", pyar.string()),  # MMDD
        ("state_of_incorporation", pyar.string()),
        ("ein", pyar.string()),
        ("tickers", pyar.string()),  # 쉼표로 여럿. 현재 매핑이다
        ("exchanges", pyar.string()),
        ("former_names", pyar.string()),  # 원천 JSON 그대로
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),
    ]
)


# --- trading_calendar (04 C5) ------------------------------------------------
# exchange_calendars 를 그대로 굳힌다. 라이브러리 판이 바뀌면 과거 휴장일 판정이
# 조용히 달라지므로 `source_rev`에 버전을 박는다.

TRADING_CALENDAR_ARROW = pyar.schema(
    [
        ("date", pyar.date32()),
        ("exchange", pyar.string()),
        ("close_local", pyar.time64("us")),  # 거래소 현지 시각
        ("is_early_close", pyar.bool_()),  # 13:00 마감. 거래량이 절반인 것이 정상이다
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),  # exchange_calendars <버전>
    ]
)


# --- macro_series (04 C5) ----------------------------------------------------
# FRED/ALFRED. **`realtime_start`가 PIT의 축이다** — 그 값이 공개된 날이다.
# 같은 `(series_id, date)`에 값이 여럿 있는 것이 정상이고 개정 이력이 그것이다.
# 기준일 T의 값 = `realtime_start <= T` 중 최신. 재무의 `filed`와 같은 규칙이다.

MACRO_SERIES_ARROW = pyar.schema(
    [
        ("series_id", pyar.string()),
        ("axis", pyar.string()),  # 금리·유가·환율·신용·변동성·물가·고용·생산·통화·지수
        ("date", pyar.date32()),  # 관측 기간
        ("realtime_start", pyar.date32()),  # PIT의 축
        ("value", pyar.float64()),  # 원천이 "."를 주면 null이다 (휴일·미발표)
        ("observed_at", pyar.timestamp("us", tz="UTC")),
        ("source_rev", pyar.string()),
    ]
)


# --- index_constituents (04 C5) ----------------------------------------------
# Wikipedia 리비전. `as_of`가 그 리비전 시각이고 `revid`가 버전 식별자다 (03 §3).
#
# **Wikipedia 반영 지연은 측정하지 않았다** (00 §의 "아직 모르는 것"). 편입·제외
# 실제 발효일과 문서 수정 시각이 다를 수 있으므로 이벤트 스터디에 쓸 때 본다.

INDEX_CONSTITUENTS_ARROW = pyar.schema(
    [
        ("index_id", pyar.string()),  # SP500
        ("as_of", pyar.timestamp("us", tz="UTC")),  # 리비전 시각
        ("revid", pyar.int64()),
        ("symbol", pyar.string()),
        ("security", pyar.string()),
        ("gics_sector", pyar.string()),
        ("gics_sub_industry", pyar.string()),
        ("cik", pyar.string()),  # 앞자리 0이 있다. 문자열로 둔다
        ("observed_at", pyar.timestamp("us", tz="UTC")),
    ]
)


# --- short_volume (03 §4.16, 04 C7) ------------------------------------------
# FINRA regsho daily. **off-exchange 공개 거래만이다 — 전체 시장이 아니다.**
# 분모를 시장 전체(prices_daily.volume)로 잡으면 비율이 틀린다.
#
# 거래량이 정수가 아니다. 최신 파일은 12,224행 중 7,801행에 소수점이 있다
# (연구 §2.3). int64로 받으면 거기서 깨진다.

SHORT_VOLUME_ARROW = pyar.schema(
    [
        ("date", pyar.date32()),
        ("symbol", pyar.string()),  # FINRA는 class를 BF.A 로 쓴다. 나스닥 규약과 다르다
        ("short_volume", pyar.float64()),
        ("short_exempt_volume", pyar.float64()),  # 2018 이전 파일에 없다 → null
        ("total_volume", pyar.float64()),
        ("market", pyar.string()),  # venue 목록이다 ("B,Q,N"). 단일 코드가 아니다
        ("observed_at", pyar.timestamp("us", tz="UTC")),
    ]
)


# --- earnings_calendar (03 §4.17, 04 C7) -------------------------------------
# Nasdaq 실적 캘린더. **`marketCap`은 안 담는다** — 과거 행에도 오늘 값이
# 들어 있다 (01 §2.3). 컬럼 단위로 as-of를 봐야 하는 원천이다.
#
# `time_code`가 과거 구간에서는 전부 `time-not-supplied`라 **장전·장후를 못
# 가른다.** 발표 시각이 필요하면 `filings_index`의 8-K 2.02 `acceptance_datetime`
# 을 쓴다 (03 §4.11).

EARNINGS_CALENDAR_ARROW = pyar.schema(
    [
        ("date", pyar.date32()),  # 캘린더 날짜. 응답의 asOf와 같아야 한다
        ("symbol", pyar.string()),
        ("name", pyar.string()),
        ("eps", pyar.float64()),  # 괄호가 음수다 — ($0.02)는 -0.02
        ("eps_forecast", pyar.float64()),
        ("surprise_pct", pyar.float64()),
        ("n_estimates", pyar.int32()),
        ("fiscal_quarter_ending", pyar.string()),  # Dec/2023
        ("fiscal_period_end", pyar.date32()),  # 그 달 말일로 푼 것
        ("time_code", pyar.string()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
    ]
)


# --- nasdaq_analyst_estimates (source_expansion 04·99 §3.4·§4 순번 4) --------
# Nasdaq `analyst/{symbol}/earnings-forecast`. **전진 축적 전용이다** — 기준
# 시각(`asOf`)이 없고, 같은 원천의 `historicalConsensus`도 13개월뿐이라 과거를
# 복원할 길이 없다. 그래서 `observed_at`이 이 표의 유일한 PIT 축이고, **derive를
# 돌린 시각이 아니라 그 심볼·주를 실제로 받은 시각**(raw JSON에 같이 적어 둔
# `fetched_at`)을 담는다 — earnings_calendar 로더가 "지금"으로 두는 것과 다르다.
#
# 실측(2026-09-24, sj2-server, AAPL): `data.quarterlyForecast`·`data.yearlyForecast`
# 아래 `rows`에 `fiscalEnd`("Sep 2026")·`consensusEPSForecast`·`highEPSForecast`·
# `lowEPSForecast`·`noOfEstimates`·`up`·`down`이 숫자 그대로 온다(문자열 아님).
# 같은 `fiscalEnd`가 분기·연간 두 구간에 같이 나올 수 있어(AAPL "Sep 2026"·
# "Sep 2027") `period_type`이 유일성 키에 들어간다.
#
# **분석 커버리지가 없는 심볼도, 존재하지 않는 심볼도 HTTP 200이다**
# (실측: `ATER`는 `quarterlyForecast: null` — 커버리지 없음. `ZZZZZ`는
# `data: null`에 `status.rCode: 400` — 심볼 없음). 둘 다 실패가 아니라 0행으로
# 판단한다 — 재시도해도 안 바뀌는 응답을 실패로 세면 영원히 재시도만 한다.
#
# `targetprice`(목표주가·매수/보유/매도 수)·`ratings`(의견·애널리스트 명단)도
# 같은 원천에서 필드가 확인됐지만(04 §2), `historicalConsensus`가 종목마다
# 같은 13개월인지·`upgradesDowngrades`가 언제 차는지가 아직 미확인이라(99 §3.4
# 12·13번) 이번에는 derive하지 않는다 — raw만 남겨 두면 나중에 다시 뽑을 수 있다.

NASDAQ_ANALYST_ESTIMATES_ARROW = pyar.schema(
    [
        ("collected_week", pyar.date32()),  # raw 파티션의 ISO 주 월요일
        ("symbol", pyar.string()),
        ("period_type", pyar.string()),  # 원문 하위 키 그대로 (quarterlyForecast 등)
        ("fiscal_end_raw", pyar.string()),  # 원문 그대로 ("Sep 2026")
        ("fiscal_end", pyar.date32()),  # 그 달 말일로 푼 것. 못 풀면 null
        ("consensus_eps_forecast", pyar.float64()),
        ("high_eps_forecast", pyar.float64()),
        ("low_eps_forecast", pyar.float64()),
        ("n_estimates", pyar.int32()),
        ("up", pyar.int32()),  # 최근 4주 상향 수정 건수
        ("down", pyar.int32()),  # 최근 4주 하향 수정 건수
        ("observed_at", pyar.timestamp("us", tz="UTC")),  # 그 심볼을 받은 실제 시각
    ]
)


# --- dolt_eps_estimates · dolt_sales_estimates (source_expansion 10) ------------
# DoltHub `earnings` 의 `eps_estimate`·`sales_estimate`. 주간 관측, 2017-10-26~.
# clone 은 2026-09-18 부터 `us-daily` 가 매일 당기고 있다 — 여기서는 굳히기만 한다.
#
# **`date` 는 관측일이지 알 수 있던 시각이 아니다.** PIT 축은 `committed_at`
# (그 관측일의 행이 저장소에 마지막으로 더해지거나 고쳐진 커밋 시각, UTC)이다.
# 2021-04-25 까지의 관측일은 2021-04-21~26 에 한꺼번에 올라와 `committed_at` 이
# 몇 년 뒤다 — 그 구간을 쓰려면 쓰는 쪽이 여유를 따로 정하고 근거를 적는다.
#
# **분할을 소급하지 않은 값이다** (AAPL 2020-08-30 12.92 → 09-06 3.23).
# **Nasdaq 추정치와 이어 붙이지 않는다** — 같은 주·같은 회계연도인데 5% 이내로
# 맞는 종목이 73%뿐이다. 그래서 `nasdaq_analyst_estimates` 와 표를 나눈다.

_EPS = pyar.decimal128(7, 2)


def _dolt_estimates_schema(value: pyar.DataType, *, recent: bool) -> pyar.Schema:
    return pyar.schema(
        [
            ("date", pyar.date32()),  # 관측일
            ("symbol", pyar.string()),
            ("period", pyar.string()),  # Current/Next × Quarter/Year
            ("period_end_date", pyar.date32()),
            ("consensus", value),
            *([("recent", value)] if recent else []),
            ("n_estimates", pyar.int16()),
            ("high", value),
            ("low", value),
            ("year_ago", value),
            ("committed_at", pyar.timestamp("us", tz="UTC")),  # PIT 축
            ("observed_at", pyar.timestamp("us", tz="UTC")),
            ("source_rev", pyar.string()),  # dolt 커밋 해시
        ]
    )


DOLT_EPS_ESTIMATES_ARROW = _dolt_estimates_schema(_EPS, recent=True)
DOLT_SALES_ESTIMATES_ARROW = _dolt_estimates_schema(pyar.int64(), recent=False)


# --- 유니버스 v2 표 넷 (설계 20261006_universe_v2/02 §2) ---------------------------
# v1(universe_daily·listing_snapshots)과 **섞지 않는다.** v2 입력은 이 표에만 쓴다.
#
# ``listing_snapshots_v2`` 는 listing_snapshots 와 열이 같다. Wayback 원문에 **매일 받는
# nasdaqtrader 원문**(raw/nasdaqtrader/symdir)을 더해 만든다.

LISTING_SNAPSHOTS_V2_ARROW = LISTING_SNAPSHOTS_ARROW

# ``security_segments``: 심볼 재사용을 가른 종목 구간. 키는 (symbol, segment_no, view).
# ``view=pit`` 은 ``usable_from`` 부터 쓰는 판정용, ``view=post`` 는 사건일부터 쓰는
# 진단용이다(사후 정정을 알아야 해서 판정에 못 쓴다). 첫 구간(``SYMBOL#1``)은
# ``event_date``·``known_at``·``usable_from`` 이 비고 ``seg_start`` 도 비어 있다.

SECURITY_SEGMENTS_ARROW = pyar.schema(
    [
        ("symbol", pyar.string()),
        ("segment_no", pyar.int32()),
        ("security_id", pyar.string()),  # SYMBOL#segment_no
        ("view", pyar.string()),  # pit | post
        ("seg_start", pyar.date32()),  # 구간 시작(사건일). 첫 구간은 null
        ("seg_end", pyar.date32()),  # 구간 마지막 날(다음 사건일 전날). 열려 있으면 null
        ("event_date", pyar.date32()),  # 새 가격 계열이 시작한 날
        ("known_at", pyar.date32()),  # 그 분리를 알 수 있었던 날
        ("usable_from", pyar.date32()),  # known_at 다음 거래일. pit 에서 이 날부터 쓴다
        ("split_reason", pyar.string()),  # G_corr | G_dorm | G_gap252 | S_dorm
        ("identified", pyar.bool_()),  # 보강 신호가 있어 옛 구간의 cik·이름을 무효로 두나
        ("cik", pyar.int64()),  # 구간 첫 가격일의 cik. 참고용
        ("cik_known_at", pyar.date32()),  # 그 cik 를 붙일 수 있게 된 날(지도 스냅샷일)
        ("cusip6", pyar.string()),  # 구간 시작 무렵의 CUSIP 앞 6자리. 참고용
        ("rule_version", pyar.string()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
    ]
)

# ``security_master``: 구간별 증권 종류. 키는 (security_id, valid_from). 월 첫 거래일마다 판정한
# 것을 같은 판정이 이어지는 동안 한 행으로 묶었다. ``valid_to`` 는 **포함하지 않는** 끝이다.

SECURITY_MASTER_ARROW = pyar.schema(
    [
        ("security_id", pyar.string()),
        ("valid_from", pyar.date32()),
        ("valid_to", pyar.date32()),  # 다음 판정 시작(미포함). 열려 있으면 null
        ("issuer_kind", pyar.string()),  # operating | registered_fund | bdc | spac | unknown
        ("security_type", pyar.string()),
        ("include", pyar.bool_()),
        ("reason_code", pyar.string()),
        ("source_code", pyar.string()),
        ("rule_version", pyar.string()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
    ]
)

# ``universe_daily_v2``: 키는 (date, security_id). 그날 가격이 있는 (심볼, 구간)마다 한 행이다.
# 멤버십은 달 단위로 정하고(달 M 은 달 M-1 통계), 구간이 달 중간에 새로 알려지면 그 구간은
# 그 달에 판정하지 않는다(``segment_not_judged``).

UNIVERSE_DAILY_V2_ARROW = pyar.schema(
    [
        ("date", pyar.date32()),
        ("symbol", pyar.string()),
        ("security_id", pyar.string()),
        ("cik", pyar.int64()),  # 판정한 달의 구간 cik(무효로 둔 것은 null)
        ("security_type", pyar.string()),
        ("in_universe", pyar.bool_()),
        ("exclusion_reason", pyar.string()),  # 멤버면 null
        ("rule_version", pyar.string()),
        ("observed_at", pyar.timestamp("us", tz="UTC")),
    ]
)


ARROW_SCHEMAS: dict[str, pyar.Schema] = {
    "prices_daily": PRICES_DAILY_ARROW,
    "corp_actions": CORP_ACTIONS_ARROW,
    "fundamentals": FUNDAMENTALS_ARROW,
    "short_interest": SHORT_INTEREST_ARROW,
    "universe_daily": UNIVERSE_DAILY_ARROW,
    "volatility_daily": VOLATILITY_DAILY_ARROW,
    "filings_sub": FILINGS_SUB_ARROW,
    "midas_security_daily": MIDAS_SECURITY_DAILY_ARROW,
    "listing_snapshots": LISTING_SNAPSHOTS_ARROW,
    "insider_trans": INSIDER_TRANS_ARROW,
    "insider_owners": INSIDER_OWNERS_ARROW,
    "filings_index": FILINGS_INDEX_ARROW,
    "company_meta": COMPANY_META_ARROW,
    "trading_calendar": TRADING_CALENDAR_ARROW,
    "macro_series": MACRO_SERIES_ARROW,
    "index_constituents": INDEX_CONSTITUENTS_ARROW,
    "short_volume": SHORT_VOLUME_ARROW,
    "earnings_calendar": EARNINGS_CALENDAR_ARROW,
    "ftd_fails": FTD_FAILS_ARROW,
    "cusip_symbol_pit": CUSIP_SYMBOL_PIT_ARROW,
    "nasdaq_analyst_estimates": NASDAQ_ANALYST_ESTIMATES_ARROW,
    "dolt_eps_estimates": DOLT_EPS_ESTIMATES_ARROW,
    "dolt_sales_estimates": DOLT_SALES_ESTIMATES_ARROW,
    "thirteenf_submissions": THIRTEENF_SUBMISSIONS_ARROW,
    "inst_holdings_q": INST_HOLDINGS_Q_ARROW,
    "listing_snapshots_v2": LISTING_SNAPSHOTS_V2_ARROW,
    "security_segments": SECURITY_SEGMENTS_ARROW,
    "security_master": SECURITY_MASTER_ARROW,
    "universe_daily_v2": UNIVERSE_DAILY_V2_ARROW,
}

FRAME_SCHEMAS: dict[str, pa.DataFrameSchema] = {
    "prices_daily": PRICES_DAILY,
}
