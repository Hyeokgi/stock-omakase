# -*- coding: utf-8 -*-
# ==========================================================================
# 🩺 HYEOKS 네이버 의존 지점 진단기 (개편 전/후 비교용)
# --------------------------------------------------------------------------
# 목적: 시스템이 네이버에서 긁어오는 모든 지점을 한 번에 호출해보고, 단순 HTTP 200이
#       아니라 "우리가 실제로 파싱해 쓰는 값이 나오는가"까지 확인한다.
#       (200인데 껍데기만 오는 경우가 가장 위험하다 — 조용한 실패)
# 사용:
#   python hyeoks_naver_healthcheck.py                 → 진단 실행 후 결과 출력
#   python hyeoks_naver_healthcheck.py --save-baseline → 현재 상태를 정상 기준선으로 저장
#   python hyeoks_naver_healthcheck.py --compare       → 저장된 기준선과 비교(개편 후 회귀 탐지)
# 종료코드: 기능 단위 장애/품질 실패 1, 원천 통과 0. 구 HTML 단독 실패는 대체 성공 시 정보.
# ==========================================================================
import sys, io, json, time, argparse, datetime, os
import requests
from bs4 import BeautifulSoup
import xml.etree.ElementTree as ET
import urllib3
from naver_membership import fetch_members

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8', errors='replace')

KST = datetime.timezone(datetime.timedelta(hours=9))
BASELINE_PATH = "naver_healthcheck_baseline.json"

SESSION = requests.Session()
SESSION.headers.update({
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 '
                  '(KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36',
    'Accept': 'application/json, text/plain, */*',
    'Referer': 'https://finance.naver.com/',
})

# 심각도 — 깨졌을 때 시스템에 미치는 영향
FATAL = "치명적"    # 이게 깨지면 채널/게이트가 통째로 무력화됨
MAJOR = "중요"      # 핵심 판단 근거가 비어버림
MINOR = "보통"      # 표시·부가정보가 비는 수준


# ── 개별 점검 함수: (성공여부, 측정치 문자열) 을 반환 ──────────────────────

def _get(url, encoding=None, timeout=10):
    r = SESSION.get(url, timeout=timeout)
    r.raise_for_status()
    if encoding:
        return BeautifulSoup(r.content, 'html.parser', from_encoding=encoding)
    return r


def chk_frgn():
    """외국인·기관 수급 (V2 수급점수의 근간)"""
    soup = _get("https://finance.naver.com/item/frgn.naver?code=005930", 'euc-kr')
    rows = [tr for tr in soup.select("table.type2 tr")
            if len(tr.select("td")) >= 7 and tr.select("td")[0].text.strip().replace('.', '').isdigit()]
    return len(rows) >= 5, f"일자행 {len(rows)}개"


def chk_frgn_detail_json():
    """수급 JSON 1순위 — 신규 PC 사이트가 실제로 쓰는 경로.
    ⚠️ tradeType 은 반드시 KRX. NXT 는 대체거래소 체결분만이라 값이 전혀 다르다."""
    d = _get("https://stock.naver.com/api/domestic/detail/005930/trend"
             "?tradeType=KRX&startIdx=0&pageSize=20").json()
    need = {'foreignerPureBuyQuant', 'organPureBuyQuant', 'closePrice', 'bizdate'}
    ok = isinstance(d, list) and len(d) >= 5 and need.issubset(set(d[0].keys()))
    return ok, f"{len(d) if isinstance(d, list) else 0}일치"


def chk_frgn_json():
    """외국인·기관 수급 JSON 폴백 — HTML과 값이 완전히 동일함이 실측 검증됨"""
    d = _get("https://m.stock.naver.com/api/stock/005930/trend").json()
    need = {'foreignerPureBuyQuant', 'organPureBuyQuant', 'closePrice'}
    ok = len(d) >= 5 and need.issubset(set(d[0].keys()))
    return ok, f"{len(d)}일치"


def chk_theme():
    """테마 순위 — 주도테마·대장주 판별"""
    soup = _get("https://finance.naver.com/sise/theme.naver", 'cp949')
    table = soup.find('table', {'class': 'theme_area'}) or soup.find('table', {'class': 'type_1'})
    if not table:
        return False, "테마 테이블 없음"
    names = [a.text.strip() for tr in table.find_all('tr')
             for tds in [tr.find_all('td')] if len(tds) > 1
             for a in [tds[0].find('a')] if a]
    return len(names) >= 10, f"테마 {len(names)}개"


def chk_theme_json():
    """테마 순위 JSON 대체재 — rankings v2 등락률 순(omakase.fetch_theme_list_json 과 같은 경로).
    구 `market/theme/list` 는 2026-11-06 에 404 로 사라졌다."""
    d = _get("https://stock.naver.com/api/stockSecurity/rankings/v2/domestic/themes?sortType=changeRate&size=100&period=daily").json()
    items = d.get('items') if isinstance(d, dict) else None
    if not isinstance(items, list) or not items:
        return False, "빈 목록"
    need = {'code', 'name', 'changeRate'}
    return need.issubset(set(items[0].keys())), f"테마 {len(items)}개(첫 페이지)"


def chk_theme_detail():
    """테마 구성종목 — 현재 코드는 테마 상세 HTML의 type_5 표를 5종목까지 읽는다"""
    soup = _get("https://finance.naver.com/sise/sise_group_detail.naver?type=theme&no=205", 'cp949')
    t = soup.find('table', {'class': 'type_5'})
    if not t:
        return False, "type_5 테이블 없음"
    n = sum(1 for tr in t.find_all('tr') if len(tr.find_all('td')) > 8 and tr.find_all('td')[0].find('a'))
    return n >= 3, f"구성종목 {n}개"


def chk_risk_pages():
    """위험종목 필터 — 관리/거래정지/투자경고 (조용한 실패 최대 위험 지점)"""
    srcs = [("관리종목", "https://finance.naver.com/sise/management.naver"),
            ("거래정지", "https://finance.naver.com/sise/trading_halt.naver"),
            ("투자경고", "https://finance.naver.com/sise/investment_alert.naver?type=warning")]
    counts = {}
    for label, url in srcs:
        try:
            soup = _get(url, 'cp949')
            codes = {a['href'].split('code=')[-1][:6] for a in soup.select("a[href*='code=']")
                     if 'code=' in a.get('href', '')}
            counts[label] = len(codes)
        except Exception:
            counts[label] = -1
    ok = counts.get("관리종목", 0) >= 20
    return ok, str(counts)


def chk_lastsearch():
    """검색상위"""
    soup = _get("https://finance.naver.com/sise/lastsearch2.naver", 'euc-kr')
    t = soup.find('table', {'class': 'type_5'})
    n = 0 if not t else sum(1 for tr in t.find_all('tr')
                            if len(tr.find_all('td')) >= 6 and tr.find_all('td')[0].text.strip().isdigit())
    return n >= 5, f"{n}종목"


def chk_mainnews():
    """주요뉴스"""
    soup = _get("https://finance.naver.com/news/mainnews.naver", 'cp949')
    n = len(soup.select('.articleSubject a'))
    return n >= 5, f"{n}건"


def chk_newslist():
    """뉴스 키워드 원천 ① — 모바일 JSON(m.stock).
    구 finance.naver.com/news/news_list.naver 는 302 → stock.naver.com/news/flashnews
    (JS 렌더 SPA)로 넘어가 정적 HTML 기사가 0건이 됐다(2026-11-16 이전 발생).
    필드명이 PC JSON 과 다르다: title→tit, officeHname→ohnm, articleId→aid."""
    d = _get("https://m.stock.naver.com/api/news/list?category=flashnews&pageSize=50&page=1").json()
    if not isinstance(d, list) or len(d) < 20:
        return False, f"{len(d) if isinstance(d, list) else '?'}건"
    if not all(str(x.get('tit') or '').strip() for x in d[:20]):
        return False, "tit 필드 누락"
    return True, f"{len(d)}건"


def chk_newslist_json():
    """시황 뉴스목록 JSON 폴백 (FLASHNEWS).
    ⚠️ 2026-11-23 이전 pageSize 상한이 50 → 20 으로 내려갔다(21 이상은 400 too_big).
    page 상한은 100. 허용 category 는 MAINNEWS · FLASHNEWS · RANKNEWS 뿐."""
    today = datetime.datetime.now(KST).strftime('%Y%m%d')
    d = _get(f"https://stock.naver.com/api/domestic/news/list"
             f"?category=FLASHNEWS&page=1&pageSize=20&date={today}").json()
    arts = (d or {}).get('articles') if isinstance(d, dict) else None
    return bool(arts) and len(arts) >= 20, f"{len(arts) if arts else 0}건"


def chk_itemnews():
    """종목별 뉴스 (AI 리포트 근거)"""
    soup = _get("https://finance.naver.com/item/news_news.naver?code=005930&page=1", 'euc-kr')
    n = len(soup.select('.title a'))
    return n >= 3, f"{n}건"


def chk_market_sum_json():
    """시가총액 JSON 폴백 (marketSum, 원 단위)"""
    d = _get("https://stock.naver.com/api/domestic/detail/005930/detail?codeType=KRX").json()
    ms = d.get('marketSum')
    return bool(ms) and float(ms) > 0, f"{int(float(ms or 0)/1e8):,}억"


def chk_itemnews_json():
    """종목별 뉴스 JSON 폴백 (clusters → items 로 한 겹 더 들어있음)"""
    d = _get("https://stock.naver.com/api/domestic/detail/news?itemCode=005930&page=1&pageSize=15").json()
    n = sum(len(c.get('items') or []) for c in (d.get('clusters') or []))
    return n >= 3, f"{n}건"


def chk_itemnews_prod_headers():
    """⚠️ 종목별 뉴스를 'analyst 가 실제로 쓰는 헤더'로 호출해본다.
    Referer 가 없으면 네이버가 뉴스 없는 6,390바이트 껍데기를 준다 —
    진단기 세션은 Referer 를 항상 붙이므로, 이 항목이 없으면 소비자 쪽 누락을 못 잡는다."""
    r = requests.get("https://finance.naver.com/item/news_news.naver?code=005930&page=1",
                     headers={'User-Agent': 'Mozilla/5.0', 'Referer': 'https://finance.naver.com/'},
                     verify=False, timeout=10)
    soup = BeautifulSoup(r.content, 'html.parser', from_encoding='cp949')
    n = len(soup.select('.title a'))
    return n >= 3, f"{n}건(len={len(r.content)})"


def chk_market_sum():
    """시가총액 (#_market_sum)"""
    soup = _get("https://finance.naver.com/item/main.naver?code=005930", 'cp949')
    em = soup.find('em', id='_market_sum')
    return em is not None and any(c.isdigit() for c in em.text), (em.text.strip()[:20] if em else "없음")


def chk_stock_basic():
    """현재가 API (스캐너 실시간 가격)"""
    j = _get("https://m.stock.naver.com/api/stock/005930/basic").json()
    return bool(j.get('closePrice')), f"종가 {j.get('closePrice')}"


def chk_index_basic():
    """지수 API"""
    j = _get("https://m.stock.naver.com/api/index/KOSPI/basic").json()
    return bool(j.get('closePrice')), f"KOSPI {j.get('closePrice')}"


def chk_index_price():
    """지수 일별 시세 (하락장 판정)"""
    d = _get("https://m.stock.naver.com/api/index/KOSDAQ/price?pageSize=20&page=1").json()
    return len(d) >= 20, f"{len(d)}일치"


def chk_fchart_stock():
    """일봉 XML — 백테스트 추적·거래일 캘린더의 뿌리"""
    root = ET.fromstring(_get("https://fchart.stock.naver.com/sise.nhn?symbol=005930&timeframe=day&count=10&requestType=0").text)
    n = len(root.findall(".//item"))
    return n >= 5, f"{n}봉"


def chk_fchart_index():
    """지수 일봉 XML — 휴장일 가드가 이걸 쓴다"""
    root = ET.fromstring(_get("https://fchart.stock.naver.com/sise.nhn?symbol=KOSPI&timeframe=day&count=10&requestType=0").text)
    n = len(root.findall(".//item"))
    return n >= 5, f"{n}봉"


def chk_search_code():
    """종목명 → 코드 검색 (기존 /api/search/all 은 2026-08 개편으로 사망)"""
    j = _get("https://ac.stock.naver.com/ac?q=삼성전자&target=stock").json()
    items = j.get('items') or []
    return any(str(i.get('code')) == '005930' for i in items), f"{len(items)}건"


def chk_overtime_json():
    """시간외 단일가 (KRX/NXT 표기)"""
    j = _get("https://m.stock.naver.com/api/stock/005930/basic").json()
    has = any(k in j for k in ('nightMarketPriceInfo', 'overMarketPriceInfo', 'overTimePriceInfo'))
    return has, "필드 있음" if has else "필드 없음"


def chk_sise_bulk():
    """전종목 벌크 시세 (대체 소스 후보)"""
    j = _get("https://m.stock.naver.com/api/json/sise/siseListJson.nhn?menu=market_sum&pageSize=100&page=1").json()
    n = len(j.get("result", {}).get("itemList", []))
    return n >= 50, f"{n}종목"


def chk_risk_json():
    """위험종목 JSON 대체재 — 전종목 스캔 1회로 관리/거래정지/투자경보를 모두 읽는다"""
    d = _get("https://stock.naver.com/api/domestic/market/stock/default"
             "?tradeType=KRX&marketType=ALL&orderType=priceTop&startIdx=0&pageSize=3000").json()
    if not isinstance(d, list) or len(d) < 1500:
        return False, f"스캔 {len(d) if isinstance(d, list) else '?'}건(임계 1500)"
    required = {"manageStatusGb", "tradeStopYn", "marketAlertType"}
    if any(not isinstance(x, dict) or not required.issubset(x) or
           any(x[k] is None for k in required) for x in d):
        return False, "위험종목 필수 필드 누락/null"
    risk = [x for x in d if (str(x.get('manageStatusGb') or '0') != '0'
                             or x.get('tradeStopYn') == 'Y'
                             or str(x.get('marketAlertType') or '00') != '00')]
    return len(risk) >= 100, f"전체{len(d)}/위험{len(risk)}"


def chk_theme_stocks_json():
    """테마 구성종목 JSON 대체재 (HTML td[8]과 단위 동일: 백만원)"""
    tl = (_get("https://stock.naver.com/api/stockSecurity/rankings/v2/domestic/themes?sortType=changeRate&size=100&period=daily").json() or {}).get('items')
    if not isinstance(tl, list) or not tl:
        return False, "테마목록 비어있음"
    no = tl[0].get('code')
    d = fetch_members("theme", no, SESSION)
    return isinstance(d, list) and len(d) >= 2, f"테마{no} 구성 {len(d) if isinstance(d, list) else 0}종목"


def chk_news_json():
    """주요뉴스 JSON 대체재"""
    d = _get("https://stock.naver.com/api/domestic/news/list?category=MAINNEWS&page=1&pageSize=15").json()
    arts = (d or {}).get('articles') if isinstance(d, dict) else None
    return bool(arts) and len(arts) >= 5, f"{len(arts) if arts else 0}건"


def chk_ranking_json():
    """검색상위 JSON 대체재 (orderType=searchTop)"""
    d = _get("https://stock.naver.com/api/domestic/market/stock/default"
             "?tradeType=KRX&marketType=ALL&orderType=searchTop&startIdx=0&pageSize=10").json()
    return isinstance(d, list) and len(d) >= 5, f"{len(d) if isinstance(d, list) else 0}종목"


def _chk_sector_list(kind, min_n, big_min):
    """업종·그룹사 목록 + 구성종목 (시장 스냅샷의 무리 축).

    목록은 rankings v2(`industries` · `groups`) 한 페이지(100건)로 다 온다(2026-11-08 실측 79 · 61).
    구 `market/{kind}/list` 는 2026-11-06 에 404 로 사라졌다(hyeoks_market_snapshot SECTORS 주석).
    v2 는 totalCnt 가 없어 rising + falling + unchanged(시세가 있는 구성 수)를 하한으로 본다.
    구성종목은 size/cursor 로 끝까지 확인한다.
    """
    name = {"upjong": "industries", "group": "groups"}[kind]
    d = _get(f"https://stock.naver.com/api/stockSecurity/rankings/v2/domestic/{name}"
             "?sortType=changeRate&size=100&period=daily").json()
    items = d.get("items") if isinstance(d, dict) else None
    if not isinstance(items, list) or len(items) < min_n:
        return False, f"{len(items) if isinstance(items, list) else '?'}건(임계 {min_n})"
    need = {'code', 'name', 'risingCount', 'fallingCount', 'unchangedCount'}
    if not need.issubset(set(items[0].keys())):
        return False, f"{len(items)}건이지만 필수필드 없음: {sorted(items[0].keys())[:6]}"

    # 가장 큰 분류의 구성종목을 받아 본다. 목록만 200 을 주고 상세가 죽은 경우를 잡는다.
    def priced(x):
        return sum(int(float(str(x.get(k) or 0))) for k in ('risingCount', 'fallingCount', 'unchangedCount'))
    big = max(items, key=priced)
    st = fetch_members(kind, big['code'], SESSION)
    n = len(st) if isinstance(st, list) else 0
    if n < max(big_min, priced(big)):
        return False, f"{len(items)}개지만 최대분류 {big.get('name')} 구성 {n}종목(임계 {big_min})"
    return True, f"{len(items)}개 · 최대 {big.get('name')} {n}종목(시세 있는 구성 {priced(big)})"


def chk_upjong_json():
    """업종 79개 — 시장 스냅샷의 산업 분류 축"""
    return _chk_sector_list("upjong", 40, 100)


def chk_group_json():
    """그룹사 61개 — 시장 스냅샷의 기업집단 축"""
    return _chk_sector_list("group", 30, 5)


def chk_morning_news_current():
    from naver_sources import main_news
    titles = main_news()
    return bool(titles), f"{len(titles)} headlines"


def chk_morning_search_current():
    from naver_sources import search_code
    code = search_code("삼성전자")
    return code == "005930", str(code)


def chk_consensus_current():
    from naver_sources import consensus_estimates
    data = consensus_estimates("005930")
    return bool(data), f"{len(data)} quarterly estimates (IFRS consolidated, KRW 100M)"


def chk_price_fresh():
    from naver_sources import get_json
    from naver_health_policy import price_fresh
    from hyeoks_trading_calendar import scheduled_session
    data = get_json("https://m.stock.naver.com/api/stock/005930/basic")
    return price_fresh(data["localTradedAt"], datetime.datetime.now(KST), scheduled_session)


def chk_flow_fresh():
    from naver_sources import get_json
    from naver_health_policy import flow_fresh
    from hyeoks_trading_calendar import scheduled_session
    errors = []
    for url in (
        "https://stock.naver.com/api/domestic/detail/005930/trend?tradeType=KRX&startIdx=0&pageSize=20",
        "https://m.stock.naver.com/api/stock/005930/trend",
    ):
        try:
            rows = get_json(url)
            dates = [str(r["bizdate"]) for r in rows]
            ok, detail = flow_fresh(dates, datetime.datetime.now(KST), scheduled_session)
            if ok:
                return ok, detail
            errors.append(detail)
        except Exception as error:
            errors.append(type(error).__name__)
    return False, "; ".join(errors)


CHECKS = [
    ("price_fresh", FATAL, "장중 시세 신선도", chk_price_fresh, "대표종목 날짜/시각"),
    ("flow_fresh", MAJOR, "수급 일자 신선도", chk_flow_fresh, "대표종목 직전 거래일"),
    ("morning_news_v2", MAJOR, "모닝 뉴스 신규 원천", chk_morning_news_current, "모닝 브리핑"),
    ("morning_search_v2", MAJOR, "모닝 정확 종목 검색", chk_morning_search_current, "모닝 브리핑"),
    ("consensus_v2", MAJOR, "분기 컨센서스 신규 원천", chk_consensus_current, "DB_컨센서스"),
    # (키, 심각도, 설명, 함수, 담당 기능)
    ("frgn_html",     FATAL, "외국인·기관 수급 HTML",   chk_frgn,          "V2 수급점수 / 수급TOP2"),
    ("risk_pages",    FATAL, "위험종목 3종 HTML",       chk_risk_pages,    "관리·정지·경고 필터"),
    ("fchart_stock",  FATAL, "종목 일봉 XML",           chk_fchart_stock,  "백테스트 추적"),
    ("fchart_index",  FATAL, "지수 일봉 XML",           chk_fchart_index,  "휴장일 가드 / 벤치마크"),
    ("stock_basic",   FATAL, "종목 현재가 API",         chk_stock_basic,   "스캐너 전 종목"),
    ("theme_html",    MAJOR, "테마 순위 HTML",          chk_theme,         "주도테마 / 대장주"),
    ("theme_detail",  MAJOR, "테마 구성종목 HTML",      chk_theme_detail,  "테마 내 상위 5종목"),
    ("index_basic",   MAJOR, "지수 현재가 API",         chk_index_basic,   "코스피 등락률"),
    ("index_price",   MAJOR, "지수 일별시세 API",       chk_index_price,   "하락장 판정"),
    ("market_sum",    MAJOR, "시가총액 HTML",           chk_market_sum,    "시총 필터"),
    ("search_code",   MAJOR, "종목명→코드 검색",        chk_search_code,   "종목 코드 해석"),
    # ── 대체재(폴백) 계열 — 개편으로 HTML이 죽으면 이쪽이 받아야 하므로 '중요' 등급 ──
    ("risk_json",     MAJOR, "위험종목 JSON(폴백)",     chk_risk_json,     "static_collector 이중소스"),
    ("theme_json",    MAJOR, "테마 순위 JSON(폴백)",    chk_theme_json,    "omakase 테마 폴백"),
    ("themestk_json", MAJOR, "테마 구성종목 JSON(폴백)", chk_theme_stocks_json, "omakase 테마상세 폴백"),
    ("frgn_detail",   FATAL, "수급 JSON 1순위(detail)", chk_frgn_detail_json, "omakase 수급 폴백①"),
    ("frgn_json",     FATAL, "수급 JSON 2순위(m.stock)", chk_frgn_json,    "omakase 수급 폴백②"),
    ("news_json",     MINOR, "주요뉴스 JSON(폴백)",     chk_news_json,     "omakase 뉴스 폴백"),
    ("rank_json",     MINOR, "검색상위 JSON(폴백)",     chk_ranking_json,  "omakase 검색상위 폴백"),
    ("mainnews",      MINOR, "주요뉴스",                chk_mainnews,      "앱 뉴스 탭"),
    ("newslist",      MINOR, "시황 뉴스목록",           chk_newslist,      "뉴스 키워드"),
    ("itemnews",      MINOR, "종목별 뉴스",             chk_itemnews,      "AI 리포트 근거"),
    ("lastsearch",    MINOR, "검색상위",                chk_lastsearch,    "네이버 검색상위 탭"),
    ("itemnews_prod", MAJOR, "종목뉴스(운영헤더)",       chk_itemnews_prod_headers, "analyst 리포트 근거"),
    ("itemnews_json", MINOR, "종목뉴스 JSON(폴백)",     chk_itemnews_json, "analyst 뉴스 폴백"),
    ("newslist_json", MINOR, "시황뉴스 JSON(폴백)",     chk_newslist_json, "뉴스키워드·주요일정 폴백"),
    ("marketsum_json",MINOR, "시가총액 JSON(폴백)",     chk_market_sum_json, "omakase 시총 폴백"),
    ("overtime",      MINOR, "시간외 단일가 필드",      chk_overtime_json, "KRX/NXT 표기"),
    ("sise_bulk",     MINOR, "전종목 벌크 시세",        chk_sise_bulk,     "대체 소스 후보"),
    ("upjong_json",   MINOR, "업종 목록·구성종목",      chk_upjong_json,   "시장 스냅샷 업종 축"),
    ("group_json",    MINOR, "그룹사 목록·구성종목",    chk_group_json,    "시장 스냅샷 그룹사 축"),
]


def run():
    now = datetime.datetime.now(KST).strftime('%Y-%m-%d %H:%M:%S')
    print("=" * 78)
    print(f"🩺 HYEOKS 네이버 의존 지점 진단  ({now} KST)")
    print("=" * 78)
    results = {}
    for sev in (FATAL, MAJOR, MINOR):
        print(f"\n──── {sev} ────")
        for key, s, desc, fn, owner in CHECKS:
            if s != sev:
                continue
            t0 = time.time()
            try:
                ok, detail = fn()
                err = ""
            except Exception as e:
                ok, detail, err = False, "", f"{type(e).__name__}: {str(e)[:70]}"
            ms = int((time.time() - t0) * 1000)
            mark = "✅" if ok else "❌"
            print(f"  {mark} {desc:<22} {detail or err:<28} {ms:>5}ms   [{owner}]")
            results[key] = {"ok": ok, "detail": detail, "error": err, "severity": s, "desc": desc}
    return results


def summarize(results):
    from naver_health_policy import evaluate
    report = evaluate(results)
    print("\n[기능 단위 판정]")
    for transition in report["transitions"]:
        print(f"ℹ️ {transition['name']}: 일부 원천 중단, 대체 원천 통과")
    for alert in report["alerts"]:
        print(f"🚨 {alert['name']}: {alert['detail']}")
    if not report["alerts"]:
        print("원천 검사 통과 — 시트 갱신/종단간 품질은 미검증")
    return len(report["alerts"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--save-baseline", action="store_true", help="현재 상태를 정상 기준선으로 저장")
    ap.add_argument("--compare", action="store_true", help="저장된 기준선과 비교")
    a = ap.parse_args()

    results = run()
    from naver_health_policy import evaluate
    report = evaluate(results)
    report.update(results=results, run_id=os.environ.get("GITHUB_RUN_ID", ""),
                  checked_at=datetime.datetime.now(KST).isoformat())
    with open("health_report.json", "w", encoding="utf-8") as target:
        json.dump(report, target, ensure_ascii=False, indent=2)
    issue_count = summarize(results)

    if a.save_baseline:
        payload = {"savedAt": datetime.datetime.now(KST).isoformat(), "results": results}
        io.open(BASELINE_PATH, "w", encoding="utf-8").write(json.dumps(payload, ensure_ascii=False, indent=1))
        print(f"\n💾 기준선 저장: {BASELINE_PATH}")

    if a.compare:
        try:
            base = json.loads(io.open(BASELINE_PATH, encoding="utf-8").read())
        except Exception as e:
            print(f"\n⚠️ 기준선을 읽지 못했습니다({e}). 먼저 --save-baseline 으로 저장하세요.")
            return 1 if issue_count else 0
        print(f"\n📊 기준선({base['savedAt'][:19]}) 대비 회귀 비교")
        regressed = []
        for k, v in results.items():
            was = base["results"].get(k, {}).get("ok")
            if was is True and not v["ok"]:
                regressed.append(v["desc"])
                print(f"  🔻 회귀: {v['desc']}  ({v['error'] or v['detail']})")
            elif was is False and v["ok"]:
                print(f"  🔺 복구: {v['desc']}")
        if not regressed:
            print("  변화 없음 — 기준선 대비 새로 깨진 항목 없음")

    return 1 if issue_count else 0


if __name__ == "__main__":
    sys.exit(main())
