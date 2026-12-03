from __future__ import annotations

import csv
import json
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from functools import partial
from html.parser import HTMLParser
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from io import StringIO
from pathlib import Path
from threading import Lock
from http.cookiejar import CookieJar
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode, urlsplit
from urllib.request import HTTPCookieProcessor, Request, build_opener, urlopen


SYMBOLS = {
    "QQQ": "QQQ",
    "SOXQ": "SOXQ",
    "SOXX": "SOXX",
    "LLY": "LLY",
    "GOOG": "GOOG",
    "USD_KRW": "KRW=X",
    "GOLD": "GC=F",
    "BITCOIN": "BTC-USD",
}
FINVIZ_SYMBOLS = ("QQQ", "SOXQ", "LLY", "GOOG")
POLICY_RATE_COUNTRIES = {
    "US": "미국",
    "KR": "한국",
    "JP": "일본",
}
CACHE_SECONDS = 90
CNN_CACHE_SECONDS = 60
FINVIZ_CACHE_SECONDS = 60
POLICY_RATE_CACHE_SECONDS = 3600
POLICY_RATE_LOOKBACK_DAYS = 365
M2_CACHE_SECONDS = 86400
ECOS_API_KEY = os.environ.get("ECOS_API_KEY", "sample")
ECOS_API_BASE_URL = "https://ecos.bok.or.kr/api"
cache: dict[str, tuple[float, dict]] = {}
cache_lock = Lock()
cnn_cache: tuple[float, dict] | None = None
finviz_cache: dict[str, tuple[float, dict]] = {}
policy_rate_cache: tuple[float, dict] | None = None
m2_cache: tuple[float, dict] | None = None


class FinvizRsiParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.cell_kind: str | None = None
        self.cell_text: list[str] = []
        self.find_rsi_value = False
        self.value: float | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag != "td":
            return
        classes = dict(attrs).get("class", "") or ""
        if "snapshot-td2" in classes.split():
            self.cell_kind = "snapshot"
            self.cell_text = []

    def handle_data(self, data: str) -> None:
        if self.cell_kind:
            self.cell_text.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag != "td" or not self.cell_kind:
            return
        text = " ".join(self.cell_text).strip()
        if re.search(r"\bRSI\s*\(14\)", text, re.IGNORECASE):
            self.find_rsi_value = True
        elif self.find_rsi_value:
            match = re.search(r"\b(\d{1,3}(?:\.\d+)?)\b", text)
            if match:
                self.value = float(match.group(1))
                self.find_rsi_value = False
        self.cell_kind = None
        self.cell_text = []


class BojM2Parser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.in_row = False
        self.in_header = False
        self.in_value = False
        self.header: list[str] = []
        self.value: list[str] = []
        self.observations: dict[str, float] = {}

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "tr" and "ar" in (dict(attrs).get("class", "") or "").split():
            self.in_row = True
            self.header = []
            self.value = []
        elif self.in_row and tag == "th":
            self.in_header = True
        elif self.in_row and tag == "td":
            self.in_value = True

    def handle_data(self, data: str) -> None:
        if self.in_header:
            self.header.append(data)
        if self.in_value:
            self.value.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "th":
            self.in_header = False
        elif tag == "td":
            self.in_value = False
        elif tag == "tr" and self.in_row:
            period = "".join(self.header).strip().replace("/", "-")
            value = "".join(self.value).strip().replace(",", "")
            if re.fullmatch(r"\d{4}-\d{2}", period) and value not in ("", "-", "."):
                try:
                    self.observations[period] = float(value)
                except ValueError:
                    pass
            self.in_row = False


def _m2_values(current_date: str, value: float, observations: dict[str, float], unit: str, source: str, display_value: float, display_unit: str) -> dict:
    year, month = map(int, current_date.split("-"))
    prior_year_date = f"{year - 1:04d}-{month:02d}"
    prior_year_value = observations.get(prior_year_date)
    if prior_year_value is None or prior_year_value == 0:
        raise ValueError(f"{prior_year_date} 전년 동월 M2 관측값이 없습니다.")
    return {
        "value": value,
        "unit": unit,
        "display_value": display_value,
        "display_unit": display_unit,
        "date": current_date,
        "yoy_percent": (value / prior_year_value - 1) * 100,
        "source": source,
    }


def fetch_us_m2() -> dict:
    latest_possible = datetime.now(timezone.utc)
    start_date = f"{latest_possible.year - 2}-01-01"
    source_url = "https://fred.stlouisfed.org/series/M2SL"
    data_url = f"https://fred.stlouisfed.org/graph/fredgraph.csv?id=M2SL&cosd={start_date}"
    request = Request(data_url, headers={"User-Agent": "Mozilla/5.0 investment-dashboard/1.0"})
    try:
        with urlopen(request, timeout=30) as response:
            content = response.read().decode("utf-8-sig")
        observations: dict[str, float] = {}
        for row in csv.DictReader(StringIO(content)):
            observation_date = row.get("observation_date", "")
            raw_value = row.get("M2SL", "")
            if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", observation_date) or raw_value in ("", "."):
                continue
            observations[observation_date[:7]] = float(raw_value)
        if not observations:
            raise ValueError("FRED M2SL 응답에 유효한 월별 관측값이 없습니다.")
        latest_date = max(observations)
        latest_year, latest_month = map(int, latest_date.split("-"))
        age_months = (
            (latest_possible.year - latest_year) * 12
            + latest_possible.month - latest_month
        )
        if age_months > 6:
            raise ValueError(f"{latest_date} 미국 M2 자료가 최신 자료가 아닙니다.")
        value = observations[latest_date]
        result = _m2_values(
            latest_date, value, observations, "십억 달러", "FRED M2SL · 계절조정",
            value / 1000, "조 달러",
        )
        result.update(
            source_url=source_url,
            seasonally_adjusted=True,
            retrieved_at=int(time.time()),
        )
        return result
    except (HTTPError, URLError, TimeoutError, UnicodeDecodeError, csv.Error, ValueError) as error:
        raise RuntimeError(f"미국 M2 조회 실패: {error}") from error


def fetch_korea_m2() -> dict:
    source_url = "https://ecos.bok.or.kr/"
    series = (
        ("seasonally_adjusted", "161Y005", "BBHS00", True, "계절조정"),
        ("not_seasonally_adjusted", "161Y006", "BBHA00", False, "원계열"),
    )

    def fetch_series(
        table_code: str,
        item_code: str,
        seasonally_adjusted: bool,
        seasonality_label: str,
    ) -> dict:
        metadata_url = (
            f"{ECOS_API_BASE_URL}/StatisticItemList/"
            f"{quote(ECOS_API_KEY, safe='')}/json/kr/1/10/{table_code}/"
        )
        request = Request(
            metadata_url,
            headers={"User-Agent": "Mozilla/5.0 investment-dashboard/1.0"},
        )
        with urlopen(request, timeout=30) as response:
            metadata = json.loads(response.read().decode("utf-8"))
        item_rows = metadata.get("StatisticItemList", {}).get("row")
        item = next(
            (
                row for row in item_rows or []
                if row.get("ITEM_CODE") == item_code and row.get("CYCLE") == "M"
            ),
            None,
        )
        if not item or not re.fullmatch(r"\d{6}", item.get("END_TIME", "")):
            raise ValueError(f"ECOS {table_code}에서 최신 월별 기준월을 찾지 못했습니다.")
        latest_period = item["END_TIME"]
        latest_year, latest_month = int(latest_period[:4]), int(latest_period[4:])
        now = datetime.now(timezone.utc)
        if (now.year - latest_year) * 12 + now.month - latest_month > 6:
            raise ValueError(f"{latest_year:04d}-{latest_month:02d} 한국 M2 자료가 최신 자료가 아닙니다.")
        previous_period = f"{int(latest_period[:4]) - 1}{latest_period[4:]}"

        def fetch_value(period: str) -> float:
            data_url = (
                f"{ECOS_API_BASE_URL}/StatisticSearch/"
                f"{quote(ECOS_API_KEY, safe='')}/json/kr/1/10/"
                f"{table_code}/M/{period}/{period}/{item_code}/"
            )
            data_request = Request(
                data_url,
                headers={"User-Agent": "Mozilla/5.0 investment-dashboard/1.0"},
            )
            with urlopen(data_request, timeout=30) as response:
                payload = json.loads(response.read().decode("utf-8"))
            rows = payload.get("StatisticSearch", {}).get("row")
            observation = next(
                (row for row in rows or [] if row.get("TIME") == period),
                None,
            )
            if not observation:
                result = payload.get("RESULT", {})
                raise ValueError(
                    result.get("MESSAGE")
                    or f"ECOS {table_code} {period} M2 관측값이 없습니다."
                )
            if observation.get("UNIT_NAME") != "십억원":
                raise ValueError(
                    f"ECOS {table_code} 단위가 십억원이 아닙니다: "
                    f"{observation.get('UNIT_NAME')}"
                )
            value = float(observation["DATA_VALUE"])
            if value <= 0:
                raise ValueError(f"ECOS {table_code} {period} M2 값이 유효하지 않습니다.")
            return value

        latest_value = fetch_value(latest_period)
        previous_value = fetch_value(previous_period)
        latest_date = f"{latest_period[:4]}-{latest_period[4:]}"
        previous_date = f"{previous_period[:4]}-{previous_period[4:]}"
        result = _m2_values(
            latest_date,
            latest_value,
            {latest_date: latest_value, previous_date: previous_value},
            "십억원",
            f"한국은행 ECOS M2 · {seasonality_label}",
            latest_value / 1000,
            "조 원",
        )
        result.update(
            source_url=source_url,
            seasonally_adjusted=seasonally_adjusted,
            seasonality_label=seasonality_label,
            retrieved_at=int(time.time()),
        )
        return result

    try:
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = {
                name: executor.submit(
                    fetch_series, table_code, item_code, adjusted, label
                )
                for name, table_code, item_code, adjusted, label in series
            }
            results = {name: future.result() for name, future in futures.items()}
        return {
            **results["seasonally_adjusted"],
            "not_seasonally_adjusted": results["not_seasonally_adjusted"],
        }
    except (HTTPError, URLError, TimeoutError, UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
        raise RuntimeError(f"한국 M2 조회 실패: {error}") from error


def fetch_japan_m2() -> dict:
    now = datetime.now(timezone.utc)
    start_year = now.year - 2
    base_url = "https://www.stat-search.boj.or.jp/ssi/cgi-bin/famecgi2"
    opener = build_opener(HTTPCookieProcessor(CookieJar()))
    headers = {"User-Agent": "Mozilla/5.0 investment-dashboard/1.0"}
    try:
        opener.open(Request(
            f"{base_url}?cgi=$nme_a000_en&lstSelection=MD02",
            headers=headers,
        ), timeout=20).close()
        body = urlencode({
            "cgi": "$nme_r000_en",
            "obj_name": "MD02",
            "lstCode": "MD02'MAM1NAM2M2MO",
            "txtYyyyFrom": str(start_year),
            "txtYyyyTo": str(now.year),
            "cmbFREQ": "NONE",
            "cmbFREQ_OPTION": "NONE",
        }).encode("ascii")
        result_request = Request(
            base_url,
            data=body,
            headers={**headers, "Content-Type": "application/x-www-form-urlencoded"},
        )
        with opener.open(result_request, timeout=20) as response:
            result_html = response.read().decode("shift_jis", errors="replace")
        match = re.search(r'href="([^"]*nme_R020MM[^"]+)"', result_html)
        if not match:
            raise ValueError("BOJ 응답에서 월별 시계열 링크를 찾지 못했습니다.")
        data_url = "https://www.stat-search.boj.or.jp" + match.group(1)
        with opener.open(Request(data_url, headers=headers), timeout=20) as response:
            data_html = response.read().decode("shift_jis", errors="replace")
        parser = BojM2Parser()
        parser.feed(data_html)
        if not parser.observations:
            raise ValueError("BOJ 월별 M2 관측값이 없습니다.")
        latest_date = max(parser.observations)
        value = parser.observations[latest_date]
        result = _m2_values(
            latest_date, value, parser.observations, "억 엔",
            "BOJ Money Stock · 계절조정",
            value / 10_000, "조 엔",
        )
        result["source_url"] = "https://www.boj.or.jp/en/statistics/money/ms/"
        result["seasonally_adjusted"] = True
        result["seasonality_label"] = "계절조정"
        return result
    except (HTTPError, URLError, TimeoutError, UnicodeDecodeError, ValueError) as error:
        raise RuntimeError(f"일본 M2 조회 실패: {error}") from error


def fetch_m2_data() -> dict:
    global m2_cache
    with cache_lock:
        if (
            m2_cache
            and time.time() - m2_cache[0] < M2_CACHE_SECONDS
            and not m2_cache[1].get("errors")
        ):
            return m2_cache[1]

    fetchers = {"US": fetch_us_m2, "KR": fetch_korea_m2, "JP": fetch_japan_m2}
    countries: dict[str, dict] = {}
    errors: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=len(fetchers)) as executor:
        futures = {code: executor.submit(fetcher) for code, fetcher in fetchers.items()}
        for code, future in futures.items():
            try:
                countries[code] = future.result()
            except RuntimeError as error:
                errors[code] = str(error)

    data = {"countries": countries, "source": "FRED / 한국은행 ECOS / 일본은행 BOJ"}
    if errors:
        data["errors"] = errors
    if not errors:
        with cache_lock:
            m2_cache = (time.time(), data)
    return data


def fetch_finviz_rsi(symbol: str) -> dict:
    with cache_lock:
        cached = finviz_cache.get(symbol)
        if cached and time.time() - cached[0] < FINVIZ_CACHE_SECONDS:
            return cached[1]

    url = f"https://finviz.com/quote.ashx?t={quote(symbol, safe='')}"
    request = Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131 Safari/537.36",
            "Accept": "text/html,application/xhtml+xml",
        },
    )
    try:
        with urlopen(request, timeout=20) as response:
            html = response.read().decode("utf-8", errors="replace")
    except (HTTPError, URLError, TimeoutError) as error:
        raise RuntimeError(f"{symbol} Finviz RSI 조회 실패: {error}") from error

    parser = FinvizRsiParser()
    parser.feed(html)
    if parser.value is None or not 0 <= parser.value <= 100:
        raise RuntimeError(f"{symbol} Finviz 페이지에서 RSI (14)를 찾지 못했습니다.")

    data = {"value": parser.value, "updated_at": int(time.time())}
    with cache_lock:
        finviz_cache[symbol] = (time.time(), data)
    return data


def fetch_policy_rates() -> dict:
    global policy_rate_cache
    with cache_lock:
        if policy_rate_cache and time.time() - policy_rate_cache[0] < POLICY_RATE_CACHE_SECONDS:
            return policy_rate_cache[1]

    today = datetime.now(timezone.utc).date()
    start = today - timedelta(days=POLICY_RATE_LOOKBACK_DAYS)
    params = urlencode({
        "startPeriod": start.isoformat(),
        "endPeriod": today.isoformat(),
        "format": "csv",
    })

    def fetch_country(country: str) -> dict:
        url = f"https://stats.bis.org/api/v1/data/WS_CBPOL/D.{country}?{params}"
        request = Request(url, headers={"User-Agent": "Mozilla/5.0 investment-dashboard/1.0"})
        try:
            with urlopen(request, timeout=20) as response:
                content = response.read().decode("utf-8-sig")
            rows = csv.DictReader(StringIO(content))
            observations = [
                row for row in rows
                if row.get("TIME_PERIOD") and row.get("OBS_VALUE") not in (None, "", ".")
            ]
            if not observations:
                raise ValueError(f"{POLICY_RATE_COUNTRIES[country]} 정책금리 관측값이 없습니다.")
            observation = max(observations, key=lambda row: row["TIME_PERIOD"])
            rate = float(observation["OBS_VALUE"])
            if not 0 <= rate <= 100:
                raise ValueError(f"{POLICY_RATE_COUNTRIES[country]} 정책금리 값이 범위를 벗어났습니다.")
            return {
                "rate": rate,
                "date": observation["TIME_PERIOD"],
                "source": observation.get("SOURCE_REF", ""),
            }
        except (HTTPError, URLError, TimeoutError, UnicodeDecodeError, csv.Error, ValueError) as error:
            raise RuntimeError(f"{POLICY_RATE_COUNTRIES[country]} 정책금리 조회 실패: {error}") from error

    rates: dict[str, dict] = {}
    errors: dict[str, str] = {}
    with ThreadPoolExecutor(max_workers=len(POLICY_RATE_COUNTRIES)) as executor:
        futures = {
            country: executor.submit(fetch_country, country)
            for country in POLICY_RATE_COUNTRIES
        }
        for country, future in futures.items():
            try:
                rates[country] = future.result()
            except RuntimeError as error:
                errors[country] = str(error)

    data = {"rates": rates, "source": "BIS WS_CBPOL"}
    if errors:
        data["errors"] = errors
    else:
        with cache_lock:
            policy_rate_cache = (time.time(), data)
    return data


def fetch_chart(symbol: str) -> dict:
    with cache_lock:
        cached = cache.get(symbol)
        if cached and time.time() - cached[0] < CACHE_SECONDS:
            return cached[1]

    url = (
        "https://query1.finance.yahoo.com/v8/finance/chart/"
        f"{quote(symbol, safe='')}?range=2y&interval=1d"
    )
    request = Request(url, headers={"User-Agent": "Mozilla/5.0 investment-dashboard/1.0"})
    try:
        with urlopen(request, timeout=20) as response:
            payload = json.loads(response.read().decode("utf-8"))
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as error:
        raise RuntimeError(f"{symbol} 시세 조회 실패: {error}") from error

    chart = payload.get("chart", {})
    if chart.get("error"):
        raise RuntimeError(f"{symbol} 시세 조회 실패: {chart['error'].get('description', '알 수 없는 오류')}")
    result = (chart.get("result") or [None])[0]
    if not result:
        raise RuntimeError(f"{symbol} 시세 데이터가 비어 있습니다.")

    timestamps = result.get("timestamp") or []
    quote_data = (result.get("indicators", {}).get("quote") or [{}])[0]
    closes = quote_data.get("close") or []
    points = [
        {"time": timestamp, "close": close}
        for timestamp, close in zip(timestamps, closes)
        if close is not None
    ]
    if not points:
        raise RuntimeError(f"{symbol} 유효한 종가 데이터가 없습니다.")

    data = {
        "symbol": symbol,
        "currency": result.get("meta", {}).get("currency", ""),
        "points": points,
    }
    with cache_lock:
        cache[symbol] = (time.time(), data)
    return data


def fetch_fear_greed() -> dict:
    global cnn_cache
    with cache_lock:
        if cnn_cache and time.time() - cnn_cache[0] < CNN_CACHE_SECONDS:
            return cnn_cache[1]

    today = datetime.now(timezone.utc).date()
    last_error: Exception | None = None
    for days_ago in range(7):
        date = today - timedelta(days=days_ago)
        url = f"https://production.dataviz.cnn.io/index/fearandgreed/graphdata/{date.isoformat()}"
        request = Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0 investment-dashboard/1.0",
                "Accept": "application/json, text/plain, */*",
                "Origin": "https://edition.cnn.com",
                "Referer": "https://edition.cnn.com/markets/fear-and-greed",
            },
        )
        try:
            with urlopen(request, timeout=15) as response:
                payload = json.loads(response.read().decode("utf-8"))
            index = payload.get("fear_and_greed")
            score = index.get("score") if isinstance(index, dict) else None
            if not isinstance(score, (int, float)) or not 0 <= score <= 100:
                raise ValueError("CNN Fear & Greed 점수가 없거나 범위를 벗어났습니다.")
            data = {
                "score": score,
                "rating": index.get("rating", ""),
                "timestamp": index.get("timestamp"),
                "previous_close": index.get("previous_close"),
                "previous_1_week": index.get("previous_1_week"),
                "previous_1_month": index.get("previous_1_month"),
                "previous_1_year": index.get("previous_1_year"),
            }
            with cache_lock:
                cnn_cache = (time.time(), data)
            return data
        except (HTTPError, URLError, TimeoutError, json.JSONDecodeError, ValueError) as error:
            last_error = error

    raise RuntimeError(f"CNN Fear & Greed Index 조회 실패: {last_error}")


PUBLIC_FILES = {
    "/", "/index.html", "/manifest.json", "/service-worker.js",
    "/app-icon-192.png", "/app-icon-512.png",
}


class DashboardHandler(SimpleHTTPRequestHandler):
    def do_HEAD(self) -> None:
        if urlsplit(self.path).path not in PUBLIC_FILES:
            self.send_error(404, "Not Found")
            return
        super().do_HEAD()

    def do_GET(self) -> None:
        path = urlsplit(self.path).path
        if path == "/healthz":
            body = b"ok"
            self.send_response(200)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        if path != "/api/market":
            if path not in PUBLIC_FILES:
                self.send_error(404, "Not Found")
                return
            super().do_GET()
            return

        with ThreadPoolExecutor(max_workers=len(SYMBOLS) + len(FINVIZ_SYMBOLS) + 2) as executor:
            futures = {
                key: executor.submit(fetch_chart, symbol)
                for key, symbol in SYMBOLS.items()
            }
            finviz_futures = {
                symbol: executor.submit(fetch_finviz_rsi, symbol)
                for symbol in FINVIZ_SYMBOLS
            }
            cnn_future = executor.submit(fetch_fear_greed)
            policy_future = executor.submit(fetch_policy_rates)
            m2_future = executor.submit(fetch_m2_data)

        series: dict[str, dict] = {}
        finviz_rsi: dict[str, dict] = {}
        errors: dict[str, str] = {}
        for key, future in futures.items():
            try:
                series[key] = future.result()
            except RuntimeError as error:
                errors[key] = str(error)

        for symbol, future in finviz_futures.items():
            try:
                finviz_rsi[symbol] = future.result()
            except RuntimeError as error:
                errors[f"Finviz {symbol} RSI"] = str(error)

        fear_greed = None
        try:
            fear_greed = cnn_future.result()
        except RuntimeError as error:
            errors["CNN Fear & Greed Index"] = str(error)

        policy_rates = None
        try:
            policy_rates = policy_future.result()
            for country, message in policy_rates.get("errors", {}).items():
                errors[f"{POLICY_RATE_COUNTRIES[country]} 정책금리"] = message
        except RuntimeError as error:
            errors["주요국 정책금리"] = str(error)

        m2 = None
        try:
            m2 = m2_future.result()
            for country, message in m2.get("errors", {}).items():
                errors[f"M2 {country}"] = message
        except RuntimeError as error:
            errors["M2 통화량"] = str(error)

        body = json.dumps(
            {
                "updated_at": int(time.time()),
                "series": series,
                "finviz_rsi": finviz_rsi,
                "fear_greed": fear_greed,
                "policy_rates": policy_rates,
                "m2": m2,
                "errors": errors,
            },
            ensure_ascii=False,
        ).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format: str, *args: object) -> None:
        print(f"{self.address_string()} - {format % args}")


def main() -> None:
    root = Path(__file__).resolve().parent
    handler = partial(DashboardHandler, directory=str(root))
    host = os.environ.get("DASHBOARD_HOST", "127.0.0.1")
    port = int(os.environ.get("PORT", "8000"))
    server = ThreadingHTTPServer((host, port), handler)
    print(f"투자 대시보드 서버: {host}:{port}")
    print("종료하려면 Ctrl+C를 누르세요.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n서버를 종료합니다.")
    finally:
        server.server_close()


if __name__ == "__main__":
    main()
