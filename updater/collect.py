#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
채용공고 사이트(cnlwnstod486/ITgonggo) 자동 업데이트 수집기.

GitHub Pages에 올라간 index.html 안의 임베디드 데이터 배열(POSTINGS / PRIVATE_DATED /
PRIVATE_OPEN)만 갱신한다. 사이트의 구조·테마·탭·달력·D-day 로직은 건드리지 않는다.

수집 소스 (각 소스는 실패해도 전체 실행을 멈추지 않고 로그만 남기고 넘어간다):
  - 알리오(ALIO)        : requests 계열(Scrapling Fetcher) + BeautifulSoup
  - 올공인              : 올공인 페이지의 Firebase 설정을 읽어 Firestore `jobs` 직접 조회
  - 링커리어            : JSON-LD(ItemList + JobPosting) 파싱
  - 인크루트            : 프리셋 필터 목록 (best-effort)
  - 네이버 카페 21737991: 내부 JSON API(boardlist/article) 우선, 실패 시 Playwright 폴백
  - 공준모 정규직 캘린더 : HTTP만으로 수집 (best-effort)
  - 자소설              : Playwright만 가능, Cloudflare에 막히면 건너뜀 (best-effort)

원칙:
  - 채용인원은 절대 추정하지 않는다. 공고문에 직무별 인원이 없으면 "미표기"로 둔다.
    (공고 전체 인원만 알면 "미표기 (공고 전체 N명)" 형태로 둔다.)
  - 알리오 idx=307196 공고는 제외한다 (사용자 지정).
  - 마감 지난 공고는 날짜 기준으로 제거한다 (마감일 당일은 유지).
  - NEW 배지는 이번 실행에서 새로 추가된 공고에만 붙이고, 기존 NEW는 모두 뗀다.
  - 채용사이트 링크는 구글 스크래핑 없이 best-effort로만 찾고,
    못 찾으면 기존 링크를 유지하고 새로 추가되는 공고는 원문 링크만 둔다.

사용법:
  python updater/collect.py [--index PATH] [--dry-run] [--no-playwright]
                            [--sources alio,allgongin,linkareer,cafe,...]
"""

from __future__ import annotations

import argparse
import base64
import json
import logging
import os
import random
import re
import select
import socket
import sys
import threading
import time
from datetime import date, datetime, timedelta
from pathlib import Path
from urllib.parse import urlparse

try:
    from zoneinfo import ZoneInfo
except ImportError:  # pragma: no cover
    from backports.zoneinfo import ZoneInfo  # type: ignore

import requests
from bs4 import BeautifulSoup

try:
    from scrapling.fetchers import Fetcher
    HAVE_SCRAPLING = True
except Exception:  # pragma: no cover
    Fetcher = None  # type: ignore
    HAVE_SCRAPLING = False

KST = ZoneInfo("Asia/Seoul")
REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_INDEX = REPO_ROOT / "index.html"

# ---------------------------------------------------------------------------
# 로깅 / 공통 HTTP
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("collect")

REAL_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

# Scrapling Fetcher는 curl_cffi 기반 TLS 지문 위장 + 스텔스 헤더를 제공한다.
# 일반 requests보다 봇 차단에 강하다.
FETCHER_KWARGS = dict(
    stealthy_headers=True,
    impersonate="chrome131",
    timeout=30,
    retries=2,
    retry_delay=2,
)


def sleep_jitter(a: float = 0.8, b: float = 2.0) -> None:
    time.sleep(random.uniform(a, b))


def smart_decode(body: bytes) -> str:
    """UTF-8로 풀되, 깨진 문자가 많으면 EUC-KR/CP949 페이지로 보고 다시 푼다
    (인크루트처럼 EUC-KR로 내려주는 사이트가 있다)."""
    text = body.decode("utf-8", errors="replace")
    bad = text.count("\ufffd")
    if bad and bad > max(5, len(text) // 500):
        try:
            alt = body.decode("cp949")
            if alt.count("\ufffd") < bad:
                return alt
        except UnicodeDecodeError:
            pass
    return text


def fetch_text(url: str, referer: str | None = None, timeout: int = 30) -> str:
    """Scrapling Fetcher로 URL을 가져온다. 실패하면 예외를 던진다."""
    if not HAVE_SCRAPLING:
        raise RuntimeError("Scrapling을 쓸 수 없습니다 (import 실패)")
    kwargs = dict(FETCHER_KWARGS)
    kwargs["timeout"] = timeout
    if referer:
        kwargs["headers"] = {"Referer": referer}
    page = Fetcher.get(url, **kwargs)
    if page.status != 200:
        raise RuntimeError(f"HTTP {page.status} for {url}")
    body = page.body or b""
    if not body:
        raise RuntimeError(f"empty body for {url}")
    return smart_decode(body)


def fetch_with_backoff(url: str, referer: str | None = None, tries: int = 3) -> str:
    """지수 백오프(2s, 4s, 8s)로 최대 tries회 재시도한다."""
    last: Exception | None = None
    for attempt in range(tries):
        try:
            return fetch_text(url, referer=referer)
        except Exception as exc:  # noqa: BLE001
            last = exc
            log.warning("fetch 실패 (%d/%d) %s: %s", attempt + 1, tries, url[:90], exc)
            if attempt + 1 < tries:
                time.sleep(2 ** (attempt + 1) + random.uniform(0, 1))
    raise RuntimeError(f"fetch 최종 실패 {url[:90]}: {last}")


def fetch_json(url: str, referer: str | None = None) -> dict:
    return json.loads(fetch_with_backoff(url, referer=referer))


def fetch_text_cp949(url: str, referer: str | None = None, timeout: int = 30) -> str:
    """MS949(EUC-KR) 페이지용: Scrapling Fetcher는 MS949 선언 페이지에서
    LookupError를 내므로 requests로 바이트를 받아 cp949로 푼다."""
    headers = {
        "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                       "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"),
        "Accept-Language": "ko-KR,ko;q=0.9",
    }
    if referer:
        headers["Referer"] = referer
    resp = requests.get(url, headers=headers, timeout=timeout)
    if resp.status_code != 200:
        raise RuntimeError(f"HTTP {resp.status_code} for {url}")
    if not resp.content:
        raise RuntimeError(f"empty body for {url}")
    return resp.content.decode("cp949", errors="replace")


# ---------------------------------------------------------------------------
# 날짜 / 정규화
# ---------------------------------------------------------------------------

WEEKDAY_KO = ["월", "화", "수", "목", "금", "토", "일"]


def today_kst() -> date:
    return datetime.now(KST).date()


def kst_now_str() -> str:
    now = datetime.now(KST)
    return f"{now.year}년 {now.month}월 {now.day}일({WEEKDAY_KO[now.weekday()]}) {now.hour:02d}:{now.minute:02d}"


def parse_iso_date(s: str | None) -> date | None:
    if not s:
        return None
    m = re.search(r"(\d{4})[.-](\d{1,2})[.-](\d{1,2})", s)
    if not m:
        return None
    try:
        return date(int(m.group(1)), int(m.group(2)), int(m.group(3)))
    except ValueError:
        return None


def parse_md_deadline(text: str, today: date) -> date | None:
    """'(~12.15)' 같은 월.일 표기를 날짜로 바꾼다.
    지난 날짜는 내년으로 넘기되, 내년 날짜가 오늘로부터 90일 이내일 때만
    (예: 12월에 뜬 ~1.5, ~2.10). 그보다 먼 날짜(예: 12월에 뜬 ~11.29)는
    이미 만료된 공고이므로 버린다."""
    m = re.search(r"~?\s*(\d{1,2})[./](\d{1,2})", text)
    if not m:
        return None
    month, day = int(m.group(1)), int(m.group(2))
    if not 1 <= month <= 12 or not 1 <= day <= 31:
        return None
    try:
        cand = date(today.year, month, day)
    except ValueError:
        return None
    if cand < today:
        try:
            nxt = date(today.year + 1, month, day)
        except ValueError:
            return None
        if (nxt - today).days <= 90:
            cand = nxt
        else:
            return None
    return cand


def norm_company(s: str | None) -> str:
    if not s:
        return ""
    s = re.sub(r"\s+", " ", s).strip()
    s = s.replace("(주)", "").replace("㈜", "").strip()
    return s


def norm_text(s: str | None) -> str:
    return re.sub(r"\s+", " ", s or "").strip()


# ---------------------------------------------------------------------------
# 직무 필터 (전산/IT/AI/개발/보안/통신만)
# ---------------------------------------------------------------------------

# 두 글자 토큰은 단어 경계로 검사한다 (예: "IT"가 "WITH"에 걸리지 않게).
IT_SHORT = ["IT", "AI", "SW", "DX", "AX"]
IT_WORDS = [
    "전산", "정보기술", "정보보안", "정보보호", "정보통신", "정보화",
    "정보시스템", "방송통신", "인공지능", "데이터", "개발", "소프트웨어",
    "프로그래밍", "네트워크", "클라우드", "시스템", "서버", "보안",
    "통신", "디지털", "플랫폼", "인프라", "전산정보", "전산직",
    "정보처리", "빅데이터", "머신러닝", "딥러닝", "웹", "앱개발",
]
EXCLUDE_WORDS = [
    "기계", "설비", "시설관리", "미화", "조리", "행정보조", "스쿨", "캠프",
    "CCTV", "관제", "운전", "경비", "토목", "건축", "간호", "상담", "민원",
    "급식", "조리원", "전기", "환경미화", "청소",
]

_IT_SHORT_RE = re.compile(
    r"(?<![A-Za-z])(" + "|".join(IT_SHORT) + r")(?![A-Za-z])"
)


# "개발"이 비IT 분야와 결합된 합성어는 IT 판정의 근거가 될 수 없다.
_NON_IT_DEV_PREFIX = re.compile(
    r"(농산물|농산|식품|의약|화장품|제품|신약|바이오|화학|섬유|기계|자동차|"
    r"의약품|가공|건축|토목|조리|제조|생산|의류|가구|금속|플라스틱|고무|"
    r"제약|의료기기|종자|사료|수산|축산|임산|광산|석유|가스|전력|수도|"
    r"환경|폐기물|재활용|간호|물리치료|작업치료|연구|헌혈|체험)"
)


def _only_non_it_development(text: str) -> bool:
    """IT 판정의 근거가 '개발'뿐인데 그 개발이 비IT 분야 합성어면 True."""
    if not _NON_IT_DEV_PREFIX.search(text):
        return False
    others = [w for w in IT_WORDS if w != "개발" and w in text]
    return not others and not _IT_SHORT_RE.search(text)


def has_it_keyword(text: str) -> bool:
    if not text:
        return False
    # "경비보안"처럼 제외 직종과 IT 단어가 붙은 합성어는 IT가 아니다
    # (경비보안은 경비직이지 정보보안이 아니다).
    # 단, 강한 IT 키워드가 함께 있으면 IT로 본다.
    if "경비" in text:
        _strong = ("전산", "정보보안", "정보보호", "정보통신", "정보기술",
                   "인공지능", "데이터", "개발", "소프트웨어", "프로그래밍",
                   "네트워크", "클라우드", "서버", "빅데이터", "머신러닝",
                   "딥러닝", "정보처리", "전산정보", "전산직", "정보시스템")
        if not any(w in text for w in _strong):
            return False
    if _IT_SHORT_RE.search(text):
        return True
    if any(w in text for w in IT_WORDS):
        if _only_non_it_development(text):
            return False
        return True
    return False


def is_excluded_only(text: str) -> bool:
    """IT 키워드가 하나도 없고 제외 키워드만 있으면 True."""
    if has_it_keyword(text):
        return False
    return any(w in text for w in EXCLUDE_WORDS)


def it_fields_of(field_text: str) -> list[str]:
    """카페 글 제목의 분야 목록(슬래시 구분)에서 IT 관련 분야만 골라낸다."""
    out: list[str] = []
    for part in re.split(r"[/,·]", field_text or ""):
        part = part.strip()
        if not part:
            continue
        if has_it_keyword(part) and not is_excluded_only(part):
            out.append(part)
    return out


def cat_for_role(role: str, is_intern: bool = False) -> str:
    if is_intern:
        return "인턴"
    if any(w in role for w in ("보안", "정보보호")):
        return "보안"
    if any(w in role for w in ("AI", "인공지능", "데이터")):
        return "AI·데이터"
    if any(w in role for w in ("통신", "방송통신")):
        return "통신"
    if any(w in role for w in ("개발", "소프트웨어", "SW", "프로그래밍")):
        return "개발"
    return "전산"


# ---------------------------------------------------------------------------
# index.html 안의 JS 데이터 파싱 / 직렬화
# ---------------------------------------------------------------------------

class JsParseError(ValueError):
    pass


def parse_js_literal(text: str, pos: int = 0):
    """JS 객체 리터럴 부분집합 파서: 객체/배열/문자열/숫자/true/false/null."""
    n = len(text)

    def skip_ws(i: int) -> int:
        while i < n and text[i] in " \t\r\n":
            i += 1
        return i

    def parse_string(i: int):
        quote = text[i]
        assert quote in "\"'"
        i += 1
        out = []
        while i < n:
            ch = text[i]
            if ch == "\\" and i + 1 < n:
                nxt = text[i + 1]
                mapping = {"n": "\n", "t": "\t", "r": "\r", '"': '"', "'": "'", "\\": "\\", "/": "/"}
                if nxt == "u" and i + 5 < n:
                    out.append(chr(int(text[i + 2:i + 6], 16)))
                    i += 6
                else:
                    out.append(mapping.get(nxt, nxt))
                    i += 2
                continue
            if ch == quote:
                return "".join(out), i + 1
            out.append(ch)
            i += 1
        raise JsParseError("unterminated string")

    def parse_value(i: int):
        i = skip_ws(i)
        if i >= n:
            raise JsParseError("unexpected end")
        ch = text[i]
        if ch in "\"'":
            return parse_string(i)
        if ch == "{":
            return parse_object(i)
        if ch == "[":
            return parse_array(i)
        m = re.match(r"-?\d+(?:\.\d+)?", text[i:])
        if m:
            num = m.group(0)
            return (float(num) if "." in num else int(num)), i + len(num)
        m = re.match(r"[A-Za-z_][A-Za-z0-9_]*", text[i:])
        if m:
            word = m.group(0)
            if word == "true":
                return True, i + len(word)
            if word == "false":
                return False, i + len(word)
            if word == "null":
                return None, i + len(word)
            return word, i + len(word)
        raise JsParseError(f"cannot parse at {i}: {text[i:i+20]!r}")

    def parse_object(i: int):
        assert text[i] == "{"
        i += 1
        obj: dict = {}
        i = skip_ws(i)
        if i < n and text[i] == "}":
            return obj, i + 1
        while True:
            i = skip_ws(i)
            if text[i] in "\"'":
                key, i = parse_string(i)
            else:
                m = re.match(r"[A-Za-z_][A-Za-z0-9_]*", text[i:])
                if not m:
                    raise JsParseError(f"bad key at {i}: {text[i:i+20]!r}")
                key = m.group(0)
                i += len(key)
            i = skip_ws(i)
            if i >= n or text[i] != ":":
                raise JsParseError(f"expected ':' at {i}")
            i += 1
            value, i = parse_value(i)
            obj[key] = value
            i = skip_ws(i)
            if i < n and text[i] == ",":
                i += 1
                continue
            if i < n and text[i] == "}":
                return obj, i + 1
            raise JsParseError(f"expected ',' or '}}' at {i}")

    def parse_array(i: int):
        assert text[i] == "["
        i += 1
        arr: list = []
        i = skip_ws(i)
        if i < n and text[i] == "]":
            return arr, i + 1
        while True:
            value, i = parse_value(i)
            arr.append(value)
            i = skip_ws(i)
            if i < n and text[i] == ",":
                i += 1
                continue
            if i < n and text[i] == "]":
                return arr, i + 1
            raise JsParseError(f"expected ',' or ']' at {i}")

    value, end = parse_value(pos)
    return value, end


def find_array_span(src: str, name: str) -> tuple[int, int]:
    """`var NAME = [` 부터 대응하는 `];` 까지의 범위(문자 오프셋)를 찾는다."""
    m = re.search(r"var " + re.escape(name) + r" = \[", src)
    if not m:
        raise JsParseError(f"array {name} not found")
    start = m.end() - 1  # '[' 위치
    depth = 0
    i = start
    in_str: str | None = None
    while i < len(src):
        ch = src[i]
        if in_str:
            if ch == "\\":
                i += 2
                continue
            if ch == in_str:
                in_str = None
            i += 1
            continue
        if ch in "\"'":
            in_str = ch
        elif ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
            if depth == 0:
                return start, i + 1
        i += 1
    raise JsParseError(f"array {name} not closed")


def iter_entries(src: str, start: int, end: int):
    """배열 범위 안에서 최상위 `{...}` 항목들을 (시작, 끝, dict)로 열거한다."""
    i = start + 1
    while i < end:
        ch = src[i]
        if ch == "{":
            value, j = parse_js_literal(src, i)
            if isinstance(value, dict):
                yield i, j, value
            i = j
        else:
            i += 1


def js_value(v) -> str:
    if v is None:
        return "null"
    if v is True:
        return "true"
    if v is False:
        return "false"
    if isinstance(v, (int, float)):
        return str(v)
    if isinstance(v, str):
        return json.dumps(v, ensure_ascii=False)
    if isinstance(v, list):
        return "[ " + ", ".join(js_value(x) for x in v) + " ]"
    if isinstance(v, dict):
        return "{ " + ", ".join(f"{k}: {js_value(val)}" for k, val in v.items()) + " }"
    raise TypeError(f"unsupported value {type(v)}")


def serialize_entry(entry: dict, indent: str = "        ") -> str:
    return indent + js_value(entry) + ","


# ---------------------------------------------------------------------------
# 기존 항목에서 식별자 추출 (중복 검사)
# ---------------------------------------------------------------------------

def cafe_article_id(url: str | None) -> str | None:
    if not url:
        return None
    m = re.search(r"cafe\.naver\.com/(?:studentstudyhard|f-e/cafes/\d+/articles)/(\d+)", url)
    if m:
        return m.group(1)
    m = re.search(r"cafe\.naver\.com/\S+/(\d{6,})", url)
    return m.group(1) if m else None


def alio_idx(url: str | None) -> str | None:
    if not url:
        return None
    m = re.search(r"recruitview\.do\?idx=(\d+)", url)
    return m.group(1) if m else None


def linkareer_id(url: str | None) -> str | None:
    if not url:
        return None
    m = re.search(r"linkareer\.com/activity/(\d+)", url)
    return m.group(1) if m else None


def incruit_id(url: str | None) -> str | None:
    if not url or "incruit" not in url:
        return None
    m = re.search(r"job=(\d+)", url)
    return m.group(1) if m else None


def entry_source_keys(entry: dict) -> set[str]:
    keys: set[str] = set()
    urls: list[str] = []
    for link in entry.get("links", []) or []:
        urls.append(link.get("url", "") if isinstance(link, dict) else "")
    if entry.get("url"):
        urls.append(entry["url"])
    for url in urls:
        cid = cafe_article_id(url)
        if cid:
            keys.add(f"cafe:{cid}")
        aid = alio_idx(url)
        if aid:
            keys.add(f"alio:{aid}")
        lid = linkareer_id(url)
        if lid:
            keys.add(f"linkareer:{lid}")
        iid = incruit_id(url)
        if iid:
            keys.add(f"incruit:{iid}")
    return keys


def role_keywords(role: str) -> set[str]:
    words = re.findall(r"[가-힣A-Za-z]{2,}", role or "")
    return {w for w in words if len(w) >= 2}


# 분야 카테고리 단어만으로 된 'generic'한 역할 표기
# (예: 올공인 NCS가 "정보통신" 하나만 적힌 카드). 직무를 특정하지 않으므로
# 회사+마감일이 같은 기존 항목이 있으면 같은 공고로 본다.
GENERIC_ROLE_WORDS = {"정보통신", "정보기술", "정보화", "전산", "IT", "정보시스템",
                      "전산정보", "정보처리", "통신", "보안"}


def _dedupe_keywords(role: str) -> set[str]:
    """중복 판정용 역할 토큰: 급수/숫자(8급, 9급)도 유지해
    등급이 다른 직무('전산 8급' vs '전산 9급')를 구분한다."""
    words = re.findall(r"[가-힣A-Za-z0-9]{2,}", role or "")
    return {w for w in words if len(w) >= 2}


# 같은 직무를 가리키는 다른 표기 (중복 판정용 정규화).
# 예: '전산직'과 '정보기술'은 같은 직무를 가리키는 경우가 많다.
ROLE_SYNONYMS = {
    "전산직": "전산", "정보기술": "전산", "정보기술직": "전산",
    "소프트웨어": "개발", "개발자": "개발",
    "빅데이터": "데이터", "인공지능": "AI",
    "정보보안": "보안", "정보보호": "보안",
}


def _norm_role_tokens(role: str) -> set[str]:
    """역할 토큰을 동의어 정규화한 집합."""
    return {ROLE_SYNONYMS.get(w, w) for w in _dedupe_keywords(role)}


def is_generic_role(role: str) -> bool:
    """역할 표기가 generic 카테고리 단어만으로 돼 있으면 True.
    예: '정보통신', 'IT' → True. '전산 8급', '전산직', '정보통신직' → False."""
    kws = _dedupe_keywords(role)
    return bool(kws) and all(w in GENERIC_ROLE_WORDS for w in kws)


def _specific_overlap(a: set[str], b: set[str]) -> bool:
    """두 키워드 집합이 구체적인(비-generic) 키워드를 공유하면 True.
    generic 카테고리 단어만 공유하는 경우(예: '전산 8급' vs '전산 9급')는 False."""
    return any(w not in GENERIC_ROLE_WORDS for w in (a & b))


def roles_overlap(a: str, b: str) -> bool:
    """두 역할 표기가 구체적인 직무 키워드를 공유하면 True."""
    return _specific_overlap(_norm_role_tokens(a), _norm_role_tokens(b))


def _role_subset(a: str, b: str) -> bool:
    """a 역할의 정규화 토큰이 b 역할의 정규화 토큰에 모두 포함되면 True.
    (a가 b보다 덜 구체적인 표기 — 같은 공고를 덜 자세히 적은 경우.)"""
    at = _norm_role_tokens(a)
    bt = _norm_role_tokens(b)
    return bool(at) and at <= bt


def _role_base(role: str) -> str:
    """역할 표기에서 괄호 안 수식어(예: '(주니어)')를 빼고 정규화한다.
    마감형/상시 교차 비교(규칙 3)에서만 쓴다 — Muse가 역할 뒤에 붙인
    '(주니어)' 같은 표시 때문에 원문 제목과 글자가 달라지는 경우를 잡는다."""
    text = re.sub(r"\([^)]*\)", " ", role or "")
    text = re.sub(r"\[[^\]]*\]", " ", text)
    return norm_text(text)


# ---------------------------------------------------------------------------
# 수집기: 각 함수는 후보 dict 리스트를 반환한다. 실패하면 빈 리스트 + 로그.
# 후보 dict 공통 키: _target("public"|"private_dated"|"private_open"),
# _key(중복 식별자), 그 외는 배열 항목 필드와 동일.
# ---------------------------------------------------------------------------

BANNED_ALIO_IDX = {"307196"}  # 알리오 idx=307196 공고 제외 (사용자 지정)
CAFE_ID = 21737991
CAFE_MENUS = {193: "중앙공기업", 189: "지방공기업", 232: "대학/기타기관", 198: "인턴"}
BOARDLIST_API = "https://apis.naver.com/cafe-web/cafe-boardlist-api/v1/cafes/{cafe}/menus/{menu}/articles"
ARTICLE_API = "https://apis.naver.com/cafe-web/cafe-articleapi/v2.1/cafes/{cafe}/articles/{article}"


def _safe(fn, source: str):
    """소스별 실패 격리: 어떤 소스가 막혀도 전체 실행은 계속한다."""
    try:
        return fn()
    except Exception as exc:  # noqa: BLE001
        log.error("[%s] 수집 실패 (건너뜀): %s: %s", source, type(exc).__name__, str(exc)[:300])
        return []


# ---------------------------------------------------------------------------
# 알리오
# ---------------------------------------------------------------------------

def collect_alio(today: date, max_pages: int = 3, detail_max: int = 25) -> list[dict]:
    def run() -> list[dict]:
        s_date = (today - timedelta(days=62)).strftime("%Y.%m.%d")
        e_date = today.strftime("%Y.%m.%d")
        out: list[dict] = []
        detail_done = 0
        for page in range(1, max_pages + 1):
            url = (
                "https://job.alio.go.kr/recruit.do?pageNo=%d&s_date=%s&e_date=%s"
                "&area=R8018&order=REG_DATE&sort=DESC&pageSet=10" % (page, s_date, e_date)
            )
            html = fetch_with_backoff(url)
            soup = BeautifulSoup(html, "html.parser")
            rows = []
            for a in soup.find_all("a", href=re.compile(r"recruitview\.do\?idx=\d+")):
                tr = a.find_parent("tr")
                if not tr:
                    continue
                cells = [c.get_text(" ", strip=True) for c in tr.find_all(["td", "th"])]
                if len(cells) < 8:
                    continue
                idx = re.search(r"idx=(\d+)", a["href"]).group(1)
                rows.append({
                    "idx": idx,
                    "title": cells[2],
                    "company": norm_company(cells[3]),
                    "region": cells[4].split()[0] if cells[4] else "미표기",
                    "emp": re.sub(r"\s+", " ", cells[5]).strip(),
                    "reg": parse_iso_date(cells[6]),
                    "deadline": parse_iso_date(cells[7]),
                })
            log.info("[alio] page %d: %d rows", page, len(rows))
            for row in rows:
                if row["idx"] in BANNED_ALIO_IDX:
                    continue
                if row["deadline"] and row["deadline"] < today:
                    continue
                # 최근 14일 등록분만 상세 조회 (그보다 오래된 건 이미 수집된 것)
                if row["reg"] and (today - row["reg"]).days > 14:
                    continue
                if detail_done >= detail_max:
                    break
                detail_done += 1
                sleep_jitter(0.6, 1.4)
                cand = _alio_detail(row, today)
                if cand:
                    out.append(cand)
            if not rows:
                break
        return out

    return _safe(run, "alio")


def _alio_detail(row: dict, today: date) -> dict | None:
    url = f"https://job.alio.go.kr/recruitview.do?idx={row['idx']}"
    html = fetch_with_backoff(url)
    text = re.sub(r"<[^>]+>", "\n", html)
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n\s*\n+", "\n", text)

    def field(label: str) -> str:
        m = re.search(re.escape(label) + r"\s*\n([^\n]{1,200})", text)
        return m.group(1).strip() if m else ""

    fields_raw = field("근무분야")
    ncs_raw = ""
    m = re.search(r"모집분야[^\n]*\n([^\n]{1,300})", text)
    if m:
        ncs_raw = m.group(1)
    hay = f"{row['title']} {fields_raw} {ncs_raw}"
    if not has_it_keyword(hay):
        return None
    # IT 관련 근무분야만 골라낸다. 없으면 제목 괄호 안 분야 → 제목 순으로 찾고,
    # 그래도 없으면 버린다.
    it_roles = [f for f in re.split(r"[,/]", fields_raw) if has_it_keyword(f)]
    if not it_roles:
        it_roles = [f for f in re.split(r"[,./]", ncs_raw) if has_it_keyword(f)]
    if not it_roles:
        pm = re.search(r"\(([^()]*)\)", row["title"])
        if pm:
            it_roles = [f for f in re.split(r"[/,·]", pm.group(1)) if has_it_keyword(f)]
    if it_roles:
        role = ", ".join(it_roles)
    elif has_it_keyword(row["title"]):
        role = row["title"][:60]
    else:
        return None
    total = ""
    m = re.search(r"채용인원\s*\n\s*(\d+)\s*명", text)
    if m:
        total = m.group(1)
    period = field("채용기간")
    start = end = None
    m = re.search(r"(\d{2})\.(\d{2})\.(\d{2})\s*~\s*(\d{2})\.(\d{2})\.(\d{2})", period)
    if m:
        start = date(2000 + int(m.group(1)), int(m.group(2)), int(m.group(3)))
        end = date(2000 + int(m.group(4)), int(m.group(5)), int(m.group(6)))
    deadline = end or row["deadline"]
    if not deadline or deadline < today:
        return None
    headcount = f"미표기 (공고 전체 {total}명)" if total else "미표기"
    region = field("근무지") or row["region"] or "미표기"
    emp = field("고용형태") or row["emp"] or "미표기"
    return {
        "_target": "public",
        "_key": f"alio:{row['idx']}",
        "company": row["company"],
        "role": role,
        "cat": cat_for_role(role),
        "emp": emp,
        "headcount": headcount,
        "region": region,
        "start": start.isoformat() if start else None,
        "deadline": deadline.isoformat(),
        "time": None,
        "src": "알리오",
        "links": [{"label": "알리오 공고", "url": url}],
    }


# ---------------------------------------------------------------------------
# 올공인 (Firestore 직접 조회)
# ---------------------------------------------------------------------------

def collect_allgongin(today: date) -> list[dict]:
    def run() -> list[dict]:
        html = fetch_with_backoff("https://www.allgongin.com/")
        m_key = re.search(r"apiKey:\s*\"([^\"]+)\"", html)
        m_proj = re.search(r"projectId:\s*\"([^\"]+)\"", html)
        if not m_key or not m_proj:
            raise RuntimeError("올공인 페이지에서 Firebase 설정을 찾지 못함")
        api_key, project = m_key.group(1), m_proj.group(1)
        url = (
            f"https://firestore.googleapis.com/v1/projects/{project}"
            f"/databases/(default)/documents/jobs?pageSize=300&orderBy=createdAt%20desc&key={api_key}"
        )
        data = fetch_json(url)
        out: list[dict] = []
        for doc in data.get("documents", []):
            f = doc.get("fields", {})

            def sv(name: str) -> str:
                v = f.get(name, {})
                return v.get("stringValue", "") or ""

            def ts(name: str) -> str:
                v = f.get(name, {})
                return v.get("timestampValue", "") or ""

            if sv("careerType") and sv("careerType") != "신입":
                continue
            created = parse_iso_date(ts("createdAt")[:10])
            if created and (today - created).days > 14:
                continue
            title = sv("title")
            company = norm_company(sv("company"))
            ncs = sv("ncsCode")
            if not has_it_keyword(f"{title} {ncs}"):
                continue
            deadline = parse_iso_date(sv("deadline") or sv("closingDate"))
            if not deadline or deadline < today:
                continue
            it_bits = [p for p in re.split(r"[,./]", ncs) if has_it_keyword(p)]
            role = ", ".join(it_bits) if it_bits else (title or "전산")
            total = sv("recruitmentCount")
            headcount = f"미표기 (공고 전체 {total}명)" if total else "미표기"
            detail = sv("detailUrl")
            links = [{"label": "원문공고", "url": detail}] if detail else []
            doc_id = doc.get("name", "").rsplit("/", 1)[-1]
            out.append({
                "_target": "public",
                "_key": f"allgongin:{doc_id}",
                "company": company,
                "role": role,
                "cat": cat_for_role(role),
                "emp": sv("employmentType") or sv("jobType") or "미표기",
                "headcount": headcount,
                "region": sv("location") or "미표기",
                "start": None,
                "deadline": deadline.isoformat(),
                "time": None,
                "src": "올공인",
                "links": links,
            })
        log.info("[allgongin] %d candidates", len(out))
        return out

    return _safe(run, "allgongin")


# ---------------------------------------------------------------------------
# 링커리어
# ---------------------------------------------------------------------------

def collect_linkareer(today: date, max_pages: int = 3, detail_max: int = 30) -> list[dict]:
    def run() -> list[dict]:
        out: list[dict] = []
        detail_done = 0
        for page in range(1, max_pages + 1):
            url = (
                "https://linkareer.com/list/recruit?filterBy_activityTypeID=5"
                "&filterBy_categoryIDs=100003&filterBy_jobTypes=NEW&filterBy_status=OPEN"
                f"&orderBy_direction=DESC&orderBy_field=RECENT&page={page}"
            )
            html = fetch_with_backoff(url)
            items = []
            for m in re.finditer(
                r'<script type="application/ld\+json">(.*?)</script>', html, re.S
            ):
                try:
                    d = json.loads(m.group(1))
                except Exception:
                    continue
                if isinstance(d, dict) and d.get("@type") == "ItemList":
                    for el in d.get("itemListElement", []):
                        items.append({"name": el.get("name", ""), "url": el.get("url", "")})
            log.info("[linkareer] page %d: %d items", page, len(items))
            for it in items:
                name = it["name"]
                if not has_it_keyword(name):
                    continue
                mid = linkareer_id(it["url"])
                if not mid:
                    continue
                if detail_done >= detail_max:
                    break
                detail_done += 1
                sleep_jitter(0.6, 1.4)
                cand = _linkareer_detail(it, today)
                if cand:
                    out.append(cand)
            if not items:
                break
        return out

    return _safe(run, "linkareer")


def _linkareer_detail(item: dict, today: date) -> dict | None:
    html = fetch_with_backoff(item["url"])
    job = None
    for m in re.finditer(r'<script type="application/ld\+json">(.*?)</script>', html, re.S):
        try:
            d = json.loads(m.group(1))
        except Exception:
            continue
        if isinstance(d, dict) and d.get("@type") == "JobPosting":
            job = d
            break
    if not job:
        return None
    title = job.get("title", "") or item["name"]
    company = ""
    mm = re.match(r"\[(.*?)\]\s*(.*)", title)
    if mm:
        company, title = norm_company(mm.group(1)), mm.group(2)
    else:
        org = job.get("hiringOrganization") or {}
        company = norm_company(org.get("name", ""))
    valid = job.get("validThrough", "")
    deadline = parse_iso_date(valid[:10])
    region = "미표기"
    locs = job.get("jobLocation") or []
    if locs:
        addr = (locs[0].get("address") or {})
        region = " ".join(x for x in [addr.get("addressRegion", ""), addr.get("addressLocality", "")] if x) or "미표기"
    posted = parse_iso_date((job.get("datePosted", "") or "")[:10])
    period = ""
    if posted and deadline:
        period = f"{posted.strftime('%Y.%m.%d')} ~ {deadline.strftime('%Y.%m.%d')}"
    elif deadline:
        period = f"~ {deadline.strftime('%Y.%m.%d')}"
    base = {
        "company": company,
        "role": title,
        "exp": "신입",
        "essay": "미표기",
        "period": period,
        "region": region,
        "url": item["url"],
    }
    if deadline and deadline >= today:
        return {"_target": "private_dated", "_key": f"linkareer:{linkareer_id(item['url'])}",
                "deadline": deadline.isoformat(), **base}
    if not deadline:
        return {"_target": "private_open", "_key": f"linkareer:{linkareer_id(item['url'])}",
                "close": "채용 시 마감", **base}
    return None


# ---------------------------------------------------------------------------
# 인크루트 (best-effort)
# ---------------------------------------------------------------------------

def collect_incruit(today: date) -> list[dict]:
    def run() -> list[dict]:
        url = ("https://job.incruit.com/jobdb_list/searchjob.asp"
               "?jobty=4&jobty=1&compty=5&searchtype=group")
        html = fetch_with_backoff(url)
        soup = BeautifulSoup(html, "html.parser")
        out: list[dict] = []
        seen: set[str] = set()
        for a in soup.find_all("a", href=re.compile(r"jobpost\.asp\?job=\d+")):
            href = a["href"]
            m = re.search(r"job=(\d+)", href)
            if not m or m.group(1) in seen:
                continue
            seen.add(m.group(1))
            title = a.get_text(" ", strip=True)
            if not has_it_keyword(title):
                continue
            # 카드형 목록: li > div.cell_first(회사명) / div.cell_last(마감일)
            company = ""
            deadline = None
            li = a.find_parent("li")
            if li:
                first = li.find("div", class_="cell_first")
                if first:
                    ft = first.get_text(" ", strip=True)
                    company = norm_company(ft.split("관심기업")[0].strip())
                last = li.find("div", class_="cell_last")
                if last:
                    deadline = parse_md_deadline(last.get_text(" ", strip=True), today)
            if not company:
                # 구형 테이블 레이아웃 폴백
                tr = a.find_parent("tr")
                cells = [c.get_text(" ", strip=True) for c in tr.find_all(["td", "th"])] if tr else []
                if cells:
                    company = norm_company(cells[0])
                    for c in cells:
                        d = parse_iso_date(c)
                        if d:
                            deadline = d
                            break
            full_url = href if href.startswith("http") else "https://job.incruit.com/jobdb_info/" + href.lstrip("/")
            base = {
                "company": company,
                "role": title,
                "exp": "신입",
                "essay": "미표기",
                "period": "",
                "region": "미표기",
                "url": full_url,
            }
            if deadline and deadline >= today:
                out.append({"_target": "private_dated", "_key": f"incruit:{m.group(1)}",
                            "deadline": deadline.isoformat(), **base})
            elif not deadline:
                out.append({"_target": "private_open", "_key": f"incruit:{m.group(1)}",
                            "close": "채용 시 마감", **base})
        log.info("[incruit] %d candidates", len(out))
        return out

    return _safe(run, "incruit")


# ---------------------------------------------------------------------------
# 네이버 카페 21737991 (내부 JSON API 우선, Playwright 폴백)
# ---------------------------------------------------------------------------

def _parse_cafe_subject(subject: str, today: date, is_intern_board: bool):
    """제목에서 회사명/분야/마감일/전체인원을 뽑는다.
    예: '[기관명 채용] 정규직/계약직 신입 (정보기술/...) (~12.15)'"""
    total = ""
    m = re.search(r"★?\s*총\s*(\d+)\s*명", subject)
    if m:
        total = m.group(1)
    company = ""
    # "[회사 채용]"을 제목 어디에서든 찾는다 (⭐ 뒤에 (지역)이 오는 제목도 있음).
    m = re.search(r"\[(.*?)\s*채용\]", subject)
    if m:
        company = norm_company(m.group(1))
    fields_text = ""
    m = re.search(r"\(([^()]*)\)\s*\(~", subject)
    if m:
        fields_text = m.group(1)
    deadline = parse_md_deadline(subject, today)
    # 고용형태: "]" 뒤 "~ (" 앞 구간
    emp = ""
    m = re.search(r"\]\s*([^(\[]*?)\s*\(", subject)
    if m:
        emp = norm_text(m.group(1))
    fields = [f.strip() for f in re.split(r"[/,·]", fields_text) if f.strip()]
    if is_intern_board:
        kept = [f for f in fields if has_it_keyword(f) or f in ("행정", "사무", "사무보조", "행정보조")]
    else:
        kept = [f for f in fields if has_it_keyword(f) and not is_excluded_only(f)]
    return company, kept, deadline, total, emp


def _extract_period_time(body_text: str, today: date):
    """본문에서 접수 시작일/마감 시각을 best-effort로 찾는다."""
    start = None
    m = re.search(r"(\d{1,2})월\s*(\d{1,2})일[^\n]{0,20}?부터", body_text)
    if m:
        try:
            cand = date(today.year, int(m.group(1)), int(m.group(2)))
            if cand <= today + timedelta(days=365):
                start = cand
        except ValueError:
            pass
    if start is None:
        m = re.search(r"(\d{1,2})\.(\d{1,2})\s*[~～-]", body_text)
        if m:
            try:
                cand = date(today.year, int(m.group(1)), int(m.group(2)))
                if cand <= today + timedelta(days=365):
                    start = cand
            except ValueError:
                pass
    time_str = None
    m = re.search(r"(\d{1,2})\s*시\s*(?:까지|마감)", body_text)
    if m:
        h = int(m.group(1))
        time_str = "23:59" if h >= 24 else f"{h:02d}:00"
    else:
        m = re.search(r"(\d{1,2}):(\d{2})\s*(?:까지|마감)", body_text)
        if m:
            time_str = f"{int(m.group(1)):02d}:{m.group(2)}"
    return start, time_str


def collect_cafe(today: date, max_pages: int = 15, article_max: int = 60,
                 existing_entries: list[dict] | None = None) -> list[dict]:
    def run() -> list[dict]:
        out: list[dict] = []
        article_done = 0
        skipped_early = 0
        api_ok = False
        # 제목만으로 이미 있는 공고인지 먼저 가려 본문 요청을 아낀다
        existing_map: dict[tuple[str, str], set[str]] = {}
        for e in (existing_entries or []):
            dl = e.get("deadline")
            if not dl:
                continue
            key = (norm_company(e.get("company", "")), dl)
            existing_map.setdefault(key, set()).update(_dedupe_keywords(e.get("role", "")))
        for menu_id, menu_name in CAFE_MENUS.items():
            is_intern = menu_id == 198
            for page in range(1, max_pages + 1):
                url = BOARDLIST_API.format(cafe=CAFE_ID, menu=menu_id)
                url += f"?page={page}&perPage=15"
                try:
                    data = fetch_json(url, referer="https://cafe.naver.com/")
                except Exception as exc:  # noqa: BLE001
                    log.warning("[cafe] menu %s page %d API 실패: %s", menu_id, page, str(exc)[:150])
                    break
                api_ok = True
                articles = (data.get("result") or {}).get("articleList", [])
                if not articles:
                    break
                oldest = None
                for wrap in articles:
                    item = wrap.get("item", {})
                    subject = item.get("subject", "") or ""
                    article_id = item.get("articleId")
                    if not article_id:
                        continue
                    ts = item.get("writeDateTimestamp")
                    if ts:
                        try:
                            wd = datetime.fromtimestamp(ts / 1000, tz=KST).date()
                            oldest = wd if oldest is None or wd < oldest else oldest
                        except Exception:
                            pass
                    company, kept, deadline, total, emp = _parse_cafe_subject(subject, today, is_intern)
                    if not company or not kept or not deadline:
                        continue
                    if deadline < today:
                        continue
                    # 이미 사이트에 있는 공고면 본문을 가져오지 않는다
                    ekey = (norm_company(company), deadline.isoformat())
                    if ekey in existing_map and (
                            _specific_overlap(_dedupe_keywords(" ".join(kept)), existing_map[ekey])
                            or is_generic_role(" ".join(kept))):
                        skipped_early += 1
                        continue
                    if article_done >= article_max:
                        break
                    article_done += 1
                    sleep_jitter(0.4, 1.0)
                    cand = _cafe_article(article_id, company, kept, deadline, total, emp, is_intern, today)
                    if cand:
                        out.append(cand)
                # 30일보다 오래된 글만 있는 페이지는 더 뒤지지 않는다
                if oldest and (today - oldest).days > 30:
                    break
                sleep_jitter(0.5, 1.2)
            log.info("[cafe] menu %s(%s) done, 누적 %d건", menu_id, menu_name, len(out))
        log.info("[cafe] 본문 조회 %d건, 제목만으로 이미 있음 %d건", article_done, skipped_early)
        if not api_ok:
            log.warning("[cafe] JSON API가 전혀 동작하지 않음 — Playwright 폴백 시도")
            out.extend(collect_cafe_playwright(today))
        return out

    return _safe(run, "cafe")


def _cafe_article(article_id: int, company: str, kept_fields: list[str],
                  deadline: date, total: str, emp: str, is_intern: bool,
                  today: date) -> dict | None:
    body_text = ""
    try:
        url = ARTICLE_API.format(cafe=CAFE_ID, article=article_id)
        data = fetch_json(url, referer="https://cafe.naver.com/")
        article = (data.get("result") or {}).get("article", {})
        html = article.get("contentHtml") or ""
        body_text = re.sub(r"<[^>]+>", " ", html)
        body_text = re.sub(r"\s+", " ", body_text)
    except Exception as exc:  # noqa: BLE001
        log.warning("[cafe] 글 본문 조회 실패 #%s: %s", article_id, str(exc)[:120])
    start, time_str = _extract_period_time(body_text, today)
    role = ", ".join(kept_fields)
    headcount = f"미표기 (공고 전체 {total}명)" if total else "미표기"
    return {
        "_target": "public",
        "_key": f"cafe:{article_id}",
        "company": company,
        "role": role,
        "cat": cat_for_role(role, is_intern=is_intern),
        "emp": emp or ("체험형인턴" if is_intern else "미표기"),
        "headcount": headcount,
        "region": "미표기",
        "start": start.isoformat() if start else None,
        "deadline": deadline.isoformat(),
        "time": time_str,
        "src": "네이버 카페",
        "links": [{"label": "원문 공고 (카페)",
                   "url": f"https://cafe.naver.com/studentstudyhard/{article_id}"}],
    }


# ---------------------------------------------------------------------------
# 로컬 CONNECT 중계 (프록시 환경 전용)
# ---------------------------------------------------------------------------
# 이 환경의 프록시는 Chromium의 CONNECT를 거부하므로, Playwright는 로컬
# 중계(127.0.0.1)에 CONNECT하고 중계가 프록시에 터널을 이어준다.
# 프록시가 없는 환경(GitHub Actions)에서는 중계를 안 쓴다.

_RELAY_LOCK = threading.Lock()
_RELAY_PORT: int | None = None
_RELAY_STARTED = False


def _relay_upstream():
    url = os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY") or ""
    if not url:
        return None
    u = urlparse(url)
    if not u.hostname:
        return None
    auth = None
    if u.username:
        auth = base64.b64encode(f"{u.username}:{u.password or ''}".encode()).decode()
    return u.hostname, u.port or 3128, auth


def _relay_handle(client: socket.socket, upstream):
    try:
        client.settimeout(30)
        buf = b""
        while b"\r\n\r\n" not in buf:
            chunk = client.recv(4096)
            if not chunk:
                return
            buf += chunk
            if len(buf) > 65536:
                return
        head, rest = buf.split(b"\r\n\r\n", 1)
        lines = head.split(b"\r\n")
        parts = lines[0].decode("latin-1").split(" ")
        if len(parts) < 2 or parts[0].upper() != "CONNECT":
            try:
                client.sendall(b"HTTP/1.1 405 Method Not Allowed\r\n\r\n")
            except OSError:
                pass
            return
        target = parts[1]
        host, port, auth = upstream
        up = socket.create_connection((host, port), timeout=30)
        hdrs = [f"CONNECT {target} HTTP/1.1", f"Host: {target}", "Proxy-Connection: keep-alive"]
        for ln in lines[1:]:
            ls = ln.decode("latin-1")
            if ls.lower().startswith("user-agent:"):
                hdrs.append(ls)
        if auth:
            hdrs.append(f"Proxy-Authorization: Basic {auth}")
        up.sendall(("\r\n".join(hdrs) + "\r\n\r\n").encode("latin-1"))
        resp = b""
        up.settimeout(30)
        while b"\r\n\r\n" not in resp:
            chunk = up.recv(4096)
            if not chunk:
                break
            resp += chunk
        client.sendall(resp)
        if not resp.startswith(b"HTTP/1.1 200"):
            up.close()
            return
        if rest:
            up.sendall(rest)
        socks = [client, up]
        try:
            while socks:
                r, _, _ = select.select(socks, [], [], 60)
                if not r:
                    break
                for s in r:
                    try:
                        data = s.recv(65536)
                    except OSError:
                        data = b""
                    if not data:
                        socks.remove(s)
                        continue
                    other = up if s is client else client
                    try:
                        other.sendall(data)
                    except OSError:
                        return
        finally:
            up.close()
    except Exception:
        return
    finally:
        try:
            client.close()
        except OSError:
            pass


def _relay_server(port_holder, upstream):
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind(("127.0.0.1", 0))
    port_holder.append(srv.getsockname()[1])
    srv.listen(50)
    while True:
        try:
            conn, _ = srv.accept()
        except OSError:
            break
        threading.Thread(target=_relay_handle, args=(conn, upstream), daemon=True).start()


def get_relay_proxy():
    """egress 프록시 환경이 있으면 로컬 중계 프록시 dict를, 없으면 None을 돌려준다."""
    global _RELAY_PORT, _RELAY_STARTED
    upstream = _relay_upstream()
    if not upstream:
        return None
    with _RELAY_LOCK:
        if not _RELAY_STARTED:
            holder: list[int] = []
            threading.Thread(target=_relay_server, args=(holder, upstream), daemon=True).start()
            for _ in range(50):
                if holder:
                    break
                time.sleep(0.1)
            if not holder:
                log.warning("[relay] 중계 시작 실패 — 프록시 없이 시도한다")
                return None
            _RELAY_PORT = holder[0]
            _RELAY_STARTED = True
            log.info("[relay] 로컬 중계 시작: 127.0.0.1:%d -> %s:%d",
                     _RELAY_PORT, upstream[0], upstream[1])
        return {"server": f"http://127.0.0.1:{_RELAY_PORT}", "bypass": ""}


# ---------------------------------------------------------------------------
# Playwright (브라우저) — 실제 브라우저처럼 보이게 한다
# ---------------------------------------------------------------------------

PLAYWRIGHT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)


def _playwright_context(pw):
    """현실적인 브라우저 지문: UA, viewport, 한국어 locale, 타임존.
    프록시 환경에서는 로컬 중계를 경유하고 인증서 오류는 무시한다.
    프록시가 없으면 직접 연결한다."""
    proxy = get_relay_proxy()
    browser = pw.chromium.launch(headless=True, proxy=proxy)
    ctx = browser.new_context(
        user_agent=PLAYWRIGHT_UA,
        viewport={"width": 1366, "height": 768},
        locale="ko-KR",
        timezone_id="Asia/Seoul",
        ignore_https_errors=True,
        extra_http_headers={"Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7"},
    )
    return browser, ctx


def _human_delay(a: float = 1.0, b: float = 2.5) -> None:
    time.sleep(random.uniform(a, b))


def _with_playwright(fn, label: str):
    """Playwright 실행을 감싸서 실패 시 None + 로그만 남긴다."""
    try:
        from playwright.sync_api import sync_playwright
    except Exception as exc:  # noqa: BLE001
        log.warning("[%s] Playwright import 불가 (건너뜀): %s", label, exc)
        return None
    try:
        with sync_playwright() as pw:
            browser, ctx = _playwright_context(pw)
            try:
                return fn(ctx)
            finally:
                ctx.close()
                browser.close()
    except Exception as exc:  # noqa: BLE001
        log.warning("[%s] Playwright 실패 (건너뜀): %s: %s", label, type(exc).__name__, str(exc)[:200])
        return None


def _goto_with_retry(page, url: str, label: str, tries: int = 3) -> bool:
    for attempt in range(tries):
        try:
            page.goto(url, timeout=30000, wait_until="domcontentloaded")
            page.wait_for_timeout(int(random.uniform(1500, 3000)))
            return True
        except Exception as exc:  # noqa: BLE001
            log.warning("[%s] goto 실패 (%d/%d): %s", label, attempt + 1, tries, str(exc)[:120])
            if attempt + 1 < tries:
                time.sleep(2 ** (attempt + 1) + random.uniform(0, 1))
    return False


def _read_cafe_list_page(page, today: date, menu_id: int) -> list[dict]:
    """이미 열린 카페 목록 페이지에서 글 링크를 읽어 후보로 바꾼다."""
    is_intern = menu_id == 198
    out: list[dict] = []
    try:
        page.wait_for_selector("a[href*='/articles/']", timeout=20000)
    except Exception:
        return out
    try:
        rows = page.query_selector_all("a[href*='/articles/']")
        seen: set[str] = set()
        for a in rows[:40]:
            href = a.get_attribute("href") or ""
            m = re.search(r"/articles/(\d+)", href)
            if not m or m.group(1) in seen:
                continue
            seen.add(m.group(1))
            title = (a.inner_text() or "").strip()
            company, kept, deadline, total, emp = _parse_cafe_subject(title, today, is_intern)
            if not company or not kept or not deadline or deadline < today:
                continue
            cand = _cafe_article(int(m.group(1)), company, kept, deadline, total, emp, is_intern, today)
            if cand:
                out.append(cand)
            _human_delay(0.3, 0.8)
    except Exception as exc:  # noqa: BLE001
        log.warning("[cafe-pw] menu %s 파싱 실패: %s", menu_id, str(exc)[:150])
    return out


def _close_login_popup(page) -> None:
    """로그인 팝업이 뜨면 닫기 버튼을 눌러 닫는다 (없으면 무시)."""
    for sel in ("button[aria-label='닫기']", "button:has-text('닫기')",
                ".btn_close", "[class*='close']"):
        try:
            btn = page.query_selector(sel)
            if btn and btn.is_visible():
                btn.click(timeout=3000)
                _human_delay(0.5, 1.0)
                return
        except Exception:
            continue
    try:
        page.keyboard.press("Escape")
    except Exception:
        pass


def collect_cafe_playwright(today: date) -> list[dict]:
    """JSON API가 막혔을 때만 쓰는 폴백: 실제 카페 목록 페이지를 읽는다.
    PC(f-e) → 모바일(m.cafe) 순으로 시도한다."""

    def run(ctx):
        out: list[dict] = []
        page = ctx.new_page()
        for menu_id in (193, 189, 232, 198):
            got: list[dict] = []
            url = f"https://cafe.naver.com/f-e/cafes/{CAFE_ID}/menus/{menu_id}?page=1"
            if _goto_with_retry(page, url, "cafe-pw"):
                _close_login_popup(page)
                got = _read_cafe_list_page(page, today, menu_id)
                if not got:
                    # 팝업을 닫고 새로고침해 로그인 없이 다시 읽는다
                    try:
                        page.reload(wait_until="domcontentloaded", timeout=30000)
                        page.wait_for_timeout(int(random.uniform(1500, 3000)))
                        _close_login_popup(page)
                        got = _read_cafe_list_page(page, today, menu_id)
                    except Exception as exc:  # noqa: BLE001
                        log.warning("[cafe-pw] menu %s 새로고침 실패: %s", menu_id, str(exc)[:120])
            if not got:
                # 대안: 모바일 웹 목록 페이지
                m_url = (f"https://m.cafe.naver.com/ArticleList.nhn?search.clubid={CAFE_ID}"
                         f"&search.menuid={menu_id}&search.page=1")
                if _goto_with_retry(page, m_url, "cafe-pw-mobile"):
                    _close_login_popup(page)
                    got = _read_cafe_list_page(page, today, menu_id)
                if got:
                    log.info("[cafe-pw] menu %s: 모바일 경로로 %d건 수집", menu_id, len(got))
                else:
                    log.warning("[cafe-pw] menu %s: PC·모바일 모두 실패", menu_id)
            out.extend(got)
            _human_delay(1.0, 2.0)
        page.close()
        return out

    return _with_playwright(run, "cafe-pw") or []


def collect_jasoseol(today: date) -> list[dict]:
    """자소설(Cloudflare) — Playwright로 시도하고 막히면 건너뛴다."""

    def run(ctx):
        page = ctx.new_page()
        if not _goto_with_retry(page, "https://jasoseol.com/recruit", "jasoseol"):
            page.close()
            return []
        # Cloudflare 챌린지/차단 대기 (최대 30초).
        # "Attention Required"는 하드 차단이라 기다려도 안 풀리므로 바로 건너뛴다.
        for _ in range(10):
            title = page.title() or ""
            if "Attention Required" in title:
                log.warning("[jasoseol] Cloudflare 하드 차단 (건너뜀)")
                page.close()
                return []
            if "Just a moment" not in title and "Cloudflare" not in title:
                break
            page.wait_for_timeout(3000)
        if "Just a moment" in (page.title() or ""):
            log.warning("[jasoseol] Cloudflare 챌린지에 막힘 (건너뜀)")
            page.close()
            return []
        _human_delay(1.5, 3.0)
        out: list[dict] = []
        try:
            cards = page.query_selector_all("a[href*='recruit']")
            seen: set[str] = set()
            for a in cards[:60]:
                href = a.get_attribute("href") or ""
                text = (a.inner_text() or "").strip()
                if not text or not has_it_keyword(text):
                    continue
                key = href or text[:60]
                if key in seen:
                    continue
                seen.add(key)
                deadline = parse_iso_date(text)
                if not deadline:
                    m = re.search(r"(\d{1,2})[./](\d{1,2})", text)
                    deadline = parse_md_deadline(m.group(0), today) if m else None
                base = {
                    "company": "미표기",
                    "role": norm_text(text)[:120],
                    "exp": "신입",
                    "essay": "미표기",
                    "period": "",
                    "region": "미표기",
                    "url": href if href.startswith("http") else f"https://jasoseol.com{href}",
                }
                if deadline and deadline >= today:
                    out.append({"_target": "private_dated", "_key": f"jasoseol:{key}",
                                "deadline": deadline.isoformat(), **base})
                elif not deadline:
                    out.append({"_target": "private_open", "_key": f"jasoseol:{key}",
                                "close": "채용 시 마감", **base})
        except Exception as exc:  # noqa: BLE001
            log.warning("[jasoseol] 파싱 실패: %s", str(exc)[:150])
        page.close()
        return out

    return _safe(lambda: _with_playwright(run, "jasoseol") or [], "jasoseol")


def _parse_ko_deadline(text: str, today: date):
    """'12월 17일(목) 10:00 마감' 같은 한글 날짜를 (date, 'HH:MM')로 바꾼다."""
    m = re.search(r"(\d{1,2})월\s*(\d{1,2})일", text)
    if not m:
        return None, None
    dl = parse_md_deadline(f"{int(m.group(1))}.{int(m.group(2))}", today)
    t = None
    tm = re.search(r"(\d{1,2}):(\d{2})", text)
    if tm:
        t = f"{int(tm.group(1)):02d}:{tm.group(2)}"
    return dl, t


def _gongjunmo_cards(today: date):
    """공준모 홈(intro) HTML에서 정규직 캘린더 카드들을 뽑는다.
    카드 = <a href='.../studentstudyhard/{articleId}'>제목/분야/마감일</a>.
    회사명은 카드 이미지 안에만 있어 HTML 본문에는 없다 — 제목(회사명)은
    boardlist API로 따로 조회한다."""
    html = fetch_text_cp949(
        "https://cafe.naver.com/MyCafeIntro.nhn?clubid=21737991",
        referer="https://cafe.naver.com/")
    pat = re.compile(
        r'<a href="https://cafe\.naver\.com/studentstudyhard/(\d+)"[^>]*>(.*?)</a>', re.S)
    cards = []
    seen: set[int] = set()
    for m in pat.finditer(html):
        aid = int(m.group(1))
        txt = re.sub(r"<[^>]+>", "|", m.group(2))
        parts = [p.strip() for p in txt.split("|") if p.strip()]
        # 카드마다 이미지를 감싼 <a>와 텍스트를 감싼 <a>가 따로 있다.
        # 이미지 <a>는 텍스트가 없어 스킵되고, 텍스트 <a>에서만 카드가 된다.
        # (seen 검사는 유효한 카드를 찾은 뒤에야 한다 — 이미지 <a>가
        #  먼저 나오므로, 먼저 seen에 넣으면 텍스트 <a>가 버려진다.)
        if len(parts) < 3 or "마감" not in parts[-1]:
            continue
        if aid in seen:
            continue
        seen.add(aid)
        deadline, time_str = _parse_ko_deadline(parts[-1], today)
        if not deadline or deadline < today:
            continue
        cards.append({
            "article_id": aid,
            "title_hint": parts[0],
            "fields_text": parts[1],
            "deadline": deadline,
            "time": time_str,
        })
    return cards


def _boardlist_subject_map(want_ids: set[int], max_pages: int = 15):
    """4개 메뉴 boardlist를 훑어 {articleId: subject} 맵을 만든다.
    찾는 글을 전부 찾으면 조기 종료한다."""
    idmap: dict[int, str] = {}
    for menu_id in CAFE_MENUS:
        for page in range(1, max_pages + 1):
            try:
                data = fetch_json(
                    BOARDLIST_API.format(cafe=CAFE_ID, menu=menu_id) + f"?page={page}&perPage=15",
                    referer="https://cafe.naver.com/")
            except Exception as exc:  # noqa: BLE001
                log.warning("[gongjunmo] boardlist menu %s p%d 실패: %s",
                            menu_id, page, str(exc)[:100])
                break
            articles = (data.get("result") or {}).get("articleList", [])
            if not articles:
                break
            for wrap in articles:
                item = wrap.get("item", {})
                aid = item.get("articleId")
                if aid:
                    idmap.setdefault(aid, item.get("subject", "") or "")
            if want_ids and want_ids <= set(idmap):
                return idmap
            sleep_jitter(0.3, 0.8)
    return idmap


def collect_gongjunmo(today: date) -> list[dict]:
    """공준모 정규직 캘린더 — HTTP만으로 수집한다 (Playwright 불필요).
    홈 HTML에서 캘린더 카드를 뽑고, boardlist API로 글 제목을 조회해
    전산/IT만 후보로 만든다. 제목을 못 찾은 카드는 건너뛴다.
    (카페 21737991이 곧 studentstudyhard 카페 본체라 글 API에도 같은 ID를 쓴다.)"""

    def run() -> list[dict]:
        cards = _gongjunmo_cards(today)
        log.info("[gongjunmo] 캘린더 카드 %d개", len(cards))
        if not cards:
            return []
        want = {c["article_id"] for c in cards}
        idmap = _boardlist_subject_map(want)
        out: list[dict] = []
        for c in cards:
            subject = idmap.get(c["article_id"], "")
            if not subject:
                log.warning("[gongjunmo] 제목 조회 실패 #%d (건너뜀)", c["article_id"])
                continue
            company, kept, deadline, total, emp = _parse_cafe_subject(subject, today, False)
            if not company or not kept or not deadline or deadline < today:
                continue
            if c["deadline"] and c["deadline"] != deadline:
                deadline = c["deadline"]
            cand = _cafe_article(c["article_id"], company, kept, deadline, total, emp, False, today)
            if cand:
                if c["time"] and not cand.get("time"):
                    cand["time"] = c["time"]
                out.append(cand)
            sleep_jitter(0.3, 0.8)
        log.info("[gongjunmo] %d candidates", len(out))
        return out

    return _safe(run, "gongjunmo")


# ---------------------------------------------------------------------------
# 병합: 기존 데이터와 대조해 추가/제거/NEW 회전 후 index.html을 직접 고친다
# ---------------------------------------------------------------------------

ARRAY_NAMES = ["POSTINGS", "PRIVATE_DATED", "PRIVATE_OPEN"]


def load_existing(src: str):
    """세 배열의 항목을 파싱해 {배열명: [(start, end, dict)]} 로 돌려준다."""
    existing: dict[str, list] = {}
    for name in ARRAY_NAMES:
        start, end = find_array_span(src, name)
        entries = list(iter_entries(src, start, end))
        existing[name] = entries
    return existing


def _same_source_diff_id(cand_key: str, e_keys: set[str]) -> bool:
    """후보와 기존 항목이 같은 소스(접두사)인데 ID가 다르면 True (다른 공고)."""
    if not cand_key or ":" not in cand_key:
        return False
    prefix = cand_key.split(":", 1)[0] + ":"
    return any(k.startswith(prefix) and k != cand_key for k in e_keys)


def is_duplicate(cand: dict, existing_entries: list, today: date) -> bool:
    """후보가 기존 항목과 같은 공고인지 본다. 세 배열을 한 번에 검사한다.
    규칙:
      (1) 소스 식별자(_key)가 같으면 같은 공고.
      (2) 같은 회사·같은 마감일 + 직무 키워드 겹침이면 같은 공고.
          단, 후보 역할이 generic 카테고리 단어만이면(예: '정보통신')
          직무 겹침이 없어도 같은 공고로 본다 — generic 카드는 직무를
          특정하지 않으므로 회사+마감일만으로 충분하다.
          (기존 항목이 generic이고 후보가 구체적인 경우는 제외한다 —
          구체적인 후보는 새 정보이므로 추가한다.)
          후보 역할이 기존 역할보다 덜 구체적인 표기(정규화 토큰 부분집합)
          인 경우도 같은 공고로 본다 (예: '전산직' vs '정보기술 (KLWAVE…)').
      (3) 둘 중 하나라도 마감일이 없음(마감형/상시 교차) + 직무 표기가
          완전히 같거나(괄호 안 수식어 제외) 한쪽이 다른 쪽보다 덜 구체적인
          표기면 같은 공고. 같은 공고가 실행마다 마감형/상시로 바뀌는
          경우(링커리어 자동 만료일 등)를 잡는다.
          단, 같은 소스인데 ID가 다르면 다른 공고로 본다.
    """
    key = cand.get("_key", "")
    cand_company = norm_company(cand.get("company", ""))
    cand_dl = cand.get("deadline")
    cand_role = cand.get("role", "")
    cand_generic = is_generic_role(cand_role)
    for _, _, e in existing_entries:
        e_keys = entry_source_keys(e)
        if key and key in e_keys:
            return True
        if norm_company(e.get("company", "")) != cand_company:
            continue
        e_dl = e.get("deadline")
        e_role = e.get("role", "")
        if e_dl and cand_dl:
            if e_dl == cand_dl:
                if cand_generic:
                    return True
                if roles_overlap(e_role, cand_role):
                    return True
                if _role_subset(cand_role, e_role):
                    return True
        else:
            # 둘 중 하나라도 마감일이 없음 — 직무 표기가 완전히 같거나
            # 한쪽이 다른 쪽보다 덜 구체적인 표기면 같은 공고
            # (괄호 안 수식어는 빼고 비교한다)
            cand_base = _role_base(cand_role)
            e_base = _role_base(e_role)
            if cand_base and e_base and (
                    cand_base == e_base
                    or _role_subset(cand_base, e_base)
                    or _role_subset(e_base, cand_base)):
                if not _same_source_diff_id(key, e_keys):
                    return True
    return False


def _strip_isnew(entry_text: str) -> str:
    out = re.sub(r",\s*isNew:\s*true", "", entry_text)
    out = re.sub(r"isNew:\s*true,\s*", "", out)
    return out


def apply_update(index_path: Path, candidates: list[dict], today: date,
                 dry_run: bool = False) -> dict:
    src = index_path.read_text(encoding="utf-8")
    existing = load_existing(src)
    now = datetime.now(KST)

    # 새 후보를 배열별로 분류 + 중복 검사
    all_existing = []
    kept_keys: set[str] = set()
    for name in ARRAY_NAMES:
        for _, _, e in existing[name]:
            dl = parse_iso_date(e.get("deadline"))
            if dl and dl < today:
                continue  # 만료 — 아래에서 제거됨
            all_existing.append(e)
            kept_keys.update(entry_source_keys(e))

    added: dict[str, list[dict]] = {n: [] for n in ARRAY_NAMES}
    skipped: list[str] = []
    # 같은 실행 안에서 이미 받아들인 후보와도 중복 검사한다
    # (같은 공고가 마감형/상시 두 가지로 나오는 등, 실행 내 중복 방지).
    seen_keys: set[str] = set(kept_keys)
    seen_entries: list[dict] = list(all_existing)
    for cand in candidates:
        target = cand.get("_target", "public")
        array_name = {"public": "POSTINGS", "private_dated": "PRIVATE_DATED",
                      "private_open": "PRIVATE_OPEN"}.get(target, "POSTINGS")
        # 깨진 텍스트(인코딩 실패)나 회사명 없는 후보는 절대 추가하지 않는다
        comp = str(cand.get("company") or "")
        role = str(cand.get("role") or "")
        if not comp or "\ufffd" in comp or "\ufffd" in role:
            skipped.append(f"{comp or '?'} / {role[:30]} (회사명·직무 깨짐 또는 없음 — 건너뜀)")
            continue
        ckey = cand.get("_key", "")
        if ckey and ckey in seen_keys:
            skipped.append(f"{cand.get('company')} / {cand.get('role', '')[:30]} (이미 있음)")
            continue
        if is_duplicate(cand, [(0, 0, e) for e in seen_entries], today):
            skipped.append(f"{cand.get('company')} / {cand.get('role', '')[:30]} (회사·마감일 중복)")
            continue
        entry = {k: v for k, v in cand.items() if not k.startswith("_")}
        entry = {"company": entry.pop("company"), "isNew": True, **entry} \
            if "company" in entry else {**entry, "isNew": True}
        added[array_name].append(entry)
        if ckey:
            seen_keys.add(ckey)
        seen_entries.append(cand)

    removed: list[tuple[str, str, str]] = []

    # 배열별로 순차 처리한다 (배열을 고칠 때마다 오프셋을 다시 찾는다)
    for name in ARRAY_NAMES:
        start, end = find_array_span(src, name)
        entries = list(iter_entries(src, start, end))
        edits: list[tuple[int, int, str]] = []
        last_kept_line_end: int | None = None
        for s, e, entry in entries:
            dl = parse_iso_date(entry.get("deadline"))
            line_start = src.rfind("\n", 0, s) + 1
            line_end = src.find("\n", e)
            if line_end == -1:
                line_end = len(src)
            if dl and dl < today:
                removed.append((name, entry.get("company", ""), entry.get("role", "")[:40]))
                edits.append((line_start, line_end + 1, ""))
                continue
            if entry.get("isNew"):
                stripped = _strip_isnew(src[s:e])
                if stripped != src[s:e]:
                    edits.append((s, e, stripped))
            last_kept_line_end = line_end
        if added[name]:
            # 새 항목 삽입: 닫는 ']' 줄 바로 앞
            close_line_start = src.rfind("\n", 0, end - 1) + 1
            block = "\n".join(serialize_entry(x) for x in added[name]) + "\n"
            # 마지막 유지 항목에 쉼표가 없으면 붙인다
            if last_kept_line_end is not None:
                tail = src[:last_kept_line_end].rstrip()
                if tail.endswith("}"):
                    edits.append((last_kept_line_end, last_kept_line_end, ","))
            edits.append((close_line_start, close_line_start, block))
        src = _apply_offsets(src, edits)

    # 헤더 수집 기준 날짜/시간 + 데이터 블록 주석 갱신
    src = re.sub(r"수집 기준: <b>[^<]*</b>", f"수집 기준: <b>{kst_now_str()}</b>", src)
    src = re.sub(
        r"// \d{4}-\d{2}-\d{2} \d{2}:\d{2} KST 수집분\.",
        f"// {now.strftime('%Y-%m-%d %H:%M')} KST 수집분.",
        src,
    )
    src = re.sub(
        r"\(현재 표시 중: [^)]*\)",
        f"(현재 표시 중: {now.strftime('%Y-%m-%d %H:%M')} 자동 업데이트 추가분)",
        src,
    )

    stats = {
        "removed": removed,
        "added": {k: len(v) for k, v in added.items() if v},
        "added_entries": added,
        "skipped": skipped,
    }
    if dry_run:
        return stats
    # 검증: 고친 파일을 다시 파싱해 배열이 온전한지 확인한다
    try:
        load_existing(src)
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(f"수정 후 검증 실패 (파일을 고치지 않음): {exc}")
    index_path.write_text(src, encoding="utf-8")
    return stats


def _apply_offsets(src: str, edits: list[tuple[int, int, str]]) -> str:
    out = []
    pos = 0
    for s, e, rep in sorted(edits):
        if s < pos:
            continue
        out.append(src[pos:s])
        out.append(rep)
        pos = e
    out.append(src[pos:])
    return "".join(out)


# ---------------------------------------------------------------------------
# 메인
# ---------------------------------------------------------------------------

COLLECTORS = {
    "alio": collect_alio,
    "allgongin": collect_allgongin,
    "linkareer": collect_linkareer,
    "incruit": collect_incruit,
    "cafe": collect_cafe,
    "gongjunmo": collect_gongjunmo,
    "jasoseol": collect_jasoseol,
}


def main() -> int:
    ap = argparse.ArgumentParser(description="채용공고 사이트 자동 업데이트 수집기")
    ap.add_argument("--index", default=str(DEFAULT_INDEX), help="index.html 경로")
    ap.add_argument("--dry-run", action="store_true", help="변경하지 않고 결과만 출력")
    ap.add_argument("--no-playwright", action="store_true", help="Playwright 소스 건너뛰기")
    ap.add_argument("--sources", default=",".join(COLLECTORS),
                    help="실행할 소스 (콤마 구분)")
    ap.add_argument("--max-pages", type=int, default=15, help="카페 메뉴당 최대 페이지")
    args = ap.parse_args()

    today = today_kst()
    log.info("실행일(KST): %s, index: %s, dry-run: %s", today, args.index, args.dry_run)
    index_path = Path(args.index)
    if not index_path.exists():
        log.error("index.html을 찾을 수 없습니다: %s", index_path)
        return 2

    wanted = [s.strip() for s in args.sources.split(",") if s.strip()]
    if args.no_playwright:
        # 공준모는 HTTP만으로 수집하므로 제외하지 않는다 (자소설만 브라우저 필요)
        wanted = [s for s in wanted if s not in ("jasoseol",)]

    # 카페 수집기가 제목만으로 중복을 미리 가를 수 있게 기존 항목을 넘긴다
    existing_entries: list[dict] = []
    for _entries in load_existing(index_path.read_text(encoding="utf-8")).values():
        existing_entries.extend(e for _, _, e in _entries)

    all_candidates: list[dict] = []
    per_source: dict[str, int] = {}
    for name in wanted:
        fn = COLLECTORS.get(name)
        if not fn:
            log.warning("알 수 없는 소스: %s", name)
            continue
        try:
            if name == "cafe":
                got = fn(today, max_pages=args.max_pages, existing_entries=existing_entries)
            else:
                got = fn(today)
        except Exception as exc:  # noqa: BLE001
            log.error("[%s] 예외 (건너뜀): %s", name, exc)
            got = []
        per_source[name] = len(got)
        all_candidates.extend(got)
        if got:
            sleep_jitter(1.0, 2.0)

    log.info("수집 완료: %s", per_source)
    try:
        stats = apply_update(index_path, all_candidates, today, dry_run=args.dry_run)
    except Exception as exc:  # noqa: BLE001
        log.error("병합 실패: %s", exc)
        return 2

    print("\n===== 결과 요약 =====")
    print(f"날짜(KST): {today} / dry-run: {args.dry_run}")
    print(f"소스별 후보: {per_source}")
    print(f"추가될 공고: {stats['added']}")
    for arr, entries in stats.get("added_entries", {}).items():
        for e in entries:
            print(f"  + [{arr}] {e.get('company')} / {e.get('role', '')[:40]} "
                  f"(마감 {e.get('deadline')}, {e.get('headcount', '')})")
    if stats["removed"]:
        print("제거될 만료 공고:")
        for arr, comp, role in stats["removed"]:
            print(f"  - [{arr}] {comp} {role}")
    if stats["skipped"]:
        print(f"중복으로 건너뜀: {len(stats['skipped'])}건")
        for s in stats["skipped"][:20]:
            print(f"  - {s}")
    if args.dry_run:
        print("(dry-run: 파일을 변경하지 않았습니다)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
