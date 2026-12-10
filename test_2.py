"""기사마다 새 Chrome 세션을 열어 raw_text를 날짜별 뉴스 DB에 저장합니다."""

import argparse
from contextlib import closing
from pathlib import Path
import sqlite3
import threading
import time

import requests
from selenium.common.exceptions import (
    InvalidSessionIdException,
    NoSuchDriverException,
    NoSuchWindowException,
    SessionNotCreatedException,
)
from urllib3.exceptions import HTTPError, MaxRetryError, NewConnectionError, ProtocolError

from test import (
    ARTICLE_INTERVAL,
    DB_PATH,
    FEEDS,
    MAX_ATTEMPTS,
    RETRY_SECONDS,
    BrowserCollector,
    DailyDatabases,
    RateLimitedError,
    log,
    now,
    parse_retry_after,
    poll_feeds,
    rss_loop,
)


DRIVER_DISCONNECTED = (
    ConnectionError,
    InvalidSessionIdException,
    MaxRetryError,
    NewConnectionError,
    NoSuchWindowException,
    ProtocolError,
)


class BrowserUnavailable(RuntimeError):
    """ChromeDriver가 새 세션을 시작할 수 없는 상태."""


class GoogleNewsPaused(RuntimeError):
    """다른 수집 작업에서 확인한 Google 뉴스 요청 제한이 유지되고 있는 상태."""


class GoogleNewsCooldown:
    def __init__(self, db_path, *, fallback_delays=None):
        self.path = db_path.with_suffix(".google-news.sqlite3")
        self.fallback_delays = fallback_delays
        with closing(sqlite3.connect(self.path)) as connection, connection:
            connection.execute("""
                CREATE TABLE IF NOT EXISTS cooldown (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    retry_at REAL NOT NULL
                )
            """)
            if self.fallback_delays is not None:
                connection.execute("""
                    CREATE TABLE IF NOT EXISTS fallback_steps (
                        source TEXT PRIMARY KEY,
                        step INTEGER NOT NULL
                    )
                """)

    def remaining(self):
        with closing(sqlite3.connect(self.path)) as connection:
            row = connection.execute("SELECT retry_at FROM cooldown WHERE id = 1").fetchone()
        return max(0, row[0] - time.time()) if row else 0

    def record_limit(self, source, retry_after):
        delay = parse_retry_after(retry_after)
        with closing(sqlite3.connect(self.path)) as connection, connection:
            if self.fallback_delays is None:
                if delay is None or source == "rss":
                    delay = max(RETRY_SECONDS, delay or 0)
            elif delay is None:
                step, = connection.execute("""
                    INSERT INTO fallback_steps (source, step) VALUES (?, 0)
                    ON CONFLICT (source) DO UPDATE SET step = min(fallback_steps.step + 1, ?)
                    RETURNING step
                """, (source, len(self.fallback_delays) - 1)).fetchone()
                delay = self.fallback_delays[step]
            connection.execute("""
                INSERT INTO cooldown (id, retry_at) VALUES (1, ?)
                ON CONFLICT (id) DO UPDATE SET retry_at = max(cooldown.retry_at, excluded.retry_at)
            """, (time.time() + delay,))
        return delay

    def record_success(self, source):
        if self.fallback_delays is not None:
            with closing(sqlite3.connect(self.path)) as connection, connection:
                connection.execute("DELETE FROM fallback_steps WHERE source = ?", (source,))

    def wait(self, stop, *, once=False):
        while not stop.is_set():
            remaining = self.remaining()
            if not remaining:
                return True
            if once or stop.wait(min(remaining, threading.TIMEOUT_MAX)):
                break
        return False


def fetch_in_new_session(url, label, request_cooldown, *, browser_factory=None):
    if request_cooldown.remaining():
        raise GoogleNewsPaused
    log(f"{label} 페이지 요청: {url}")
    browser = (browser_factory or BrowserCollector)()
    try:
        return browser.fetch(url)
    except (NoSuchDriverException, SessionNotCreatedException) as error:
        raise BrowserUnavailable(str(error)) from error
    except DRIVER_DISCONNECTED as error:
        if browser.driver is None:
            raise BrowserUnavailable(str(error)) from error
        raise
    finally:
        try:
            browser.close()
        except (HTTPError, OSError) as error:
            log(f"Chrome 세션 종료 중 오류: {error}")


def process_article(databases, article, label, request_cooldown, *, browser_factory=None):
    raw_text = article["raw_text"]
    if not raw_text or not raw_text.strip():
        url = article["rss_url"]
        databases.update(article, status="fetching")
        try:
            original_url, raw_text = fetch_in_new_session(url, label, request_cooldown, browser_factory=browser_factory)
        except DRIVER_DISCONNECTED as error:
            log(f"{label} Chrome 연결 끊김, 새 세션으로 1회 재시도: {error}")
            original_url, raw_text = fetch_in_new_session(url, label, request_cooldown, browser_factory=browser_factory)
        if not raw_text.strip():
            raise ValueError("페이지에 저장할 텍스트가 없습니다.")
        duplicate = databases.save_fetched(article, original_url, raw_text)
        request_cooldown.record_success("article")
        if duplicate:
            return "중복: 기존 기사에 연결"

    databases.update(article, status="raw_done", error=None, processed_at=now(), retry_at=0)
    return "raw_text 저장 완료"


def process_queue(databases, stop, request_cooldown, once=False, limit=None, *, browser_factory=None):
    processed = 0
    while request_cooldown.wait(stop, once=once):
        article = databases.next_article()
        if article is None:
            if once:
                break
            stop.wait(2)
            continue

        label = f"{article['_db_path'].name} 기사 {article['id']}"
        started = time.monotonic()
        try:
            result = process_article(databases, article, label, request_cooldown, browser_factory=browser_factory)
            log(f"{label}: {result} / {time.monotonic() - started:.1f}초")
        except RateLimitedError as error:
            delay = request_cooldown.record_limit("article", error.retry_after)
            databases.update(article, status=article["status"])
            log(f"{label}: {error} RSS와 기사 요청을 {delay:g}초 대기 (Retry-After: {error.retry_after or '없음'})")
            if once:
                break
            if delay == 0:
                stop.wait(ARTICLE_INTERVAL)
            continue
        except GoogleNewsPaused:
            databases.update(article, status=article["status"])
            continue
        except BrowserUnavailable as error:
            databases.update(article, status="pending")
            log(f"{label}: ChromeDriver 시작 실패, {RETRY_SECONDS / 60:g}분 후 다시 대기열 확인: {error}")
            if once:
                break
            stop.wait(RETRY_SECONDS)
            continue
        except Exception as error:
            databases.fail(article, error)
            log(f"{label} 실패(최대 {MAX_ATTEMPTS}회 시도): {error}")

        processed += 1
        if limit is not None and processed >= limit:
            break
        stop.wait(ARTICLE_INTERVAL)


def main(*, browser_factory=None, stagger_rss=False, fallback_delays=None):
    parser = argparse.ArgumentParser(description="RSS → 기사별 Chrome 세션 → raw_text 저장")
    parser.add_argument("--db", type=Path, default=DB_PATH,
                        help="날짜별 DB 기본 경로 (기본: news.db → news_YYYYMMDD.db)")
    parser.add_argument("--interval", type=float, default=30, help="RSS 확인 간격, 분 (기본: 30)")
    parser.add_argument("--once", action="store_true", help="RSS를 한 번 확인하고 대기 기사를 처리한 뒤 종료")
    parser.add_argument("--limit", type=int, help="최대 처리 기사 수 (--once와 함께 사용)")
    parser.add_argument("--feeds", nargs="+", choices=list(FEEDS), default=list(FEEDS), help="대상 RSS")
    args = parser.parse_args()
    if args.interval <= 0 or (args.limit is not None and args.limit <= 0):
        parser.error("간격과 기사 수는 0보다 커야 합니다.")
    if args.limit is not None and not args.once:
        parser.error("--limit는 --once와 함께 사용하세요.")

    databases = DailyDatabases(args.db)
    request_cooldown = GoogleNewsCooldown(databases.base_path, fallback_delays=fallback_delays)
    stop = threading.Event()
    poller = None
    log(f"raw_text 수집 시작: RSS {', '.join(args.feeds)} / {args.interval:g}분 간격 / DB {args.db.resolve()}")
    try:
        remaining = request_cooldown.remaining()
        if remaining:
            log(f"Google 뉴스 요청 제한 대기 중 ({remaining / 60:.1f}분 남음)")
        if args.once:
            if remaining:
                return
            with requests.Session() as session:
                if poll_feeds(databases, session, stop, args.feeds, request_cooldown=request_cooldown):
                    return
        else:
            if stagger_rss:
                gap = args.interval * 60 / len(args.feeds)
                log(f"RSS 분산 확인: {gap:g}초 간격으로 피드 1개씩 확인")
            poller = threading.Thread(
                target=rss_loop,
                args=(databases, stop, args.interval * 60, args.feeds),
                kwargs={"request_cooldown": request_cooldown, "staggered": stagger_rss},
                daemon=True,
            )
            poller.start()
        process_queue(
            databases, stop, request_cooldown, once=args.once, limit=args.limit,
            browser_factory=browser_factory,
        )
    except KeyboardInterrupt:
        log("종료 요청을 받았습니다. 미완료 기사는 다음 실행에서 이어서 처리합니다.")
    finally:
        stop.set()
        if poller is not None:
            poller.join(timeout=25)
        log("종료")


if __name__ == "__main__":
    main()
