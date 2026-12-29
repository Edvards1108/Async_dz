"""Тесты Дней 1–5: HTTP-клиент, парсинг, обход, robots.txt и повторы."""

from __future__ import annotations

import asyncio
import socket
import sys
import time
import unittest
from collections.abc import AsyncIterator, Awaitable
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from email.utils import format_datetime
from pathlib import Path
from typing import Any

from aiohttp import web
from aiohttp.test_utils import TestServer
from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from crawler_day1 import AsyncCrawler
from crawler_day2 import AsyncCrawler as AsyncCrawlerDay2
from crawler_day2 import HTMLParser
from crawler_day3 import AsyncCrawler as AsyncCrawlerDay3
from crawler_day3 import CrawlerQueue, SemaphoreManager
from crawler_day4 import AsyncCrawler as AsyncCrawlerDay4
from crawler_day4 import RateLimiter, RobotsParser
from crawler_day5 import AsyncCrawler as AsyncCrawlerDay5
from crawler_day5 import (
    CircuitBreaker,
    CircuitOpenError,
    NetworkError,
    ParseError,
    PermanentError,
    RetryStrategy,
    TransientError,
    classify_http_status,
    parse_retry_after,
)


PAGE_URL = "https://example.com/page"

DAY2_HTML = """<!DOCTYPE html>
<html lang="ru">
<head>
    <meta charset="utf-8">
    <title>Демо-страница</title>
    <meta name="description" content="Описание демо-страницы">
    <meta name="keywords" content="python, asyncio, crawler">
</head>
<body>
    <h1>Заголовок H1</h1>
    <h2>Заголовок H2</h2>
    <h3>Заголовок H3</h3>
    <p>Основной <b>текст</b> страницы.</p>
    <div id="content"><p>Только этот текст.</p></div>
    <a href="/about">О нас</a>
    <a href="docs/page.html">Документация</a>
    <a href="../up">Вверх</a>
    <a href="//cdn.example.net/lib.js">CDN</a>
    <a href="https://external.example.org/x">Внешняя</a>
    <a href="mailto:test@example.com">Почта</a>
    <a href="javascript:void(0)">JS</a>
    <a href="">Пустая</a>
    <a href="/about">Дубль</a>
    <img src="/images/logo.png" alt="Логотип">
    <img src="https://cdn.example.org/pic.jpg">
    <table>
        <thead><tr><th>Имя</th><th>Балл</th></tr></thead>
        <tbody><tr><td>Анна</td><td>5</td></tr></tbody>
    </table>
    <ul><li>Пункт 1</li><li>Пункт 2</li></ul>
    <ol><li>Первый</li><li>Второй</li></ol>
    <script>var x = "не текст";</script>
</body>
</html>
"""

BROKEN_HTML = (
    "<html><body><h1>Битый заголовок</h1>"
    "<p>Текст без закрытия<div><a href='/broken'>ссылка"
)

EXPECTED_LINKS = [
    "https://example.com/about",
    "https://example.com/docs/page.html",
    "https://example.com/up",
    "https://cdn.example.net/lib.js",
    "https://external.example.org/x",
]

DAY3_PAGES = {
    "/": (
        "Главная",
        [
            "/section/one",
            "/section/two",
            "/private",
            "/docs/index",
            "/missing",
            "https://external.example.org/page",
            "/section/one",
            "/section/one#frag",
        ],
    ),
    "/section/one": ("Раздел 1", ["/section/one/child", "/"]),
    "/section/one/child": ("Дочерняя страница", ["/section/one/child/grandchild"]),
    "/section/one/child/grandchild": ("Внучка", []),
    "/section/two": ("Раздел 2", []),
    "/docs/index": ("Документация", ["/docs/page"]),
    "/docs/page": ("Страница документации", []),
    "/private": ("Приватная", []),
}


def create_app() -> web.Application:
    """Локальный тестовый сервер: быстрый, медленный и задерживающий ответы."""
    app = web.Application()

    async def ok(_request: web.Request) -> web.Response:
        return web.Response(text="<h1>OK</h1>", content_type="text/html")

    async def slow(_request: web.Request) -> web.Response:
        await asyncio.sleep(0.5)
        return web.Response(text="<h1>Slow</h1>", content_type="text/html")

    async def delayed(request: web.Request) -> web.Response:
        await asyncio.sleep(float(request.match_info["seconds"]))
        return web.Response(text="<h1>Delayed</h1>", content_type="text/html")

    async def day2_page(_request: web.Request) -> web.Response:
        return web.Response(text=DAY2_HTML, content_type="text/html")

    app.router.add_get("/ok", ok)
    app.router.add_get("/slow", slow)
    app.router.add_get("/delay/{seconds}", delayed)
    app.router.add_get("/day2", day2_page)
    return app


@asynccontextmanager
async def run_test_server() -> AsyncIterator[TestServer]:
    """Поднять локальный тестовый сервер на время одного теста."""
    server = TestServer(create_app())
    await server.start_server()
    try:
        yield server
    finally:
        await server.close()


@asynccontextmanager
async def run_day3_server() -> AsyncIterator[tuple[TestServer, dict[str, int]]]:
    """Локальный сайт для тестов обхода: граф страниц и счётчик запросов."""
    hits: dict[str, int] = {}

    async def page(request: web.Request) -> web.Response:
        hits[request.path] = hits.get(request.path, 0) + 1
        data = DAY3_PAGES.get(request.path)
        if data is None:
            raise web.HTTPNotFound()
        title, links = data
        anchors = "".join(f'<a href="{href}">{href}</a>' for href in links)
        html = (
            f"<html><head><title>{title}</title></head>"
            f"<body><h1>{title}</h1>{anchors}</body></html>"
        )
        return web.Response(text=html, content_type="text/html")

    app = web.Application()
    app.router.add_get("/{path:.*}", page)
    server = TestServer(app)
    await server.start_server()
    try:
        yield server, hits
    finally:
        await server.close()


DAY4_ROBOTS = """User-agent: *
Disallow: /private
Allow: /private/public
Crawl-delay: 0.05

User-agent: MyBot
Disallow: /secret
Crawl-delay: 0.25
"""

DAY4_PAGES = {
    "/": (
        "Главная",
        ["/page1", "/page2", "/private", "/private/public", "/page1"],
    ),
    "/page1": ("Страница 1", ["/page1/child"]),
    "/page1/child": ("Дочерняя", []),
    "/page2": ("Страница 2", []),
    "/private": ("Приватная", []),
    "/private/public": ("Публичная", []),
    "/secret": ("Секрет", []),
}


@asynccontextmanager
async def run_day4_server() -> AsyncIterator[tuple[TestServer, dict[str, Any]]]:
    """Сайт для Дня 4: robots.txt, счётчики запросов и User-Agent."""
    state: dict[str, Any] = {"hits": {}, "agents": {}, "flaky": 0}

    async def page(request: web.Request) -> web.Response:
        path = request.path
        state["hits"][path] = state["hits"].get(path, 0) + 1
        state["agents"].setdefault(path, []).append(
            request.headers.get("User-Agent", "")
        )

        if path == "/robots.txt":
            return web.Response(text=DAY4_ROBOTS, content_type="text/plain")

        if path == "/flaky":
            state["flaky"] += 1
            if state["flaky"] == 1:
                return web.Response(status=500, text="error")
            return web.Response(
                text="<html><head><title>OK</title></head><body>ok</body></html>",
                content_type="text/html",
            )

        data = DAY4_PAGES.get(path)
        if data is None:
            raise web.HTTPNotFound()

        title, links = data
        anchors = "".join(f'<a href="{href}">{href}</a>' for href in links)
        html = (
            f"<html><head><title>{title}</title></head>"
            f"<body><h1>{title}</h1>{anchors}</body></html>"
        )
        return web.Response(text=html, content_type="text/html")

    app = web.Application()
    app.router.add_get("/{path:.*}", page)
    server = TestServer(app)
    await server.start_server()
    try:
        yield server, state
    finally:
        await server.close()


def test_fetch_url_success() -> None:
    """Валидный URL: возвращается HTML страницы."""

    async def scenario() -> None:
        async with run_test_server() as server:
            async with AsyncCrawler(max_concurrent=2) as crawler:
                html = await crawler.fetch_url(str(server.make_url("/ok")))
            assert "OK" in html

    asyncio.run(scenario())


def test_fetch_url_nonexistent() -> None:
    """Несуществующий URL (404): ошибка обработана, программа не падает."""

    async def scenario() -> None:
        async with run_test_server() as server:
            async with AsyncCrawler() as crawler:
                case = unittest.TestCase()
                with case.assertLogs("crawler_day1", level="ERROR") as logs:
                    html = await crawler.fetch_url(str(server.make_url("/missing")))

        assert html == ""
        assert any(
            "ClientResponseError" in line and "/missing" in line
            for line in logs.output
        )

    asyncio.run(scenario())


def test_fetch_url_timeout() -> None:
    """Слишком медленный сервер: срабатывает таймаут чтения."""

    async def scenario() -> None:
        async with run_test_server() as server:
            async with AsyncCrawler(read_timeout=0.1) as crawler:
                case = unittest.TestCase()
                with case.assertLogs("crawler_day1", level="ERROR") as logs:
                    html = await crawler.fetch_url(str(server.make_url("/slow")))

        assert html == ""
        assert any("Timeout" in line for line in logs.output)

    asyncio.run(scenario())


def test_fetch_url_connection_error() -> None:
    """Недоступный адрес: сетевая ошибка aiohttp.ClientError обработана."""

    async def scenario() -> None:
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()
        url = f"http://127.0.0.1:{port}/"

        # На Windows подключение к закрытому порту может занять около 2 секунд,
        # поэтому таймаут соединения больше этого времени.
        async with AsyncCrawler(connect_timeout=3.0) as crawler:
            case = unittest.TestCase()
            with case.assertLogs("crawler_day1", level="ERROR") as logs:
                html = await crawler.fetch_url(url)

        assert html == ""
        assert any("ClientConnectorError" in line for line in logs.output)

    asyncio.run(scenario())


def test_fetch_urls_skips_failed() -> None:
    """fetch_urls возвращает только успешно загруженные страницы."""

    async def scenario() -> None:
        async with run_test_server() as server:
            urls = [
                str(server.make_url("/ok")),
                str(server.make_url("/missing")),
                str(server.make_url("/ok?page=2")),
            ]
            async with AsyncCrawler() as crawler:
                pages = await crawler.fetch_urls(urls)

        assert set(pages) == {urls[0], urls[2]}

    asyncio.run(scenario())


def test_parallel_faster_than_sequential() -> None:
    """Пять задержек по 0.2 с: параллельно заметно быстрее, чем по одной."""

    async def scenario() -> None:
        async with run_test_server() as server:
            urls = [str(server.make_url(f"/delay/0.2?n={i}")) for i in range(5)]
            async with AsyncCrawler(max_concurrent=5) as crawler:
                started = time.perf_counter()
                for url in urls:
                    assert await crawler.fetch_url(url) != ""
                sequential_time = time.perf_counter() - started

                started = time.perf_counter()
                pages = await crawler.fetch_urls(urls)
                parallel_time = time.perf_counter() - started

        print(
            f"  последовательно: {sequential_time:.2f} с, "
            f"параллельно: {parallel_time:.2f} с"
        )
        assert len(pages) == len(urls)
        assert parallel_time < sequential_time / 2

    asyncio.run(scenario())


def test_day2_parse_html_valid() -> None:
    """Валидный HTML: возвращаются url, title, text, links и metadata."""
    result = asyncio.run(HTMLParser().parse_html(DAY2_HTML, PAGE_URL))

    assert result["url"] == PAGE_URL
    assert result["title"] == "Демо-страница"
    assert "Основной текст страницы." in result["text"]
    assert "не текст" not in result["text"]
    assert result["links"] == EXPECTED_LINKS
    assert result["metadata"] == {
        "title": "Демо-страница",
        "description": "Описание демо-страницы",
        "keywords": ["python", "asyncio", "crawler"],
    }


def test_day2_extract_links_and_relative_urls() -> None:
    """Ссылки становятся абсолютными; мусор и дубликаты отбрасываются."""
    parser = HTMLParser()
    soup = BeautifulSoup(DAY2_HTML, "lxml")

    assert parser.extract_links(soup, PAGE_URL) == EXPECTED_LINKS
    assert (
        parser.extract_links(soup, PAGE_URL, include_external=False)
        == EXPECTED_LINKS[:3]
    )


def test_day2_extract_text_and_metadata() -> None:
    """Текст извлекается с учётом selector; мета-теги — в словарь."""
    parser = HTMLParser()
    soup = BeautifulSoup(DAY2_HTML, "lxml")

    text = parser.extract_text(soup)
    assert "Основной текст страницы." in text
    assert "Только этот текст." in text
    assert "не текст" not in text
    assert parser.extract_text(soup, selector="h1") == "Заголовок H1"
    assert parser.extract_text(soup, selector="#content") == "Только этот текст."
    assert parser.extract_text(soup, selector=".missing") == ""

    assert parser.extract_metadata(soup) == {
        "title": "Демо-страница",
        "description": "Описание демо-страницы",
        "keywords": ["python", "asyncio", "crawler"],
    }
    minimal = BeautifulSoup("<p>Привет</p>", "lxml")
    assert parser.extract_metadata(minimal) == {
        "title": "",
        "description": "",
        "keywords": [],
    }


def test_day2_extract_specific_data() -> None:
    """Изображения, заголовки, таблицы и списки извлекаются полностью."""
    parser = HTMLParser()
    soup = BeautifulSoup(DAY2_HTML, "lxml")

    assert parser.extract_images(soup, PAGE_URL) == [
        {"src": "https://example.com/images/logo.png", "alt": "Логотип"},
        {"src": "https://cdn.example.org/pic.jpg", "alt": ""},
    ]
    assert parser.extract_headings(soup) == [
        {"level": 1, "text": "Заголовок H1"},
        {"level": 2, "text": "Заголовок H2"},
        {"level": 3, "text": "Заголовок H3"},
    ]
    assert parser.extract_tables(soup) == [
        [["Имя", "Балл"], ["Анна", "5"]]
    ]
    assert parser.extract_lists(soup) == [
        {"tag": "ul", "items": ["Пункт 1", "Пункт 2"]},
        {"tag": "ol", "items": ["Первый", "Второй"]},
    ]


def test_day2_broken_html_returns_partial_result() -> None:
    """Битый HTML не роняет парсер и даёт частичный результат."""
    result = asyncio.run(HTMLParser().parse_html(BROKEN_HTML, PAGE_URL))

    assert result["url"] == PAGE_URL
    assert "Битый заголовок" in result["text"]
    assert any(link.endswith("/broken") for link in result["links"])
    assert result["title"] == ""
    assert result["tables"] == []


def test_day2_empty_html_returns_defaults() -> None:
    """Пустой HTML: возвращается структура с пустыми значениями."""
    result = asyncio.run(HTMLParser().parse_html("", PAGE_URL))

    assert result["url"] == PAGE_URL
    assert result["title"] == ""
    assert result["text"] == ""
    assert result["links"] == []
    assert result["metadata"] == {
        "title": "",
        "description": "",
        "keywords": [],
    }
    assert result["images"] == []
    assert result["headings"] == []
    assert result["tables"] == []
    assert result["lists"] == []


def test_day2_partial_result_on_extractor_error() -> None:
    """Ошибка одного извлекателя не обнуляет остальные поля."""

    class FailingLinksParser(HTMLParser):
        def extract_links(
            self,
            soup: BeautifulSoup,
            base_url: str,
            **kwargs: object,
        ) -> list[str]:
            raise RuntimeError("links failed")

    parser = FailingLinksParser()
    case = unittest.TestCase()
    with case.assertLogs("crawler_day2", level="WARNING") as logs:
        result = asyncio.run(parser.parse_html(DAY2_HTML, PAGE_URL))

    assert result["title"] == "Демо-страница"
    assert result["links"] == []
    assert result["text"] != ""
    assert result["images"]
    assert any("links" in line for line in logs.output)


def test_day2_fetch_and_parse() -> None:
    """fetch_and_parse загружает страницу и возвращает разобранные данные."""

    async def scenario() -> None:
        async with run_test_server() as server:
            url = str(server.make_url("/day2"))
            about_url = str(server.make_url("/about"))
            image_url = str(server.make_url("/images/logo.png"))

            async with AsyncCrawlerDay2(max_concurrent=2) as crawler:
                result = await crawler.fetch_and_parse(url)

        assert result["url"] == url
        assert result["title"] == "Демо-страница"
        assert "Основной текст страницы." in result["text"]
        assert about_url in result["links"]
        assert result["images"][0]["src"] == image_url
        assert len(result["headings"]) == 3
        assert result["tables"] == [[["Имя", "Балл"], ["Анна", "5"]]]
        assert result["metadata"]["description"] == "Описание демо-страницы"

    asyncio.run(scenario())


def test_day2_fetch_and_parse_failed_load() -> None:
    """Ошибка загрузки: fetch_and_parse возвращает пустую структуру."""

    async def scenario() -> None:
        async with run_test_server() as server:
            url = str(server.make_url("/missing"))
            async with AsyncCrawlerDay2() as crawler:
                result = await crawler.fetch_and_parse(url)

        assert result["url"] == url
        assert result["title"] == ""
        assert result["text"] == ""
        assert result["links"] == []
        assert result["images"] == []

    asyncio.run(scenario())


def test_day3_queue_priority_and_stats() -> None:
    """Очередь: меньший priority раньше, дубликаты не добавляются."""

    async def scenario() -> None:
        queue = CrawlerQueue()
        assert queue.add_url("https://example.com/low", priority=2, depth=1) is True
        assert queue.add_url("https://example.com/high", priority=0) is True
        assert queue.add_url("https://example.com/mid", priority=1) is True
        assert queue.add_url("https://example.com/high", priority=-1) is False

        assert queue.get_stats() == {
            "total": 3,
            "queued": 3,
            "in_progress": 0,
            "processed": 0,
            "failed": 0,
        }
        assert await queue.get_next() == "https://example.com/high"
        queue.mark_processed("https://example.com/high")
        assert await queue.get_next() == "https://example.com/mid"
        queue.mark_failed("https://example.com/mid", "timeout")
        assert await queue.get_next() == "https://example.com/low"
        queue.mark_processed("https://example.com/low")
        assert await queue.get_next() is None

        assert queue.get_stats() == {
            "total": 3,
            "queued": 0,
            "in_progress": 0,
            "processed": 2,
            "failed": 1,
        }
        assert queue.depths["https://example.com/low"] == 1

    asyncio.run(scenario())


def test_day3_semaphore_manager_limits() -> None:
    """Семафоры ограничивают домен и глобальную конкурентность."""

    async def scenario() -> None:
        async def measure(manager: SemaphoreManager, urls: list[str]) -> int:
            active = 0
            peak = 0

            async def worker(url: str) -> None:
                nonlocal active, peak
                async with manager.limit(url):
                    active += 1
                    peak = max(peak, active)
                    await asyncio.sleep(0.03)
                    active -= 1

            await asyncio.gather(*(worker(url) for url in urls))
            assert manager.active_tasks == 0
            return peak

        domain_manager = SemaphoreManager(max_concurrent=10, per_domain_limit=2)
        assert await measure(domain_manager, ["https://same.example/page"] * 5) == 2
        assert domain_manager.max_active_tasks == 2

        global_manager = SemaphoreManager(max_concurrent=2, per_domain_limit=10)
        urls = [
            "https://a.example/1",
            "https://a.example/2",
            "https://b.example/1",
            "https://b.example/2",
        ]
        assert await measure(global_manager, urls) == 2
        assert global_manager.max_active_tasks == 2

    asyncio.run(scenario())


def test_day3_crawl_depth_limit_and_stats() -> None:
    """max_depth=1: глубже не идём; дубликаты не создают повторных запросов."""

    async def scenario() -> None:
        async with run_day3_server() as (server, hits):
            start = str(server.make_url("/"))
            one = str(server.make_url("/section/one"))
            two = str(server.make_url("/section/two"))
            docs_index = str(server.make_url("/docs/index"))
            private = str(server.make_url("/private"))
            missing = str(server.make_url("/missing"))
            child = str(server.make_url("/section/one/child"))
            external = "https://external.example.org/page"

            crawler = AsyncCrawlerDay3(
                max_concurrent=3, max_depth=1, per_domain_limit=2
            )
            case = unittest.TestCase()
            with case.assertLogs("crawler_day3", level="INFO") as logs:
                async with crawler:
                    results = await crawler.crawl(
                        [start], max_pages=20, same_domain_only=True
                    )

        expected_success = {start, one, two, docs_index, private}
        assert set(results) == expected_success
        assert set(crawler.processed_urls) == expected_success
        assert set(crawler.failed_urls) == {missing}
        assert crawler.failed_urls[missing] != ""
        assert crawler.visited_urls == expected_success | {missing}
        assert crawler.url_depths[start] == 0
        assert crawler.url_depths[one] == 1
        assert child not in crawler.visited_urls
        assert external not in crawler.visited_urls

        stats = crawler.queue.get_stats()
        assert stats["processed"] == 5
        assert stats["failed"] == 1
        assert stats["queued"] == 0
        assert stats["in_progress"] == 0

        assert sum(hits.values()) == 6
        assert hits["/section/one"] == 1
        assert any("Прогресс" in line for line in logs.output)
        assert any("скорость" in line for line in logs.output)

    asyncio.run(scenario())


def test_day3_crawl_depth_two_includes_depth_two() -> None:
    """max_depth=2: страницы глубины 2 обрабатываются, глубина 3 — нет."""

    async def scenario() -> None:
        async with run_day3_server() as (server, hits):
            start = str(server.make_url("/"))
            one = str(server.make_url("/section/one"))
            two = str(server.make_url("/section/two"))
            docs_index = str(server.make_url("/docs/index"))
            private = str(server.make_url("/private"))
            child = str(server.make_url("/section/one/child"))
            docs_page = str(server.make_url("/docs/page"))
            grandchild = str(server.make_url("/section/one/child/grandchild"))

            async with AsyncCrawlerDay3(max_concurrent=3, max_depth=2) as crawler:
                results = await crawler.crawl(
                    [start], max_pages=20, same_domain_only=True
                )

        assert set(results) == {
            start,
            one,
            two,
            docs_index,
            private,
            child,
            docs_page,
        }
        assert crawler.url_depths[child] == 2
        assert crawler.url_depths[docs_page] == 2
        assert grandchild not in crawler.visited_urls
        assert grandchild not in crawler.url_depths
        assert sum(hits.values()) == 8

    asyncio.run(scenario())


def test_day3_crawl_url_filters() -> None:
    """include_patterns, exclude_patterns и same_domain_only работают."""

    async def scenario() -> None:
        async with run_day3_server() as (server, _hits):
            start = str(server.make_url("/"))
            one = str(server.make_url("/section/one"))
            two = str(server.make_url("/section/two"))
            docs_index = str(server.make_url("/docs/index"))
            docs_page = str(server.make_url("/docs/page"))
            private = str(server.make_url("/private"))

            async with AsyncCrawlerDay3(max_concurrent=2, max_depth=2) as crawler:
                results = await crawler.crawl(
                    [start],
                    max_pages=20,
                    same_domain_only=True,
                    include_patterns=[r"/docs/"],
                    exclude_patterns=[r"/docs/page$"],
                )
            assert set(results) == {start, docs_index}
            assert docs_page not in crawler.visited_urls
            assert one not in crawler.visited_urls
            assert private not in crawler.visited_urls

            async with AsyncCrawlerDay3(max_concurrent=2, max_depth=1) as crawler:
                results = await crawler.crawl(
                    [start],
                    max_pages=20,
                    same_domain_only=True,
                    exclude_patterns=[r"/private$", r"/docs/"],
                )
            assert set(results) == {start, one, two}
            assert private not in crawler.visited_urls
            assert docs_index not in crawler.visited_urls

    asyncio.run(scenario())


def test_day3_crawl_max_pages() -> None:
    """max_pages ограничивает число URL, взятых в обработку."""

    async def scenario() -> None:
        async with run_day3_server() as (server, hits):
            start = str(server.make_url("/"))
            async with AsyncCrawlerDay3(max_concurrent=3, max_depth=2) as crawler:
                results = await crawler.crawl(
                    [start], max_pages=2, same_domain_only=True
                )

        assert len(results) == 2
        assert len(crawler.visited_urls) == 2
        assert sum(hits.values()) == 2
        assert crawler.queue.pending > 0

    asyncio.run(scenario())


def test_day4_rate_limiter_single_domain() -> None:
    """Один домен: запросы идут не чаще requests_per_second."""

    async def scenario() -> None:
        limiter = RateLimiter(requests_per_second=10.0)
        started = time.perf_counter()
        for _ in range(4):
            await limiter.acquire("example.com")
        elapsed = time.perf_counter() - started

        assert elapsed >= 0.27
        stats = limiter.get_stats()
        assert stats["requests"] == 4
        assert stats["avg_delay_seconds"] >= 0.09

    asyncio.run(scenario())


def test_day4_rate_limiter_per_domain_and_global() -> None:
    """Разные домены независимы; per_domain=False включает общий лимит."""

    async def scenario() -> None:
        per_domain = RateLimiter(requests_per_second=4.0)
        started = time.perf_counter()
        await asyncio.gather(
            per_domain.acquire("a.example"),
            per_domain.acquire("b.example"),
        )
        assert time.perf_counter() - started < 0.2

        global_limiter = RateLimiter(requests_per_second=4.0, per_domain=False)
        started = time.perf_counter()
        await asyncio.gather(
            global_limiter.acquire("a.example"),
            global_limiter.acquire("b.example"),
        )
        assert time.perf_counter() - started >= 0.22

    asyncio.run(scenario())


def test_day4_robots_parser() -> None:
    """robots.txt парсится, учитывает User-Agent и кэшируется по домену."""

    async def scenario() -> None:
        async with run_day4_server() as (server, state):
            base = str(server.make_url("/"))
            robots_url = str(server.make_url("/robots.txt"))
            parser = RobotsParser()

            info = await parser.fetch_robots(base)
            assert info["status"] == 200
            assert info["robots_url"] == robots_url

            assert parser.can_fetch(base, "TestBot/1.0") is True
            assert parser.can_fetch(base + "private", "TestBot/1.0") is False
            assert parser.can_fetch(base + "private/public", "TestBot/1.0") is True
            assert parser.can_fetch(base + "secret", "MyBot/1.0") is False

            assert abs(parser.get_crawl_delay("TestBot/1.0") - 0.05) < 1e-9
            assert abs(parser.get_crawl_delay("MyBot/1.0") - 0.25) < 1e-9
            assert abs(parser.get_crawl_delay("*") - 0.05) < 1e-9

            info2 = await parser.fetch_robots(base + "page1")
            assert info2 is info
            assert state["hits"]["/robots.txt"] == 1

    asyncio.run(scenario())


def test_day4_robots_blocks_url() -> None:
    """Запрещённый robots URL не запрашивается, логируется и считается."""

    async def scenario() -> None:
        async with run_day4_server() as (server, state):
            base = str(server.make_url("/"))
            private = str(server.make_url("/private"))
            allowed_public = str(server.make_url("/private/public"))
            page1 = str(server.make_url("/page1"))
            page2 = str(server.make_url("/page2"))

            crawler = AsyncCrawlerDay4(
                max_concurrent=3,
                max_depth=1,
                per_domain_limit=2,
                requests_per_second=50.0,
                respect_robots=True,
                user_agent="TestBot/1.0",
                max_retries=0,
            )
            case = unittest.TestCase()
            with case.assertLogs("crawler_day4", level="WARNING") as logs:
                async with crawler:
                    results = await crawler.crawl(
                        [base], max_pages=20, same_domain_only=True
                    )

            assert set(results) == {base, page1, page2, allowed_public}
            assert crawler.blocked_urls == {private}
            assert crawler.failed_urls.get(private) == "заблокировано robots.txt"
            assert state["hits"].get("/private", 0) == 0
            assert state["hits"]["/private/public"] == 1
            assert state["hits"]["/robots.txt"] == 1
            assert any(
                "/private" in line and "robots.txt" in line
                for line in logs.output
            )

            stats = crawler.get_speed_stats()
            assert stats["blocked_by_robots"] == 1
            assert stats["requests"] == 4

    asyncio.run(scenario())


def test_day4_min_delay_and_user_agent() -> None:
    """min_delay соблюдается, настроенный User-Agent реально отправляется."""

    async def scenario() -> None:
        async with run_day4_server() as (server, state):
            page1 = str(server.make_url("/page1"))
            page2 = str(server.make_url("/page2"))

            async with AsyncCrawlerDay4(
                max_concurrent=2,
                requests_per_second=1000.0,
                min_delay=0.1,
                respect_robots=False,
                user_agent="MyBot/1.0",
                max_retries=0,
            ) as crawler:
                started = time.perf_counter()
                first = await crawler.fetch_url(page1)
                second = await crawler.fetch_url(page2)
                elapsed = time.perf_counter() - started
                stats = crawler.get_speed_stats()

            assert first and second
            assert elapsed >= 0.09
            assert stats["avg_delay_seconds"] >= 0.09
            assert state["agents"]["/page1"] == ["MyBot/1.0"]
            assert state["agents"]["/page2"] == ["MyBot/1.0"]

    asyncio.run(scenario())


def test_day4_user_agent_rotation() -> None:
    """user_agents используется по очереди."""

    async def scenario() -> None:
        async with run_day4_server() as (server, state):
            page1 = str(server.make_url("/page1"))
            page2 = str(server.make_url("/page2"))

            async with AsyncCrawlerDay4(
                max_concurrent=2,
                requests_per_second=1000.0,
                respect_robots=False,
                user_agents=["UA-One/1.0", "UA-Two/1.0"],
                max_retries=0,
            ) as crawler:
                await crawler.fetch_url(page1)
                await crawler.fetch_url(page2)

            assert state["agents"]["/page1"] == ["UA-One/1.0"]
            assert state["agents"]["/page2"] == ["UA-Two/1.0"]

    asyncio.run(scenario())


def test_day4_backoff_on_error() -> None:
    """После 500 выполняется повтор с экспоненциальной задержкой."""

    async def scenario() -> None:
        async with run_day4_server() as (server, state):
            url = str(server.make_url("/flaky"))
            async with AsyncCrawlerDay4(
                max_concurrent=1,
                requests_per_second=1000.0,
                respect_robots=False,
                max_retries=2,
                backoff_base=0.05,
            ) as crawler:
                started = time.perf_counter()
                html = await crawler.fetch_url(url)
                elapsed = time.perf_counter() - started

            assert "OK" in html
            assert state["hits"]["/flaky"] == 2
            assert elapsed >= 0.045
            assert crawler.backoff_delay(0) == 0.05
            assert crawler.backoff_delay(1) == 0.1

    asyncio.run(scenario())


DAY5_OK_HTML = (
    "<html><head><title>OK</title></head>"
    "<body><h1>OK</h1><p>ok</p></body></html>"
)


@asynccontextmanager
async def run_day5_server() -> AsyncIterator[tuple[TestServer, dict[str, Any]]]:
    """Локальный сайт с разными HTTP-ошибками для тестов Дня 5."""
    state: dict[str, Any] = {"hits": {}}

    async def page(request: web.Request) -> web.Response:
        path = request.path
        hits = state["hits"]
        hits[path] = hits.get(path, 0) + 1
        count = hits[path]

        if path == "/ok":
            return web.Response(text=DAY5_OK_HTML, content_type="text/html")
        if path == "/flaky":
            if count <= 2:
                return web.Response(status=503, text="Service Unavailable")
            return web.Response(text=DAY5_OK_HTML, content_type="text/html")
        if path == "/rate-limited":
            if count == 1:
                return web.Response(
                    status=429,
                    headers={"Retry-After": "0.03"},
                    text="Too Many Requests",
                )
            return web.Response(text=DAY5_OK_HTML, content_type="text/html")
        if path == "/slow":
            if count == 1:
                await asyncio.sleep(0.25)
            return web.Response(text=DAY5_OK_HTML, content_type="text/html")
        if path == "/server-error":
            return web.Response(status=500, text="Internal Server Error")
        if path == "/forbidden":
            return web.Response(status=403, text="Forbidden")
        if path == "/empty":
            return web.Response(text="", content_type="text/html")
        if path == "/crawl-root":
            links = ["/ok", "/flaky", "/not-found", "/forbidden", "/server-error"]
            anchors = "".join(f'<a href="{link}">{link}</a>' for link in links)
            html = (
                "<html><head><title>Корень</title></head>"
                f"<body>{anchors}</body></html>"
            )
            return web.Response(text=html, content_type="text/html")
        if path == "/not-found":
            raise web.HTTPNotFound()
        raise web.HTTPNotFound()

    app = web.Application()
    app.router.add_get("/{path:.*}", page)
    server = TestServer(app)
    await server.start_server()
    try:
        yield server, state
    finally:
        await server.close()


async def _expect_error(
    awaitable: Awaitable[Any], error_type: type[BaseException]
) -> Any:
    try:
        await awaitable
    except error_type as exc:
        return exc
    raise AssertionError(f"Ожидалась ошибка {error_type.__name__}")


def test_day5_error_classification() -> None:
    """HTTP-статусы и Retry-After классифицируются правильно."""
    for status in (429, 500, 502, 503, 504):
        error = classify_http_status(status, PAGE_URL)
        assert isinstance(error, TransientError), status
        assert error.url == PAGE_URL
        assert error.status == status

    for status in (401, 403, 404):
        error = classify_http_status(status, PAGE_URL)
        assert isinstance(error, PermanentError), status
        assert error.status == status

    rate_limited = classify_http_status(429, PAGE_URL, retry_after=1.5)
    assert isinstance(rate_limited, TransientError)
    assert rate_limited.retry_after == 1.5

    assert parse_retry_after("2.5") == 2.5
    assert parse_retry_after("0") == 0.0
    assert parse_retry_after("not-a-number") is None
    assert parse_retry_after(None) is None
    for invalid in ("inf", "Infinity", "1e309", "-inf", "nan"):
        assert parse_retry_after(invalid) is None
    future = format_datetime(
        datetime.now(timezone.utc) + timedelta(seconds=30), usegmt=True
    )
    parsed_date = parse_retry_after(future)
    assert parsed_date is not None
    assert 25 <= parsed_date <= 32

    transient_503 = classify_http_status(503, PAGE_URL, retry_after=1.25)
    assert transient_503.retry_after == 1.25
    strategy = RetryStrategy(base_delay=0.1, backoff_factor=2.0)
    assert strategy.get_backoff_delay(0, transient_503) == 1.25
    assert strategy.get_backoff_delay(1, transient_503) == 1.25


def test_day5_retry_strategy_backoff_and_success() -> None:
    """Повтор TransientError, экспоненциальный backoff и успех."""

    async def scenario() -> None:
        delays: list[float] = []
        calls = 0

        async def fake_sleep(delay: float) -> None:
            delays.append(delay)

        strategy = RetryStrategy(
            max_retries=3,
            backoff_factor=2.0,
            retry_on=[TransientError, NetworkError],
            base_delay=0.1,
            sleep_func=fake_sleep,
        )

        async def operation(url: str) -> str:
            nonlocal calls
            calls += 1
            if calls < 3:
                raise TransientError("503", url=url, status=503)
            return "ok"

        result = await strategy.execute_with_retry(operation, PAGE_URL)

        assert result == "ok"
        assert calls == 3
        assert [round(delay, 6) for delay in delays] == [0.1, 0.2]

        stats = strategy.get_stats()
        assert stats["errors_by_type"] == {"TransientError": 2}
        assert stats["successful_retries"] == 1
        assert stats["total_attempts"] == 3
        assert stats["total_retries"] == 2
        assert round(stats["average_retry_delay_seconds"], 6) == 0.15
        assert stats["permanent_failed_urls"] == []
        assert len(strategy.error_log) == 2
        assert strategy.error_log[0]["url"] == PAGE_URL
        assert strategy.error_log[0]["attempt"] == 1
        assert round(strategy.error_log[0]["next_delay_seconds"], 6) == 0.1
        assert strategy.error_log[0]["outcome"] == "retry"

    asyncio.run(scenario())


def test_day5_retry_strategy_exhausted() -> None:
    """После исчерпания повторов исключение пробрасывается и попадает в статистику."""

    async def scenario() -> None:
        delays: list[float] = []
        calls = 0

        async def fake_sleep(delay: float) -> None:
            delays.append(delay)

        strategy = RetryStrategy(
            max_retries=2,
            backoff_factor=3.0,
            base_delay=0.05,
            sleep_func=fake_sleep,
        )

        async def operation(url: str) -> str:
            nonlocal calls
            calls += 1
            raise TransientError("503", url=url, status=503)

        error = await _expect_error(
            strategy.execute_with_retry(operation, PAGE_URL), TransientError
        )

        assert error.status == 503
        assert calls == 3
        assert [round(delay, 6) for delay in delays] == [0.05, 0.15]

        stats = strategy.get_stats()
        assert stats["errors_by_type"] == {"TransientError": 3}
        assert stats["total_retries"] == 2
        assert stats["successful_retries"] == 0
        assert stats["exhausted_urls"] == [PAGE_URL]
        assert stats["permanent_failed_urls"] == [PAGE_URL]
        assert stats["permanent_error_urls"] == []
        assert strategy.error_log[-1]["will_retry"] is False
        assert strategy.error_log[-1]["outcome"] == "failed"

    asyncio.run(scenario())


def test_day5_retry_strategy_permanent_and_parse_not_retried() -> None:
    """PermanentError и ParseError по умолчанию не повторяются."""

    async def scenario() -> None:
        async def fake_sleep(delay: float) -> None:
            raise AssertionError("sleep не должен вызываться для неповторяемых ошибок")

        for error in (
            PermanentError("404", url=PAGE_URL, status=404),
            ParseError("Некорректный HTML", url=PAGE_URL),
        ):
            calls = 0
            strategy = RetryStrategy(
                max_retries=3, base_delay=0.1, sleep_func=fake_sleep
            )

            async def operation(url: str) -> str:
                nonlocal calls
                calls += 1
                raise error

            caught = await _expect_error(
                strategy.execute_with_retry(operation, PAGE_URL), type(error)
            )
            assert caught is error
            assert calls == 1
            assert strategy.total_retries == 0

            stats = strategy.get_stats()
            assert stats["errors_by_type"] == {type(error).__name__: 1}
            assert stats["permanent_failed_urls"] == [PAGE_URL]
            if isinstance(error, PermanentError):
                assert stats["permanent_error_urls"] == [PAGE_URL]
            else:
                assert stats["permanent_error_urls"] == []
            assert stats["exhausted_urls"] == []

    asyncio.run(scenario())


def test_day5_retry_strategy_per_type_policies() -> None:
    """Свой лимит и backoff для типа; retry_on ограничивает повторяемые типы."""

    async def scenario() -> None:
        delays: list[float] = []
        calls = 0

        async def fake_sleep(delay: float) -> None:
            delays.append(delay)

        strategy = RetryStrategy(
            max_retries=3,
            backoff_factor=2.0,
            base_delay=0.1,
            max_retries_by_type={NetworkError: 1},
            backoff_by_type={NetworkError: 3.0},
            sleep_func=fake_sleep,
        )

        async def operation(url: str) -> str:
            nonlocal calls
            calls += 1
            raise NetworkError("DNS", url=url)

        await _expect_error(
            strategy.execute_with_retry(operation, PAGE_URL), NetworkError
        )

        assert calls == 2
        assert [round(delay, 6) for delay in delays] == [0.1]
        assert round(strategy.get_backoff_delay(1, TransientError("x")), 6) == 0.2
        assert round(strategy.get_backoff_delay(1, NetworkError("x")), 6) == 0.3

        calls = 0
        narrow_strategy = RetryStrategy(
            max_retries=3, retry_on=[NetworkError], sleep_func=fake_sleep
        )

        async def transient_operation(url: str) -> str:
            nonlocal calls
            calls += 1
            raise TransientError("503", url=url, status=503)

        await _expect_error(
            narrow_strategy.execute_with_retry(transient_operation, PAGE_URL),
            TransientError,
        )
        assert calls == 1

        mixed_delays: list[float] = []
        mixed_calls = 0

        async def mixed_sleep(delay: float) -> None:
            mixed_delays.append(delay)

        mixed = RetryStrategy(
            max_retries=3,
            backoff_factor=2.0,
            base_delay=0.1,
            max_retries_by_type={NetworkError: 1},
            sleep_func=mixed_sleep,
        )

        async def mixed_operation(url: str) -> str:
            nonlocal mixed_calls
            mixed_calls += 1
            if mixed_calls == 1:
                raise TransientError("503", url=url, status=503)
            if mixed_calls == 2:
                raise NetworkError("DNS", url=url)
            return "ok"

        result = await mixed.execute_with_retry(mixed_operation, PAGE_URL)
        assert result == "ok"
        assert mixed_calls == 3
        assert [round(delay, 6) for delay in mixed_delays] == [0.1, 0.1]
        mixed_stats = mixed.get_stats()
        assert mixed_stats["errors_by_type"] == {
            "TransientError": 1,
            "NetworkError": 1,
        }
        assert mixed_stats["successful_retries"] == 1
        assert mixed_stats["total_retries"] == 2

    asyncio.run(scenario())


def test_day5_retry_strategy_cancel_during_backoff() -> None:
    """Отмена во время backoff не считается состоявшимся повтором."""

    async def scenario() -> None:
        sleep_started = asyncio.Event()

        async def endless_sleep(delay: float) -> None:
            sleep_started.set()
            await asyncio.sleep(10)

        strategy = RetryStrategy(
            max_retries=2, base_delay=10.0, sleep_func=endless_sleep
        )

        async def operation(url: str) -> str:
            raise TransientError("timeout", url=url)

        task = asyncio.create_task(
            strategy.execute_with_retry(operation, PAGE_URL)
        )
        await sleep_started.wait()
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        else:
            raise AssertionError("Ожидался CancelledError")

        assert strategy.total_attempts == 1
        assert strategy.total_retries == 0
        assert strategy.retry_delays == []
        assert strategy.error_log[-1]["outcome"] == "cancelled"
        assert strategy.error_log[-1]["will_retry"] is False

    asyncio.run(scenario())


def test_day5_crawler_retries_503_and_429() -> None:
    """503 и 429 повторяются; 429 учитывает Retry-After."""

    async def scenario() -> None:
        async with run_day5_server() as (server, state):
            base = str(server.make_url("/"))
            delays: list[float] = []

            async def fake_sleep(delay: float) -> None:
                delays.append(delay)

            strategy = RetryStrategy(
                max_retries=3,
                backoff_factor=2.0,
                base_delay=0.01,
                sleep_func=fake_sleep,
            )
            async with AsyncCrawlerDay5(
                max_concurrent=2,
                requests_per_second=1000.0,
                respect_robots=False,
                retry_strategy=strategy,
            ) as crawler:
                html = await strategy.execute_with_retry(
                    crawler.fetch_url, base + "flaky"
                )
                assert "OK" in html
                assert state["hits"]["/flaky"] == 3

                html = await strategy.execute_with_retry(
                    crawler.fetch_url, base + "rate-limited"
                )
                assert "OK" in html
                assert state["hits"]["/rate-limited"] == 2

            assert [round(delay, 6) for delay in delays] == [0.01, 0.02, 0.03]
            stats = crawler.get_error_stats()
            assert stats["errors_by_type"] == {"TransientError": 3}
            assert stats["successful_retries"] == 2
            assert stats["total_retries"] == 3
            assert round(stats["average_retry_delay_seconds"], 6) == 0.02
            assert stats["permanent_failed_urls"] == []
            assert stats["failed_urls"] == {}
            assert len(strategy.error_log) == 3
            assert strategy.error_log[-1]["status"] == 429
            assert round(strategy.error_log[-1]["next_delay_seconds"], 6) == 0.03

    asyncio.run(scenario())


def test_day5_crawler_permanent_statuses_not_retried() -> None:
    """404 и 403 не повторяются и попадают в список постоянных ошибок."""

    async def scenario() -> None:
        async with run_day5_server() as (server, state):
            base = str(server.make_url("/"))
            not_found = base + "not-found"
            forbidden = base + "forbidden"
            delays: list[float] = []

            async def fake_sleep(delay: float) -> None:
                delays.append(delay)

            strategy = RetryStrategy(
                max_retries=3,
                backoff_factor=2.0,
                base_delay=0.01,
                sleep_func=fake_sleep,
            )
            async with AsyncCrawlerDay5(
                max_concurrent=2,
                requests_per_second=1000.0,
                respect_robots=False,
                retry_strategy=strategy,
            ) as crawler:
                not_found_error = await _expect_error(
                    strategy.execute_with_retry(crawler.fetch_url, not_found),
                    PermanentError,
                )
                forbidden_error = await _expect_error(
                    strategy.execute_with_retry(crawler.fetch_url, forbidden),
                    PermanentError,
                )

            assert not_found_error.status == 404
            assert forbidden_error.status == 403
            assert state["hits"]["/not-found"] == 1
            assert state["hits"]["/forbidden"] == 1
            assert delays == []

            stats = crawler.get_error_stats()
            assert stats["errors_by_type"] == {"PermanentError": 2}
            assert stats["successful_retries"] == 0
            assert stats["exhausted_urls"] == []
            assert set(stats["permanent_error_urls"]) == {not_found, forbidden}
            assert set(stats["permanent_failed_urls"]) == {not_found, forbidden}
            assert len(strategy.error_log) == 2
            assert all(record["attempt"] == 1 for record in strategy.error_log)
            assert all(record["will_retry"] is False for record in strategy.error_log)

    asyncio.run(scenario())


def test_day5_crawler_500_exhausts_retries() -> None:
    """500 повторяется ограниченное число раз и попадает в exhausted URL."""

    async def scenario() -> None:
        async with run_day5_server() as (server, state):
            base = str(server.make_url("/"))
            server_error = base + "server-error"
            delays: list[float] = []

            async def fake_sleep(delay: float) -> None:
                delays.append(delay)

            strategy = RetryStrategy(
                max_retries=2,
                backoff_factor=2.0,
                base_delay=0.01,
                sleep_func=fake_sleep,
            )
            async with AsyncCrawlerDay5(
                max_concurrent=2,
                requests_per_second=1000.0,
                respect_robots=False,
                retry_strategy=strategy,
            ) as crawler:
                error = await _expect_error(
                    strategy.execute_with_retry(crawler.fetch_url, server_error),
                    TransientError,
                )

            assert error.status == 500
            assert state["hits"]["/server-error"] == 3
            assert [round(delay, 6) for delay in delays] == [0.01, 0.02]

            stats = crawler.get_error_stats()
            assert stats["errors_by_type"] == {"TransientError": 3}
            assert stats["successful_retries"] == 0
            assert stats["exhausted_urls"] == [server_error]
            assert stats["permanent_failed_urls"] == [server_error]
            assert stats["permanent_error_urls"] == []

    asyncio.run(scenario())


def test_day5_crawler_timeout_retry_and_growth() -> None:
    """Таймаут классифицируется как transient; таймауты растут по попыткам."""

    async def scenario() -> None:
        async with run_day5_server() as (server, state):
            base = str(server.make_url("/"))
            delays: list[float] = []

            async def fake_sleep(delay: float) -> None:
                delays.append(delay)

            strategy = RetryStrategy(
                max_retries=1,
                backoff_factor=2.0,
                base_delay=0.01,
                sleep_func=fake_sleep,
            )
            async with AsyncCrawlerDay5(
                max_concurrent=2,
                requests_per_second=1000.0,
                respect_robots=False,
                retry_strategy=strategy,
                connect_timeout=0.5,
                read_timeout=0.05,
                total_timeout=1.0,
                timeout_multiplier=1.5,
            ) as crawler:
                first_timeout = crawler.get_timeout_for_attempt(0)
                second_timeout = crawler.get_timeout_for_attempt(1)
                assert round(first_timeout.connect, 6) == 0.5
                assert round(first_timeout.sock_read, 6) == 0.05
                assert round(first_timeout.total, 6) == 1.0
                assert round(second_timeout.connect, 6) == 0.75
                assert round(second_timeout.sock_read, 6) == 0.075
                assert round(second_timeout.total, 6) == 1.5

                html = await strategy.execute_with_retry(
                    crawler.fetch_url, base + "slow"
                )

            assert "OK" in html
            assert state["hits"]["/slow"] == 2
            assert [round(delay, 6) for delay in delays] == [0.01]

            stats = crawler.get_error_stats()
            assert stats["errors_by_type"] == {"TransientError": 1}
            assert stats["successful_retries"] == 1
            assert stats["total_retries"] == 1
            assert stats["exhausted_urls"] == []
            assert stats["permanent_failed_urls"] == []
            assert strategy.error_log[0]["error_type"] == "TransientError"

    asyncio.run(scenario())


def test_day5_crawler_crawl_retries_and_error_stats() -> None:
    """crawl продолжает обход после ошибок, повторяет 503 и ведёт статистику."""

    async def scenario() -> None:
        async with run_day5_server() as (server, state):
            base = str(server.make_url("/"))
            root = base + "crawl-root"
            ok = base + "ok"
            flaky = base + "flaky"
            not_found = base + "not-found"
            forbidden = base + "forbidden"
            server_error = base + "server-error"
            delays: list[float] = []

            async def fake_sleep(delay: float) -> None:
                delays.append(delay)

            strategy = RetryStrategy(
                max_retries=2,
                backoff_factor=2.0,
                base_delay=0.01,
                sleep_func=fake_sleep,
            )
            async with AsyncCrawlerDay5(
                max_concurrent=3,
                max_depth=1,
                per_domain_limit=2,
                requests_per_second=1000.0,
                retry_strategy=strategy,
            ) as crawler:
                results = await crawler.crawl(
                    [root], max_pages=20, same_domain_only=True
                )

            assert crawler.retry_strategy is strategy
            assert set(results) == {root, ok, flaky}
            assert set(crawler.failed_urls) == {
                not_found,
                forbidden,
                server_error,
            }
            assert "PermanentError" in crawler.failed_urls[not_found]
            assert "PermanentError" in crawler.failed_urls[forbidden]
            assert "TransientError" in crawler.failed_urls[server_error]

            assert state["hits"]["/crawl-root"] == 1
            assert state["hits"]["/ok"] == 1
            assert state["hits"]["/flaky"] == 3
            assert state["hits"]["/not-found"] == 1
            assert state["hits"]["/forbidden"] == 1
            assert state["hits"]["/server-error"] == 3
            assert sorted(round(delay, 6) for delay in delays) == [
                0.01,
                0.01,
                0.02,
                0.02,
            ]

            stats = crawler.get_error_stats()
            assert stats["errors_by_type"] == {
                "TransientError": 5,
                "PermanentError": 2,
            }
            assert stats["total_errors"] == 7
            assert stats["successful_retries"] == 1
            assert stats["total_retries"] == 4
            assert round(stats["average_retry_delay_seconds"], 6) == 0.015
            assert stats["exhausted_urls"] == [server_error]
            assert set(stats["permanent_error_urls"]) == {not_found, forbidden}
            assert set(stats["permanent_failed_urls"]) == set(crawler.failed_urls)
            assert set(crawler.permanent_failed_urls) == set(crawler.failed_urls)
            assert stats["failed_urls"] == crawler.failed_urls
            assert stats["blocked_by_robots"] == 0
            assert len(strategy.error_log) == 7

    asyncio.run(scenario())


def test_day5_robots_blocked_not_retried() -> None:
    """Запрещённый robots URL не запрашивается и не повторяется."""

    async def scenario() -> None:
        async with run_day4_server() as (server, state):
            base = str(server.make_url("/"))
            private = str(server.make_url("/private"))
            allowed = str(server.make_url("/private/public"))
            delays: list[float] = []

            async def fake_sleep(delay: float) -> None:
                delays.append(delay)

            strategy = RetryStrategy(
                max_retries=2, base_delay=0.01, sleep_func=fake_sleep
            )
            async with AsyncCrawlerDay5(
                max_concurrent=3,
                max_depth=1,
                per_domain_limit=2,
                requests_per_second=1000.0,
                respect_robots=True,
                user_agent="TestBot/1.0",
                retry_strategy=strategy,
            ) as crawler:
                results = await crawler.crawl(
                    [base], max_pages=20, same_domain_only=True
                )

            assert private in crawler.blocked_urls
            assert state["hits"].get("/private", 0) == 0
            assert crawler.failed_urls[private] == "заблокировано robots.txt"
            assert allowed in results
            assert private not in results
            assert state["hits"]["/private/public"] == 1
            assert state["hits"]["/robots.txt"] == 1
            assert delays == []

            stats = crawler.get_error_stats()
            assert stats["blocked_by_robots"] == 1
            assert stats["errors_by_type"] == {"PermanentError": 1}
            assert stats["permanent_error_urls"] == [private]
            assert stats["permanent_failed_urls"] == [private]
            assert stats["successful_retries"] == 0

    asyncio.run(scenario())


def test_day5_parse_error_classified() -> None:
    """Сбой parse_html превращается в ParseError и не повторяется."""

    class BrokenParser(HTMLParser):
        async def parse_html(self, html: str, url: str) -> dict[str, Any]:
            raise ValueError("broken parser")

    async def scenario() -> None:
        async with run_day5_server() as (server, state):
            url = str(server.make_url("/ok"))
            delays: list[float] = []

            async def fake_sleep(delay: float) -> None:
                delays.append(delay)

            strategy = RetryStrategy(
                max_retries=2, base_delay=0.01, sleep_func=fake_sleep
            )
            async with AsyncCrawlerDay5(
                max_concurrent=2,
                requests_per_second=1000.0,
                parser=BrokenParser(),
                retry_strategy=strategy,
            ) as crawler:
                error = await _expect_error(
                    crawler.fetch_and_parse(url), ParseError
                )
                assert error.url == url
                assert isinstance(error.__cause__, ValueError)

            assert state["hits"]["/ok"] == 1
            assert delays == []

            stats = crawler.get_error_stats()
            assert stats["errors_by_type"] == {"ParseError": 1}
            assert stats["permanent_failed_urls"] == [url]
            assert stats["permanent_error_urls"] == []
            assert stats["exhausted_urls"] == []

    asyncio.run(scenario())


def test_day5_network_error_classified() -> None:
    """Connection refused классифицируется как NetworkError."""

    async def scenario() -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()
        url = f"http://127.0.0.1:{port}/"

        strategy = RetryStrategy(max_retries=0)
        async with AsyncCrawlerDay5(
            max_concurrent=1,
            # На Windows подключение к закрытому порту может занять ~2 секунды.
            connect_timeout=3.0,
            read_timeout=0.5,
            retry_strategy=strategy,
        ) as crawler:
            error = await _expect_error(
                strategy.execute_with_retry(crawler.fetch_url, url),
                NetworkError,
            )

        assert error.url == url
        assert strategy.errors_by_type == {"NetworkError": 1}
        assert strategy.exhausted_urls == {url}
        assert strategy.permanent_error_urls == set()
        assert strategy.permanent_failed_urls == {url}

    asyncio.run(scenario())


def test_day5_circuit_breaker() -> None:
    """CircuitBreaker: порог, open, half-open проба и восстановление."""
    now = [100.0]
    breaker = CircuitBreaker(
        failure_threshold=2,
        recovery_timeout=5.0,
        clock=lambda: now[0],
    )
    domain = "example.com"

    assert breaker.get_state(domain) == "closed"
    assert breaker.allow_request(domain) is True

    breaker.record_failure(domain)
    assert breaker.get_state(domain) == "closed"
    assert breaker.allow_request(domain) is True

    breaker.record_failure(domain)
    assert breaker.get_state(domain) == "open"
    assert breaker.allow_request(domain) is False

    now[0] += 5.0
    assert breaker.get_state(domain) == "half-open"
    assert breaker.allow_request(domain) is True
    assert breaker.allow_request(domain) is False  # одна пробная попытка

    breaker.record_failure(domain)
    assert breaker.get_state(domain) == "open"

    now[0] += 5.0
    assert breaker.allow_request(domain) is True
    breaker.record_success(domain)
    assert breaker.get_state(domain) == "closed"
    assert breaker.allow_request(domain) is True

    breaker.record_failure(domain)
    breaker.record_failure(domain)
    breaker.reset()
    assert breaker.get_state(domain) == "closed"


def test_day5_crawler_circuit_breaker_integration() -> None:
    """CircuitBreaker блокирует домен после порога и восстанавливается."""

    async def scenario() -> None:
        async with run_day5_server() as (server, state):
            base = str(server.make_url("/"))
            domain = base.removeprefix("http://").rstrip("/")
            now = [100.0]
            breaker = CircuitBreaker(
                failure_threshold=2,
                recovery_timeout=5.0,
                clock=lambda: now[0],
            )

            async def fake_sleep(delay: float) -> None:
                pass

            strategy = RetryStrategy(
                max_retries=1, base_delay=0.01, sleep_func=fake_sleep
            )
            async with AsyncCrawlerDay5(
                max_concurrent=1,
                requests_per_second=1000.0,
                retry_strategy=strategy,
                circuit_breaker=breaker,
            ) as crawler:
                await _expect_error(
                    strategy.execute_with_retry(
                        crawler.fetch_url, base + "server-error"
                    ),
                    TransientError,
                )
                assert state["hits"]["/server-error"] == 2
                assert breaker.get_state(domain) == "open"

                circuit_error = await _expect_error(
                    strategy.execute_with_retry(crawler.fetch_url, base + "ok"),
                    CircuitOpenError,
                )
                assert "Circuit breaker" in str(circuit_error)
                assert state["hits"].get("/ok", 0) == 0

                now[0] += 5.0
                assert breaker.get_state(domain) == "half-open"
                html = await strategy.execute_with_retry(
                    crawler.fetch_url, base + "ok"
                )
                assert "OK" in html
                assert state["hits"]["/ok"] == 1
                assert breaker.get_state(domain) == "closed"

            stats = crawler.get_error_stats()
            assert stats["errors_by_type"] == {
                "TransientError": 2,
                "CircuitOpenError": 1,
            }
            assert stats["exhausted_urls"] == [base + "server-error"]
            assert stats["permanent_error_urls"] == []
            assert stats["circuit_open_urls"] == []
            assert stats["permanent_failed_urls"] == [base + "server-error"]

    asyncio.run(scenario())


if __name__ == "__main__":
    test_fetch_url_success()
    test_fetch_url_nonexistent()
    test_fetch_url_timeout()
    test_fetch_url_connection_error()
    test_fetch_urls_skips_failed()
    test_parallel_faster_than_sequential()
    test_day2_parse_html_valid()
    test_day2_extract_links_and_relative_urls()
    test_day2_extract_text_and_metadata()
    test_day2_extract_specific_data()
    test_day2_broken_html_returns_partial_result()
    test_day2_empty_html_returns_defaults()
    test_day2_partial_result_on_extractor_error()
    test_day2_fetch_and_parse()
    test_day2_fetch_and_parse_failed_load()
    test_day3_queue_priority_and_stats()
    test_day3_semaphore_manager_limits()
    test_day3_crawl_depth_limit_and_stats()
    test_day3_crawl_depth_two_includes_depth_two()
    test_day3_crawl_url_filters()
    test_day3_crawl_max_pages()
    test_day4_rate_limiter_single_domain()
    test_day4_rate_limiter_per_domain_and_global()
    test_day4_robots_parser()
    test_day4_robots_blocks_url()
    test_day4_min_delay_and_user_agent()
    test_day4_user_agent_rotation()
    test_day4_backoff_on_error()
    test_day5_error_classification()
    test_day5_retry_strategy_backoff_and_success()
    test_day5_retry_strategy_exhausted()
    test_day5_retry_strategy_permanent_and_parse_not_retried()
    test_day5_retry_strategy_per_type_policies()
    test_day5_retry_strategy_cancel_during_backoff()
    test_day5_crawler_retries_503_and_429()
    test_day5_crawler_permanent_statuses_not_retried()
    test_day5_crawler_500_exhausts_retries()
    test_day5_crawler_timeout_retry_and_growth()
    test_day5_crawler_crawl_retries_and_error_stats()
    test_day5_robots_blocked_not_retried()
    test_day5_parse_error_classified()
    test_day5_network_error_classified()
    test_day5_circuit_breaker()
    test_day5_crawler_circuit_breaker_integration()
    print("\nВсе тесты Дней 1–5 пройдены!")
