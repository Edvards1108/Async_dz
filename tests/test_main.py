"""Тесты Дней 1–3: HTTP-клиент, парсинг HTML и обход сайта."""

from __future__ import annotations

import asyncio
import socket
import sys
import time
import unittest
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from aiohttp import web
from aiohttp.test_utils import TestServer
from bs4 import BeautifulSoup

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from crawler_day1 import AsyncCrawler
from crawler_day2 import AsyncCrawler as AsyncCrawlerDay2
from crawler_day2 import HTMLParser
from crawler_day3 import AsyncCrawler as AsyncCrawlerDay3
from crawler_day3 import CrawlerQueue, SemaphoreManager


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
    print("\nВсе тесты Дней 1–3 пройдены!")
