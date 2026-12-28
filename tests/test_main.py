"""Тесты Дней 1–2: HTTP-клиент и парсинг HTML."""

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
    print("\nВсе тесты Дней 1–2 пройдены!")
