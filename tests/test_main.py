"""Тесты Дня 1: базовый асинхронный HTTP-клиент."""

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

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from crawler_day1 import AsyncCrawler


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

    app.router.add_get("/ok", ok)
    app.router.add_get("/slow", slow)
    app.router.add_get("/delay/{seconds}", delayed)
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


if __name__ == "__main__":
    test_fetch_url_success()
    test_fetch_url_nonexistent()
    test_fetch_url_timeout()
    test_fetch_url_connection_error()
    test_fetch_urls_skips_failed()
    test_parallel_faster_than_sequential()
    print("\nВсе тесты Дня 1 пройдены!")
