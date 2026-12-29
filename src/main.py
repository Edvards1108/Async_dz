"""Демонстрация Дней 1–5: клиент, парсинг, обход, robots.txt и повторы.

Запуск из корня репозитория:
    python -B src/main.py
"""

from __future__ import annotations

import asyncio
import json
import time
from pathlib import Path
from typing import Any

from aiohttp import web

from crawler_day1 import AsyncCrawler
from crawler_day2 import AsyncCrawler as AsyncCrawlerDay2
from crawler_day3 import AsyncCrawler as AsyncCrawlerDay3
from crawler_day4 import AsyncCrawler as AsyncCrawlerDay4
from crawler_day5 import AsyncCrawler as AsyncCrawlerDay5
from crawler_day5 import NetworkError, RetryStrategy, TransientError
from utils import setup_logging

DEMO_URLS = [
    "https://example.com",
    "https://httpbin.org/delay/1",
    "https://httpbin.org/delay/2",
    "https://httpbin.org/html",
    "https://httpbin.org/json",
    "https://www.python.org",
    "https://docs.python.org/3/library/asyncio.html",
    "https://httpbingo.org/delay/1",
]
MAX_CONCURRENT = 5

DEMO_DAY2_URLS = [
    "https://example.com",
    "https://httpbin.org/links/10/0",
    "https://www.python.org",
    "https://docs.python.org/3/library/asyncio.html",
]
LINKS_PREVIEW = 5
HEADINGS_PREVIEW = 5

DEMO_DAY4_ROBOTS = """User-agent: *
Disallow: /private
Allow: /private/public
Crawl-delay: 0.2
"""

DEMO_DAY4_PAGES = {
    "/": (
        "Главная",
        ["/page1", "/docs/", "/private", "/private/public", "/page1"],
    ),
    "/page1": ("Страница 1", ["/page1/child"]),
    "/page1/child": ("Дочерняя страница", []),
    "/docs/": ("Документация", ["/docs/guide"]),
    "/docs/guide": ("Руководство", []),
    "/private": ("Приватная", []),
    "/private/public": ("Публичная страница", []),
}

DEMO_DAY3_PAGES = {
    "/": (
        "Главная",
        [
            "/about",
            "/docs/",
            "/docs/guide",
            "/private",
            "/missing",
            "https://external.example.org/page",
            "/about",
        ],
    ),
    "/about": ("О проекте", ["/"]),
    "/docs/": ("Документация", ["/docs/guide"]),
    "/docs/guide": ("Руководство", ["/docs/guide/deep"]),
    "/docs/guide/deep": ("Глубокий раздел", ["/docs/guide/deep/deeper"]),
    "/docs/guide/deep/deeper": ("Слишком глубоко", []),
    "/private": ("Приватная", []),
}


def print_statuses(urls: list[str], pages: dict[str, str]) -> None:
    """Напечатать статус загрузки для каждого URL."""
    for url in urls:
        if url in pages:
            print(f"  [OK]   {url} — {len(pages[url])} символов")
        else:
            print(f"  [FAIL] {url} — ошибка (подробности в логе)")


async def demo_day1() -> None:
    """День 1: параллельная и последовательная загрузка 8 URL."""
    async with AsyncCrawler(max_concurrent=MAX_CONCURRENT) as crawler:
        print(
            f"\n=== Параллельная загрузка: {len(DEMO_URLS)} URL "
            f"(max_concurrent={MAX_CONCURRENT}) ==="
        )
        started = time.perf_counter()
        pages = await crawler.fetch_urls(DEMO_URLS)
        parallel_time = time.perf_counter() - started

        print_statuses(DEMO_URLS, pages)
        print(
            f"Успешно: {len(pages)} из {len(DEMO_URLS)} | "
            f"время: {parallel_time:.2f} с"
        )

        print("\n=== Последовательная загрузка (для сравнения) ===")
        started = time.perf_counter()
        loaded = 0
        for url in DEMO_URLS:
            if await crawler.fetch_url(url):
                loaded += 1
        sequential_time = time.perf_counter() - started

        print(
            f"Успешно: {loaded} из {len(DEMO_URLS)} | "
            f"время: {sequential_time:.2f} с"
        )

        if parallel_time > 0:
            print(
                "\nПараллельная загрузка быстрее последовательной "
                f"в {sequential_time / parallel_time:.2f} раза."
            )


def _page_summary(result: dict[str, Any]) -> dict[str, Any]:
    """Краткая сводка по результату fetch_and_parse для печати."""
    return {
        "url": result["url"],
        "title": result["title"],
        "text_length": len(result["text"]),
        "links_count": len(result["links"]),
        "links": result["links"][:LINKS_PREVIEW],
        "images_count": len(result["images"]),
        "headings": [
            heading["text"] for heading in result["headings"][:HEADINGS_PREVIEW]
        ],
        "tables_count": len(result["tables"]),
        "lists_count": len(result["lists"]),
    }


async def demo_day2() -> None:
    """День 2: загрузка и парсинг нескольких страниц, вывод статистики."""
    print("\n=== День 2. Парсинг HTML ===")
    async with AsyncCrawlerDay2(max_concurrent=MAX_CONCURRENT) as crawler:
        started = time.perf_counter()
        results = await asyncio.gather(
            *(crawler.fetch_and_parse(url) for url in DEMO_DAY2_URLS)
        )
        elapsed = time.perf_counter() - started

    loaded = sum(1 for result in results if result["text"] or result["title"])
    print(
        f"Загружено и разобрано страниц: {loaded} из {len(results)} "
        f"за {elapsed:.2f} с"
    )
    for result in results:
        print(json.dumps(_page_summary(result), ensure_ascii=False, indent=2))

    total_links = sum(len(result["links"]) for result in results)
    total_text = sum(len(result["text"]) for result in results)
    print(f"\nИтого: ссылок — {total_links}, символов текста — {total_text}")


def _create_day3_demo_app() -> web.Application:
    """Небольшой локальный сайт для демонстрации обхода."""
    app = web.Application()

    async def page(request: web.Request) -> web.Response:
        data = DEMO_DAY3_PAGES.get(request.path)
        if data is None:
            raise web.HTTPNotFound()
        title, links = data
        anchors = "".join(f'<a href="{href}">{href}</a>' for href in links)
        html = (
            f"<html><head><title>{title}</title></head>"
            f"<body><h1>{title}</h1>{anchors}</body></html>"
        )
        return web.Response(text=html, content_type="text/html")

    app.router.add_get("/{path:.*}", page)
    return app


async def demo_day3() -> None:
    """День 3: обход локального сайта с очередью, глубиной и фильтрами."""
    print("\n=== День 3. Очередь, глубина и конкурентность ===")

    app = _create_day3_demo_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    host, port = runner.addresses[0]
    start_url = f"http://{host}:{port}/"

    try:
        async with AsyncCrawlerDay3(
            max_concurrent=3, max_depth=2, per_domain_limit=2
        ) as crawler:
            results = await crawler.crawl(
                start_urls=[start_url],
                max_pages=20,
                same_domain_only=True,
                exclude_patterns=[r"/private$"],
            )

            print(f"\nОбработано страниц: {len(results)}")
            print(f"Ошибок: {len(crawler.failed_urls)}")
            print(f"Посещено URL: {len(crawler.visited_urls)}")
            for url, result in results.items():
                depth = crawler.url_depths.get(url, 0)
                print(f"  [глубина {depth}] {result['title']} — {url}")
            for url, error in crawler.failed_urls.items():
                print(f"  [ошибка] {url} — {error}")
            print(f"Статистика очереди: {crawler.queue.get_stats()}")
    finally:
        await runner.cleanup()

    output_path = Path(__file__).resolve().parents[1] / "data" / "day3_results.json"
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(results, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    print(f"Результаты сохранены: {output_path}")


def _create_day4_demo_app() -> web.Application:
    """Локальный сайт с robots.txt и запрещёнными URL для Дня 4."""
    app = web.Application()

    async def page(request: web.Request) -> web.Response:
        path = request.path
        if path == "/robots.txt":
            return web.Response(text=DEMO_DAY4_ROBOTS, content_type="text/plain")

        data = DEMO_DAY4_PAGES.get(path)
        if data is None:
            raise web.HTTPNotFound()

        title, links = data
        anchors = "".join(f'<a href="{href}">{href}</a>' for href in links)
        html = (
            f"<html><head><title>{title}</title></head>"
            f"<body><h1>{title}</h1>{anchors}</body></html>"
        )
        return web.Response(text=html, content_type="text/html")

    app.router.add_get("/{path:.*}", page)
    return app


async def demo_day4() -> None:
    """День 4: robots.txt, rate limiting, задержки и статистика."""
    print("\n=== День 4. Rate limiting и robots.txt ===")

    app = _create_day4_demo_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    host, port = runner.addresses[0]
    start_url = f"http://{host}:{port}/"

    try:
        async with AsyncCrawlerDay4(
            max_concurrent=5,
            max_depth=2,
            requests_per_second=2.0,
            respect_robots=True,
            min_delay=0.5,
            user_agent="MyBot/1.0",
            max_retries=1,
            backoff_base=0.25,
        ) as crawler:
            results = await crawler.crawl(
                start_urls=[start_url],
                max_pages=20,
                same_domain_only=True,
            )
            stats = crawler.get_speed_stats()
            blocked = sorted(crawler.blocked_urls)

            print(f"\nОбработано страниц: {len(results)}")
            for url, result in results.items():
                print(f"  [OK] {result['title']} — {url}")
            print(f"Заблокировано robots.txt: {len(blocked)}")
            for url in blocked:
                print(f"  [BLOCKED] {url}")
            print(f"Запросов: {stats['requests']}")
            print(f"Текущая скорость: {stats['current_rps']:.2f} req/s")
            print(
                "Средняя задержка между запросами: "
                f"{stats['avg_delay_seconds']:.3f} с"
            )
            print(f"Неудачных URL: {len(crawler.failed_urls)}")
    finally:
        await runner.cleanup()


def _create_day5_demo_app() -> tuple[web.Application, dict[str, int]]:
    """Локальный сайт с 503, 429, 500, 404, 403 и таймаутом для Дня 5."""
    hits: dict[str, int] = {}
    app = web.Application()

    def ok_page(title: str) -> web.Response:
        html = (
            f"<html><head><title>{title}</title></head>"
            f"<body><h1>{title}</h1><p>ok</p></body></html>"
        )
        return web.Response(text=html, content_type="text/html")

    async def page(request: web.Request) -> web.Response:
        path = request.path
        hits[path] = hits.get(path, 0) + 1
        count = hits[path]

        if path == "/":
            links = [
                "/ok",
                "/flaky",
                "/rate-limited",
                "/server-error",
                "/not-found",
                "/forbidden",
                "/timeout",
            ]
            anchors = "".join(f'<a href="{link}">{link}</a>' for link in links)
            html = (
                "<html><head><title>Главная</title></head>"
                f"<body><h1>Главная</h1>{anchors}</body></html>"
            )
            return web.Response(text=html, content_type="text/html")
        if path == "/ok":
            return ok_page("OK")
        if path == "/flaky":
            if count <= 2:
                return web.Response(status=503, text="Service Unavailable")
            return ok_page("Повтор после 503")
        if path == "/rate-limited":
            if count == 1:
                return web.Response(
                    status=429,
                    headers={"Retry-After": "0.1"},
                    text="Too Many Requests",
                )
            return ok_page("Повтор после 429")
        if path == "/server-error":
            return web.Response(status=500, text="Internal Server Error")
        if path == "/not-found":
            raise web.HTTPNotFound()
        if path == "/forbidden":
            return web.Response(status=403, text="Forbidden")
        if path == "/timeout":
            await asyncio.sleep(0.4)
            return ok_page("Таймаут")
        raise web.HTTPNotFound()

    app.router.add_get("/{path:.*}", page)
    return app, hits


async def demo_day5() -> None:
    """День 5: классификация ошибок, повторы, backoff и статистика."""
    print("\n=== День 5. Ошибки, повторы и backoff ===")

    app, hits = _create_day5_demo_app()
    runner = web.AppRunner(app)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    host, port = runner.addresses[0]
    start_url = f"http://{host}:{port}/"

    try:
        retry_strategy = RetryStrategy(
            max_retries=3,
            backoff_factor=2.0,
            retry_on=[TransientError, NetworkError],
            base_delay=0.05,
        )
        async with AsyncCrawlerDay5(
            max_concurrent=4,
            max_depth=1,
            requests_per_second=50.0,
            retry_strategy=retry_strategy,
            connect_timeout=0.5,
            read_timeout=0.1,
            total_timeout=1.0,
            timeout_multiplier=1.5,
        ) as crawler:
            results = await crawler.crawl(
                start_urls=[start_url],
                max_pages=20,
                same_domain_only=True,
            )
            stats = crawler.get_error_stats()
            report = crawler.get_error_report()
            report["pages"] = {
                url: result["title"] for url, result in results.items()
            }
            report["http_requests"] = sum(hits.values())

            print(f"\nОбработано страниц: {len(results)}")
            for url, result in results.items():
                print(f"  [OK] {result['title']} — {url}")
            print(f"Ошибок по типам: {stats['errors_by_type']}")
            print(f"Всего попыток: {stats['total_attempts']}")
            print(f"Всего повторов: {stats['total_retries']}")
            print(f"Успешных повторов: {stats['successful_retries']}")
            print(
                "Средняя задержка повтора: "
                f"{stats['average_retry_delay_seconds']:.3f} с"
            )
            print(f"Неудачных URL: {len(stats['permanent_failed_urls'])}")
            for url in stats["permanent_failed_urls"]:
                print(f"  [FAILED] {url} — {crawler.failed_urls.get(url, '')}")
            print(f"HTTP-запросов: {sum(hits.values())}")
    finally:
        await runner.cleanup()

    output_path = (
        Path(__file__).resolve().parents[1] / "data" / "day5_error_report.json"
    )
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(
        json.dumps(report, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    print(f"Отчёт об ошибках сохранён: {output_path}")


async def main() -> None:
    """Настроить логирование и запустить демонстрации Дней 1–5."""
    setup_logging()
    await demo_day1()
    await demo_day2()
    await demo_day3()
    await demo_day4()
    await demo_day5()


if __name__ == "__main__":
    asyncio.run(main())
