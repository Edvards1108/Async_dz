"""Демонстрация Дней 1–2: HTTP-клиент и парсинг HTML.

Запуск из корня репозитория:
    python -B src/main.py
"""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

from crawler_day1 import AsyncCrawler
from crawler_day2 import AsyncCrawler as AsyncCrawlerDay2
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


async def main() -> None:
    """Настроить логирование и запустить демонстрации Дней 1 и 2."""
    setup_logging()
    await demo_day1()
    await demo_day2()


if __name__ == "__main__":
    asyncio.run(main())
