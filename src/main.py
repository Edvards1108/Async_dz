"""Демонстрация Дня 1 — базового асинхронного HTTP-клиента.

Запуск из корня репозитория:
    python -B src/main.py
"""

from __future__ import annotations

import asyncio
import time

from crawler_day1 import AsyncCrawler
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


async def main() -> None:
    """Настроить логирование и запустить демонстрацию Дня 1."""
    setup_logging()
    await demo_day1()


if __name__ == "__main__":
    asyncio.run(main())
