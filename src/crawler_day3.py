"""День 3 — очередь URL, управление конкурентностью и обход сайта."""

from __future__ import annotations

import asyncio
import heapq
import itertools
import logging
import re
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any
from urllib.parse import urlparse, urlsplit, urlunsplit

from crawler_day1 import DEFAULT_CONNECT_TIMEOUT, DEFAULT_READ_TIMEOUT
from crawler_day2 import AsyncCrawler as BaseAsyncCrawler
from crawler_day2 import HTMLParser

logger = logging.getLogger(__name__)


class CrawlerQueue:
    """Приоритетная очередь URL.

    Меньшее значение priority обрабатывается раньше; при равном приоритете
    сохраняется порядок добавления. Повторный add_url() для уже известного
    URL возвращает False. В depths хранится глубина каждого URL.
    """

    def __init__(self) -> None:
        self._heap: list[tuple[int, int, str]] = []
        self._order = itertools.count()
        self._known: set[str] = set()
        self._in_progress: set[str] = set()
        self._processed: set[str] = set()
        self._failed: dict[str, str] = {}
        self.depths: dict[str, int] = {}

    @property
    def pending(self) -> int:
        """Сколько URL сейчас ждёт в очереди."""
        return len(self._heap)

    def add_url(self, url: str, priority: int = 0, depth: int = 0) -> bool:
        """Добавить URL с приоритетом и глубиной; False — если это дубликат."""
        if not url or url in self._known:
            return False
        self._known.add(url)
        self.depths[url] = depth
        heapq.heappush(self._heap, (priority, next(self._order), url))
        return True

    async def get_next(self) -> str | None:
        """Вернуть следующий URL (меньший priority раньше) или None."""
        if not self._heap:
            return None
        _, _, url = heapq.heappop(self._heap)
        self._in_progress.add(url)
        return url

    def mark_processed(self, url: str) -> None:
        """Отметить URL как успешно обработанный."""
        self._in_progress.discard(url)
        self._failed.pop(url, None)
        self._processed.add(url)

    def mark_failed(self, url: str, error: str) -> None:
        """Отметить URL как неудачный и сохранить текст ошибки."""
        self._in_progress.discard(url)
        self._processed.discard(url)
        self._failed[url] = error

    def get_stats(self) -> dict[str, int]:
        """Вернуть счётчики очереди."""
        return {
            "total": len(self._known),
            "queued": len(self._heap),
            "in_progress": len(self._in_progress),
            "processed": len(self._processed),
            "failed": len(self._failed),
        }


class SemaphoreManager:
    """Общий и доменный лимиты конкурентности.

    ``limit(url)`` — асинхронный контекстный менеджер: внутри него
    одновременно активно не больше ``max_concurrent`` задач всего и не
    больше ``per_domain_limit`` задач на один netloc.
    """

    def __init__(self, max_concurrent: int = 10, per_domain_limit: int = 5) -> None:
        if max_concurrent < 1:
            raise ValueError("max_concurrent должно быть больше нуля")
        if per_domain_limit < 1:
            raise ValueError("per_domain_limit должно быть больше нуля")
        self.max_concurrent = max_concurrent
        self.per_domain_limit = per_domain_limit
        self._global_semaphore = asyncio.Semaphore(max_concurrent)
        self._domain_semaphores: dict[str, asyncio.Semaphore] = {}
        self._active = 0
        self._max_active = 0

    @property
    def active_tasks(self) -> int:
        """Сколько задач сейчас внутри лимитов."""
        return self._active

    @property
    def max_active_tasks(self) -> int:
        """Максимум одновременно активных задач за время работы."""
        return self._max_active

    def get_stats(self) -> dict[str, int]:
        return {
            "max_concurrent": self.max_concurrent,
            "per_domain_limit": self.per_domain_limit,
            "active_tasks": self._active,
            "max_active_tasks": self._max_active,
            "domains": len(self._domain_semaphores),
        }

    def _domain_semaphore(self, url: str) -> asyncio.Semaphore:
        domain = urlparse(url).netloc.lower()
        if domain not in self._domain_semaphores:
            self._domain_semaphores[domain] = asyncio.Semaphore(self.per_domain_limit)
        return self._domain_semaphores[domain]

    @asynccontextmanager
    async def limit(self, url: str) -> AsyncIterator[None]:
        async with self._domain_semaphore(url):
            async with self._global_semaphore:
                self._active += 1
                self._max_active = max(self._max_active, self._active)
                try:
                    yield
                finally:
                    self._active -= 1


class AsyncCrawler(BaseAsyncCrawler):
    """Расширенный краулер Дня 3: очередь, глубина, фильтры и статистика."""

    def __init__(
        self,
        max_concurrent: int = 10,
        *,
        max_depth: int = 2,
        per_domain_limit: int = 5,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        read_timeout: float = DEFAULT_READ_TIMEOUT,
        parser: HTMLParser | None = None,
    ) -> None:
        super().__init__(
            max_concurrent=max_concurrent,
            connect_timeout=connect_timeout,
            read_timeout=read_timeout,
            parser=parser,
        )
        if max_depth < 0:
            raise ValueError("max_depth не может быть отрицательным")
        if per_domain_limit < 1:
            raise ValueError("per_domain_limit должно быть больше нуля")

        self.max_depth = max_depth
        self.per_domain_limit = per_domain_limit
        self.queue = CrawlerQueue()
        self.semaphore_manager = SemaphoreManager(max_concurrent, per_domain_limit)

        self.visited_urls: set[str] = set()
        self.failed_urls: dict[str, str] = {}
        self.processed_urls: dict[str, dict[str, Any]] = {}
        self.url_depths: dict[str, int] = self.queue.depths
        self._seen_urls: set[str] = set()

    @staticmethod
    def _normalize_url(url: str) -> str | None:
        """Оставить только http(s)-URL; убрать фрагмент и нормализовать хост."""
        value = url.strip()
        if not value:
            return None
        parts = urlsplit(value)
        if parts.scheme.lower() not in ("http", "https") or not parts.netloc:
            return None
        return urlunsplit(
            (parts.scheme.lower(), parts.netloc.lower(), parts.path, parts.query, "")
        )

    @staticmethod
    def _compile_patterns(patterns: list[str] | None) -> list[re.Pattern[str]]:
        compiled: list[re.Pattern[str]] = []
        for pattern in patterns or []:
            try:
                compiled.append(re.compile(pattern))
            except re.error as exc:
                logger.warning("Некорректный regex-паттерн %r пропущен: %s", pattern, exc)
        return compiled

    @staticmethod
    def _is_url_allowed(
        url: str,
        *,
        allowed_domains: set[str],
        include_patterns: list[re.Pattern[str]],
        exclude_patterns: list[re.Pattern[str]],
        same_domain_only: bool,
    ) -> bool:
        """Проверить URL по доменному и regex-фильтрам."""
        if same_domain_only and urlparse(url).netloc.lower() not in allowed_domains:
            return False
        if include_patterns and not any(p.search(url) for p in include_patterns):
            return False
        if any(p.search(url) for p in exclude_patterns):
            return False
        return True

    def _log_progress(self, started_at: float, *, final: bool = False) -> None:
        processed = len(self.processed_urls)
        failed = len(self.failed_urls)
        queued = self.queue.pending
        elapsed = max(time.perf_counter() - started_at, 1e-9)
        speed = (processed + failed) / elapsed
        prefix = "Краулинг завершён" if final else "Прогресс"
        logger.info(
            "%s: обработано=%d | в очереди=%d | ошибок=%d | скорость=%.2f стр/с",
            prefix,
            processed,
            queued,
            failed,
            speed,
        )

    async def crawl(
        self,
        start_urls: list[str],
        max_pages: int = 100,
        *,
        same_domain_only: bool = False,
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
        max_depth: int | None = None,
    ) -> dict[str, dict[str, Any]]:
        """Обойти сайт, начиная со start_urls.

        max_pages — максимум URL, взятых в обработку (успешные и неудачные).
        max_depth — максимальная глубина; start_urls имеют глубину 0.
        Фильтры применяются к найденным ссылкам, стартовые URL обрабатываются
        всегда. include_patterns / exclude_patterns — regex по полному URL.
        Возвращает processed_urls (словарь url → результат парсинга).
        """
        depth_limit = self.max_depth if max_depth is None else max_depth
        if depth_limit < 0:
            raise ValueError("max_depth не может быть отрицательным")
        if max_pages < 0:
            raise ValueError("max_pages не может быть отрицательным")

        include_re = self._compile_patterns(include_patterns)
        exclude_re = self._compile_patterns(exclude_patterns)

        self.visited_urls = set()
        self.failed_urls = {}
        self.processed_urls = {}
        self._seen_urls = set()
        self.queue = CrawlerQueue()
        self.url_depths = self.queue.depths
        self.semaphore_manager = SemaphoreManager(
            self.max_concurrent, self.per_domain_limit
        )

        normalized_starts: list[str] = []
        for raw_url in start_urls:
            normalized = self._normalize_url(raw_url)
            if normalized is None:
                logger.warning("Некорректный стартовый URL пропущен: %r", raw_url)
                continue
            normalized_starts.append(normalized)

        allowed_domains = {urlparse(url).netloc.lower() for url in normalized_starts}
        for url in normalized_starts:
            if url in self._seen_urls:
                continue
            self._seen_urls.add(url)
            self.queue.add_url(url, priority=0, depth=0)

        if not normalized_starts or max_pages == 0:
            return self.processed_urls

        started_at = time.perf_counter()
        logger.info(
            "Краулинг запущен: стартовых URL=%d, max_pages=%d, max_depth=%d",
            self.queue.pending,
            max_pages,
            depth_limit,
        )

        async def process(url: str, depth: int) -> None:
            try:
                async with self.semaphore_manager.limit(url):
                    result = await self.fetch_and_parse(url)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error = f"{type(exc).__name__}: {exc}"
                self.failed_urls[url] = error
                self.queue.mark_failed(url, error)
                logger.warning("Ошибка обработки %s: %s", url, error)
                return

            has_data = any(
                result.get(key)
                for key in (
                    "title",
                    "text",
                    "links",
                    "images",
                    "headings",
                    "tables",
                    "lists",
                )
            )
            if not has_data:
                error = "не удалось загрузить страницу или извлечь данные (см. лог)"
                self.failed_urls[url] = error
                self.queue.mark_failed(url, error)
                logger.warning("URL не обработан: %s — %s", url, error)
                return

            self.processed_urls[url] = result
            self.queue.mark_processed(url)

            next_depth = depth + 1
            if next_depth > depth_limit:
                return

            for link in result.get("links", []):
                candidate = self._normalize_url(link)
                if candidate is None or candidate in self._seen_urls:
                    continue
                if not self._is_url_allowed(
                    candidate,
                    allowed_domains=allowed_domains,
                    include_patterns=include_re,
                    exclude_patterns=exclude_re,
                    same_domain_only=same_domain_only,
                ):
                    continue
                self._seen_urls.add(candidate)
                self.queue.add_url(candidate, priority=next_depth, depth=next_depth)

        active: set[asyncio.Task[None]] = set()
        scheduled = 0

        try:
            while True:
                while (
                    len(active) < self.max_concurrent
                    and scheduled < max_pages
                    and self.queue.pending > 0
                ):
                    url = await self.queue.get_next()
                    if url is None:
                        break
                    self.visited_urls.add(url)
                    depth = self.url_depths.get(url, 0)
                    task = asyncio.create_task(process(url, depth))
                    active.add(task)
                    scheduled += 1

                if not active:
                    break

                done, active = await asyncio.wait(
                    active, return_when=asyncio.FIRST_COMPLETED
                )
                for task in done:
                    try:
                        task.result()
                    except Exception:
                        logger.exception("Непредвиденная ошибка задачи краулинга")
                self._log_progress(started_at)
        finally:
            for task in active:
                task.cancel()
            if active:
                await asyncio.gather(*active, return_exceptions=True)

        self._log_progress(started_at, final=True)
        return self.processed_urls


__all__ = ["AsyncCrawler", "CrawlerQueue", "SemaphoreManager"]
