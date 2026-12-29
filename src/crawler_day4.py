"""День 4 — rate limiting, robots.txt и правила вежливости."""

from __future__ import annotations

import asyncio
import logging
import random
import ssl
import time
from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import urlparse, urlsplit
from urllib.robotparser import RobotFileParser

import aiohttp
import certifi

from crawler_day1 import DEFAULT_CONNECT_TIMEOUT, DEFAULT_READ_TIMEOUT, USER_AGENT
from crawler_day2 import HTMLParser
from crawler_day3 import AsyncCrawler as BaseAsyncCrawler

logger = logging.getLogger(__name__)

RobotsFetcher = Callable[[str], Awaitable[tuple[int, str]]]


class RateLimiter:
    """Ограничитель частоты запросов.

    При per_domain=True лимит свой у каждого домена (domain), при
    per_domain=False — один общий лимит. Интервал между стартами запросов:
    max(1 / requests_per_second, min_delay, crawl_delay) + jitter.
    """

    def __init__(
        self,
        requests_per_second: float = 1.0,
        per_domain: bool = True,
        *,
        min_delay: float = 0.0,
        jitter: float = 0.0,
    ) -> None:
        if requests_per_second <= 0:
            raise ValueError("requests_per_second должно быть больше нуля")
        if min_delay < 0:
            raise ValueError("min_delay не может быть отрицательным")
        if jitter < 0:
            raise ValueError("jitter не может быть отрицательным")
        self.requests_per_second = requests_per_second
        self.per_domain = per_domain
        self.min_delay = min_delay
        self.jitter = jitter
        self._locks: dict[str, asyncio.Lock] = {}
        self._next_allowed: dict[str, float] = {}
        self._request_times: list[float] = []
        self._total_wait = 0.0

    def reset(self) -> None:
        """Сбросить расписание и накопленную статистику."""
        self._locks.clear()
        self._next_allowed.clear()
        self._request_times.clear()
        self._total_wait = 0.0

    def _key(self, domain: str | None) -> str:
        if self.per_domain and domain:
            return domain.lower()
        return "__global__"

    async def acquire(
        self, domain: str | None = None, *, crawl_delay: float = 0.0
    ) -> None:
        """Дождаться разрешения на следующий запрос."""
        key = self._key(domain)
        lock = self._locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[key] = lock

        interval = max(1.0 / self.requests_per_second, self.min_delay, crawl_delay)
        if self.jitter:
            interval += random.uniform(0.0, self.jitter)

        started_wait = time.monotonic()
        async with lock:
            now = time.monotonic()
            allowed_at = max(now, self._next_allowed.get(key, now))
            wait = allowed_at - now
            self._next_allowed[key] = allowed_at + interval

        if wait > 0:
            await asyncio.sleep(wait)
        self._total_wait += time.monotonic() - started_wait
        self._request_times.append(time.monotonic())

    def get_stats(self) -> dict[str, float | int]:
        """Запросы, текущая скорость, средняя задержка и суммарное ожидание."""
        n = len(self._request_times)
        avg_delay = 0.0
        current_rps = 0.0
        if n >= 2:
            span = self._request_times[-1] - self._request_times[0]
            if span > 0:
                avg_delay = span / (n - 1)
                recent = self._request_times[-20:]
                recent_span = recent[-1] - recent[0]
                if recent_span > 0:
                    current_rps = (len(recent) - 1) / recent_span
        return {
            "requests": n,
            "current_rps": current_rps,
            "avg_delay_seconds": avg_delay,
            "total_wait_seconds": self._total_wait,
        }


class RobotsParser:
    """Загрузка, разбор и кэширование robots.txt по доменам."""

    def __init__(
        self,
        fetch_func: RobotsFetcher | None = None,
        *,
        user_agent: str = USER_AGENT,
    ) -> None:
        self._fetch_func = fetch_func
        self.user_agent = user_agent
        self._rules: dict[str, RobotFileParser] = {}
        self._delays: dict[str, list[tuple[list[str], float]]] = {}
        self._cache: dict[str, dict[str, Any]] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._last_domain: str | None = None

    async def _fetch_text(self, robots_url: str) -> tuple[int, str]:
        if self._fetch_func is not None:
            return await self._fetch_func(robots_url)

        timeout = aiohttp.ClientTimeout(total=10, connect=5, sock_read=10)
        context = ssl.create_default_context(cafile=certifi.where())
        connector = aiohttp.TCPConnector(ssl=context)
        headers = {"User-Agent": self.user_agent}
        async with aiohttp.ClientSession(
            timeout=timeout, connector=connector, headers=headers
        ) as session:
            async with session.get(robots_url) as response:
                return response.status, await response.text()

    async def fetch_robots(self, base_url: str) -> dict[str, Any]:
        """Загрузить и закэшировать robots.txt для домена base_url."""
        parts = urlsplit(base_url)
        if parts.scheme.lower() not in ("http", "https") or not parts.netloc:
            raise ValueError(f"Некорректный URL для robots.txt: {base_url!r}")
        domain = parts.netloc.lower()
        if domain in self._cache:
            return self._cache[domain]

        lock = self._locks.get(domain)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[domain] = lock

        async with lock:
            if domain in self._cache:
                return self._cache[domain]

            robots_url = f"{parts.scheme.lower()}://{parts.netloc}/robots.txt"
            status: int | None = None
            text = ""
            error: str | None = None
            try:
                status, text = await self._fetch_text(robots_url)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error = f"{type(exc).__name__}: {exc}"
                logger.warning(
                    "Не удалось загрузить %s: %s — %s",
                    robots_url,
                    type(exc).__name__,
                    exc,
                )

            rules = RobotFileParser()
            if status == 200:
                rules.parse(text.splitlines())
            else:
                rules.parse([])
                if status not in (None, 200):
                    logger.warning(
                        "robots.txt %s вернул статус %s — правил нет",
                        robots_url,
                        status,
                    )

            self._rules[domain] = rules
            self._delays[domain] = (
                self._parse_crawl_delays(text) if status == 200 else []
            )
            self._last_domain = domain
            info: dict[str, Any] = {
                "domain": domain,
                "robots_url": robots_url,
                "status": status,
                "found": status == 200,
                "error": error,
                "rules": rules,
                "sitemaps": rules.site_maps() or [],
            }
            self._cache[domain] = info
            return info

    def can_fetch(self, url: str, user_agent: str = "*") -> bool:
        """Разрешён ли URL для указанного User-Agent по закэшированным правилам."""
        domain = urlparse(url).netloc.lower()
        rules = self._rules.get(domain)
        if rules is None:
            logger.debug(
                "robots.txt для %s не загружен — считаю URL разрешённым", domain
            )
            return True
        return rules.can_fetch(user_agent, url)

    def get_crawl_delay(
        self, user_agent: str = "*", base_url: str | None = None
    ) -> float:
        """Вернуть Crawl-delay для домена (по умолчанию — последний загруженный)."""
        if base_url is not None:
            domain = urlparse(base_url).netloc.lower()
        else:
            domain = self._last_domain or ""
        if not domain:
            return 0.0

        token = user_agent.split("/")[0].strip().lower() if user_agent else ""
        wildcard_delay = 0.0
        for agents, delay in self._delays.get(domain, []):
            if any(agent != "*" and agent in token for agent in agents):
                return float(delay)
            if "*" in agents:
                wildcard_delay = float(delay)
        return wildcard_delay

    @staticmethod
    def _parse_crawl_delays(text: str) -> list[tuple[list[str], float]]:
        """Разобрать Crawl-delay (включая дробные значения) по группам."""
        groups: list[tuple[list[str], float]] = []
        agents: list[str] = []
        delay: float | None = None
        has_rules = False

        def finish_group() -> None:
            nonlocal agents, delay, has_rules
            if agents:
                groups.append((agents, delay if delay is not None else 0.0))
            agents = []
            delay = None
            has_rules = False

        for raw_line in text.splitlines():
            line = raw_line.split("#", 1)[0].strip()
            if not line or ":" not in line:
                continue
            key, _, value = line.partition(":")
            key = key.strip().lower()
            value = value.strip()
            if key == "user-agent":
                if has_rules:
                    finish_group()
                if value:
                    agents.append(value.lower())
            elif key in {"allow", "disallow", "crawl-delay", "request-rate"}:
                has_rules = True
                if key == "crawl-delay":
                    try:
                        delay = float(value.replace(",", "."))
                    except ValueError:
                        pass
        finish_group()
        return groups


class AsyncCrawler(BaseAsyncCrawler):
    """AsyncCrawler Дня 4: rate limiting, robots.txt, задержки и backoff."""

    def __init__(
        self,
        max_concurrent: int = 10,
        *,
        max_depth: int = 2,
        per_domain_limit: int = 5,
        requests_per_second: float = 1.0,
        per_domain: bool = True,
        respect_robots: bool = False,
        min_delay: float = 0.0,
        jitter: float = 0.0,
        user_agent: str = USER_AGENT,
        user_agents: list[str] | None = None,
        max_retries: int = 2,
        backoff_base: float = 0.5,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        read_timeout: float = DEFAULT_READ_TIMEOUT,
        parser: HTMLParser | None = None,
    ) -> None:
        super().__init__(
            max_concurrent=max_concurrent,
            max_depth=max_depth,
            per_domain_limit=per_domain_limit,
            connect_timeout=connect_timeout,
            read_timeout=read_timeout,
            parser=parser,
        )
        if requests_per_second <= 0:
            raise ValueError("requests_per_second должно быть больше нуля")
        if min_delay < 0:
            raise ValueError("min_delay не может быть отрицательным")
        if jitter < 0:
            raise ValueError("jitter не может быть отрицательным")
        if max_retries < 0:
            raise ValueError("max_retries не может быть отрицательным")
        if backoff_base < 0:
            raise ValueError("backoff_base не может быть отрицательным")

        self.requests_per_second = requests_per_second
        self.per_domain = per_domain
        self.respect_robots = respect_robots
        self.min_delay = min_delay
        self.jitter = jitter
        self.user_agent = user_agent or USER_AGENT
        self.user_agents = [ua for ua in (user_agents or []) if ua]
        self.max_retries = max_retries
        self.backoff_base = backoff_base

        self.rate_limiter = RateLimiter(
            requests_per_second,
            per_domain=per_domain,
            min_delay=min_delay,
            jitter=jitter,
        )
        self.robots_parser = RobotsParser(
            fetch_func=self._fetch_robots_text,
            user_agent=self.user_agent,
        )
        self.blocked_urls: set[str] = set()
        self._user_agent_index = 0

    async def _fetch_robots_text(self, robots_url: str) -> tuple[int, str]:
        headers = {"User-Agent": self.user_agent}
        async with self.session.get(robots_url, headers=headers) as response:
            return response.status, await response.text()

    def _pick_user_agent(self) -> str:
        if not self.user_agents:
            return self.user_agent
        user_agent = self.user_agents[self._user_agent_index % len(self.user_agents)]
        self._user_agent_index += 1
        return user_agent

    def backoff_delay(self, attempt: int) -> float:
        """Задержка перед повтором: backoff_base * 2**attempt."""
        if attempt < 0:
            raise ValueError("attempt не может быть отрицательным")
        return self.backoff_base * (2 ** attempt)

    async def _request_once(self, url: str, user_agent: str) -> str:
        logger.info("Загрузка начата: %s", url)
        try:
            async with self._semaphore:
                async with self.session.get(
                    url, headers={"User-Agent": user_agent}
                ) as response:
                    response.raise_for_status()
                    html = await response.text()
                    status = response.status

            logger.info(
                "Загрузка завершена успешно: %s (HTTP %d, символов: %d)",
                url,
                status,
                len(html),
            )
            return html
        except asyncio.TimeoutError as exc:
            logger.error("Таймаут при загрузке %s: %s", url, type(exc).__name__)
        except aiohttp.ClientResponseError as exc:
            logger.error(
                "HTTP-ошибка при загрузке %s: %s (статус %d)",
                url,
                type(exc).__name__,
                exc.status,
            )
        except aiohttp.ClientError as exc:
            logger.error(
                "Сетевая ошибка при загрузке %s: %s — %s",
                url,
                type(exc).__name__,
                exc,
            )
        return ""

    async def fetch_url(self, url: str) -> str:
        """Загрузить URL с robots.txt, rate limiting и backoff."""
        user_agent = self._pick_user_agent()
        crawl_delay = 0.0

        if self.respect_robots:
            await self.robots_parser.fetch_robots(url)
            if not self.robots_parser.can_fetch(url, user_agent):
                self.blocked_urls.add(url)
                logger.warning(
                    "robots.txt запрещает загрузку: %s (User-Agent: %s)",
                    url,
                    user_agent,
                )
                return ""
            crawl_delay = self.robots_parser.get_crawl_delay(
                user_agent, base_url=url
            )

        domain = urlparse(url).netloc.lower() or None
        for attempt in range(self.max_retries + 1):
            await self.rate_limiter.acquire(domain, crawl_delay=crawl_delay)
            html = await self._request_once(url, user_agent)
            if html:
                return html
            if attempt < self.max_retries:
                delay = self.backoff_delay(attempt)
                logger.warning(
                    "Попытка %d из %d не удалась для %s; повтор через %.2f с",
                    attempt + 1,
                    self.max_retries + 1,
                    url,
                    delay,
                )
                await asyncio.sleep(delay)
        return ""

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
        """Обойти сайт с учётом rate limiting, robots.txt и backoff."""
        self.blocked_urls = set()
        self._user_agent_index = 0
        self.rate_limiter.reset()
        results = await super().crawl(
            start_urls,
            max_pages=max_pages,
            same_domain_only=same_domain_only,
            include_patterns=include_patterns,
            exclude_patterns=exclude_patterns,
            max_depth=max_depth,
        )
        for url in self.blocked_urls:
            if url in self.failed_urls:
                self.failed_urls[url] = "заблокировано robots.txt"
        self._log_speed_stats()
        return results

    def get_speed_stats(self) -> dict[str, float | int]:
        """Статистика: запросы, req/s, средняя задержка, blocked robots."""
        stats = self.rate_limiter.get_stats()
        stats["blocked_by_robots"] = len(self.blocked_urls)
        return stats

    def _log_speed_stats(self) -> None:
        stats = self.get_speed_stats()
        logger.info(
            "Скорость: запросов=%d | текущая=%.2f req/s | "
            "средняя задержка=%.3f с | заблокировано robots.txt=%d",
            stats["requests"],
            stats["current_rps"],
            stats["avg_delay_seconds"],
            stats["blocked_by_robots"],
        )


__all__ = ["AsyncCrawler", "RateLimiter", "RobotsParser"]
