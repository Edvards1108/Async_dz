"""День 5 — классификация ошибок, автоматические повторы и backoff."""

from __future__ import annotations

import asyncio
import logging
import math
import time
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from typing import Any
from urllib.parse import urlparse

import aiohttp

from crawler_day1 import DEFAULT_CONNECT_TIMEOUT, DEFAULT_READ_TIMEOUT, USER_AGENT
from crawler_day2 import HTMLParser
from crawler_day4 import AsyncCrawler as BaseAsyncCrawler

logger = logging.getLogger(__name__)

# Номер попытки (с нуля), доступный fetch_url во время вызова RetryStrategy.
_current_attempt: ContextVar[int] = ContextVar("crawler_day5_attempt", default=0)


class CrawlerError(Exception):
    """Базовая ошибка краулера с URL, HTTP-статусом и Retry-After."""

    def __init__(
        self,
        message: str = "",
        *,
        url: str | None = None,
        status: int | None = None,
        retry_after: float | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.url = url
        self.status = status
        self.retry_after = retry_after


class TransientError(CrawlerError):
    """Временная ошибка: таймаут, 429, 5xx — запрос можно повторить."""


class PermanentError(CrawlerError):
    """Постоянная ошибка: 401, 403, 404 и другие 4xx — повторять не нужно."""


class NetworkError(CrawlerError):
    """Сетевая ошибка: DNS, connection refused, обрыв соединения."""


class ParseError(CrawlerError):
    """Ошибка парсинга HTML или пустой результат разбора."""


class CircuitOpenError(CrawlerError):
    """Домен временно заблокирован CircuitBreaker; повтор не выполняется."""


def parse_retry_after(value: str | None) -> float | None:
    """Разобрать Retry-After (секунды или HTTP-date) в число секунд."""
    if not value:
        return None
    text = value.strip()
    try:
        seconds = float(text)
    except ValueError:
        pass
    else:
        return max(0.0, seconds) if math.isfinite(seconds) else None

    try:
        retry_at = parsedate_to_datetime(text)
    except (TypeError, ValueError, IndexError, OverflowError):
        return None
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=timezone.utc)
    seconds = (retry_at - datetime.now(timezone.utc)).total_seconds()
    return max(0.0, seconds) if math.isfinite(seconds) else None


def classify_http_status(
    status: int,
    url: str,
    retry_after: float | None = None,
) -> CrawlerError:
    """Сопоставить HTTP-статус с классом ошибки Дня 5."""
    if status == 429:
        return TransientError(
            f"HTTP 429 Too Many Requests: {url}",
            url=url,
            status=status,
            retry_after=retry_after,
        )
    if status in (408, 425):
        return TransientError(
            f"HTTP {status}: {url}", url=url, status=status, retry_after=retry_after
        )
    if status in (401, 403, 404) or 400 <= status < 500:
        return PermanentError(f"HTTP {status}: {url}", url=url, status=status)
    if 500 <= status < 600:
        return TransientError(
            f"HTTP {status}: {url}", url=url, status=status, retry_after=retry_after
        )
    return PermanentError(
        f"Неожиданный HTTP-статус {status}: {url}", url=url, status=status
    )


class RetryStrategy:
    """Повторы операций с экспоненциальным backoff и фильтром ошибок.

    max_retries — число повторов после первой попытки (всего попыток
    max_retries + 1). Задержка перед повтором с номером attempt (с нуля):
    base_delay * factor ** attempt. Для 429 учитывается Retry-After: итоговая
    задержка не меньше него. Для разных типов ошибок можно задать отдельные
    лимит и коэффициент через max_retries_by_type / backoff_by_type.
    """

    def __init__(
        self,
        max_retries: int = 3,
        backoff_factor: float = 2.0,
        retry_on: list[type[BaseException]] | None = None,
        *,
        base_delay: float = 1.0,
        max_retries_by_type: dict[type[BaseException], int] | None = None,
        backoff_by_type: dict[type[BaseException], float] | None = None,
        sleep_func: Callable[[float], Awaitable[Any]] | None = None,
    ) -> None:
        if max_retries < 0:
            raise ValueError("max_retries не может быть отрицательным")
        if backoff_factor <= 0:
            raise ValueError("backoff_factor должен быть больше нуля")
        if base_delay < 0:
            raise ValueError("base_delay не может быть отрицательным")
        for error_type, limit in (max_retries_by_type or {}).items():
            if limit < 0:
                raise ValueError(
                    f"max_retries_by_type[{error_type.__name__}] не может быть отрицательным"
                )
        for error_type, factor in (backoff_by_type or {}).items():
            if factor <= 0:
                raise ValueError(
                    f"backoff_by_type[{error_type.__name__}] должен быть больше нуля"
                )

        self.max_retries = max_retries
        self.backoff_factor = backoff_factor
        self.retry_on = (
            tuple(retry_on)
            if retry_on is not None
            else (TransientError, NetworkError)
        )
        self.base_delay = base_delay
        self.max_retries_by_type = dict(max_retries_by_type or {})
        self.backoff_by_type = dict(backoff_by_type or {})
        self._sleep = sleep_func or asyncio.sleep
        self.reset_stats()

    def reset_stats(self) -> None:
        """Сбросить статистику и журнал ошибок."""
        self.total_attempts = 0
        self.total_retries = 0
        self.errors_by_type: dict[str, int] = {}
        self.successful_retries = 0
        self.retry_delays: list[float] = []
        self.permanent_failed_urls: set[str] = set()
        self.permanent_error_urls: set[str] = set()
        self.exhausted_urls: set[str] = set()
        self.circuit_open_urls: set[str] = set()
        self.error_log: list[dict[str, Any]] = []

    @staticmethod
    def _mapping_value(mapping: dict[type[BaseException], Any], error: BaseException) -> Any | None:
        for cls in type(error).__mro__:
            if cls in mapping:
                return mapping[cls]
        return None

    def _max_retries_for(self, error: BaseException) -> int:
        value = self._mapping_value(self.max_retries_by_type, error)
        return self.max_retries if value is None else int(value)

    def get_backoff_delay(self, attempt: int, error: BaseException | None = None) -> float:
        """Задержка перед повтором после попытки с индексом attempt (с нуля)."""
        if attempt < 0:
            raise ValueError("attempt не может быть отрицательным")
        factor = self.backoff_factor
        if error is not None:
            override = self._mapping_value(self.backoff_by_type, error)
            if override is not None:
                factor = float(override)
        delay = self.base_delay * (factor ** attempt)
        if error is not None:
            retry_after = getattr(error, "retry_after", None)
            if retry_after is not None:
                try:
                    retry_after_seconds = float(retry_after)
                except (TypeError, ValueError):
                    retry_after_seconds = None
                if (
                    retry_after_seconds is not None
                    and math.isfinite(retry_after_seconds)
                    and retry_after_seconds > 0
                ):
                    delay = max(delay, retry_after_seconds)
        return max(0.0, delay)

    @staticmethod
    def _extract_url(
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
        error: BaseException | None = None,
    ) -> str | None:
        candidate: Any = args[0] if args else kwargs.get("url")
        if candidate is None and error is not None:
            candidate = getattr(error, "url", None)
        return candidate if isinstance(candidate, str) else None

    def _append_error_log(
        self,
        *,
        url: str | None,
        error: BaseException,
        attempt: int,
        attempts_for_type: int,
        max_retries_for_type: int,
        retryable: bool,
        will_retry: bool,
        delay: float | None,
    ) -> dict[str, Any]:
        record = {
            "url": url,
            "error_type": type(error).__name__,
            "message": str(error),
            "status": getattr(error, "status", None),
            "attempt": attempt + 1,
            "attempts_for_type": attempts_for_type,
            "max_retries_for_type": max_retries_for_type,
            "retryable": retryable,
            "will_retry": will_retry,
            "next_delay_seconds": delay,
            "outcome": "retry" if will_retry else "failed",
        }
        self.error_log.append(record)
        return record

    async def execute_with_retry(
        self,
        coro: Callable[..., Awaitable[Any]],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """Вызывать coro(*args, **kwargs), повторяя разрешённые ошибки."""
        if not callable(coro):
            raise TypeError("execute_with_retry ожидает вызываемую функцию")
        url = self._extract_url(args, kwargs)
        attempt = 0
        retries_by_type: dict[str, int] = {}

        while True:
            self.total_attempts += 1
            token = _current_attempt.set(attempt)
            try:
                try:
                    result = await coro(*args, **kwargs)
                finally:
                    _current_attempt.reset(token)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                error_name = type(exc).__name__
                self.errors_by_type[error_name] = (
                    self.errors_by_type.get(error_name, 0) + 1
                )
                error_url = url or getattr(exc, "url", None)
                if url is None and error_url:
                    url = error_url
                retryable = (
                    not isinstance(exc, CircuitOpenError)
                    and bool(self.retry_on)
                    and isinstance(exc, self.retry_on)
                )
                limit = self._max_retries_for(exc)
                type_retries = retries_by_type.get(error_name, 0)
                retry_allowed = (
                    retryable
                    and attempt < self.max_retries
                    and type_retries < limit
                )

                if retry_allowed:
                    # Степень backoff и лимит считаются отдельно для каждого
                    # типа ошибки; общий max_retries остаётся верхним пределом.
                    delay = self.get_backoff_delay(type_retries, exc)
                    record = self._append_error_log(
                        url=error_url,
                        error=exc,
                        attempt=attempt,
                        attempts_for_type=type_retries + 1,
                        max_retries_for_type=limit,
                        retryable=retryable,
                        will_retry=True,
                        delay=delay,
                    )
                    logger.warning(
                        "Ошибка: тип=%s | URL=%s | попытка=%d | "
                        "повтор этого типа=%d/%d | всего повторов=%d/%d | "
                        "следующий через %.3f с | %s",
                        error_name,
                        error_url or "<unknown>",
                        attempt + 1,
                        type_retries + 1,
                        limit,
                        attempt + 1,
                        self.max_retries,
                        delay,
                        exc,
                    )
                    try:
                        await self._sleep(delay)
                    except asyncio.CancelledError:
                        record["outcome"] = "cancelled"
                        record["will_retry"] = False
                        raise
                    self.total_retries += 1
                    self.retry_delays.append(delay)
                    retries_by_type[error_name] = type_retries + 1
                    attempt += 1
                    continue

                if isinstance(exc, PermanentError) and error_url:
                    self.permanent_error_urls.add(error_url)
                if isinstance(exc, CircuitOpenError) and error_url:
                    self.circuit_open_urls.add(error_url)
                if retryable and error_url:
                    self.exhausted_urls.add(error_url)
                if error_url:
                    self.permanent_failed_urls.add(error_url)
                self._append_error_log(
                    url=error_url,
                    error=exc,
                    attempt=attempt,
                    attempts_for_type=type_retries + 1,
                    max_retries_for_type=limit,
                    retryable=retryable,
                    will_retry=False,
                    delay=None,
                )
                if retryable:
                    logger.error(
                        "Итог: неудача | тип=%s | URL=%s | попытка=%d | "
                        "повторов типа=%d/%d | всего повторов=%d/%d | "
                        "повторы исчерпаны | %s",
                        error_name,
                        error_url or "<unknown>",
                        attempt + 1,
                        type_retries,
                        limit,
                        attempt,
                        self.max_retries,
                        exc,
                    )
                else:
                    logger.error(
                        "Итог: неудача | тип=%s | URL=%s | попытка=%d | "
                        "повтор не выполняется | %s",
                        error_name,
                        error_url or "<unknown>",
                        attempt + 1,
                        exc,
                    )
                raise

            if url:
                # URL успешно загружен — убираем его из окончательно неудачных.
                self.permanent_failed_urls.discard(url)
                self.permanent_error_urls.discard(url)
                self.exhausted_urls.discard(url)
                self.circuit_open_urls.discard(url)
            if attempt > 0:
                self.successful_retries += 1
                logger.info(
                    "Итог: успех после %d повторов | URL=%s",
                    attempt,
                    url or "<unknown>",
                )
            else:
                logger.debug(
                    "Итог: успех с первой попытки | URL=%s", url or "<unknown>"
                )
            return result

    def get_stats(self) -> dict[str, Any]:
        """Сводная статистика ошибок и повторов."""
        retry_delay_sum = sum(self.retry_delays)
        retry_delay_count = len(self.retry_delays)
        return {
            "total_attempts": self.total_attempts,
            "total_retries": self.total_retries,
            "total_errors": sum(self.errors_by_type.values()),
            "errors_by_type": dict(self.errors_by_type),
            "successful_retries": self.successful_retries,
            "average_retry_delay_seconds": (
                retry_delay_sum / retry_delay_count if retry_delay_count else 0.0
            ),
            "total_retry_delay_seconds": retry_delay_sum,
            "retry_delays_seconds": list(self.retry_delays),
            "permanent_failed_urls": sorted(self.permanent_failed_urls),
            "permanent_error_urls": sorted(self.permanent_error_urls),
            "exhausted_urls": sorted(self.exhausted_urls),
            "circuit_open_urls": sorted(self.circuit_open_urls),
        }

    def get_error_log(self) -> list[dict[str, Any]]:
        """Копия журнала попыток, завершившихся ошибкой."""
        return [dict(record) for record in self.error_log]


class CircuitBreaker:
    """Простой circuit breaker по доменам.

    После failure_threshold последовательных ошибок домен блокируется на
    recovery_timeout секунд. Затем пропускается пробный запрос (half-open):
    успех закрывает breaker, ошибка снова открывает его.
    """

    def __init__(
        self,
        failure_threshold: int = 3,
        recovery_timeout: float = 30.0,
        clock: Callable[[], float] | None = None,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold должен быть больше нуля")
        if recovery_timeout <= 0:
            raise ValueError("recovery_timeout должен быть больше нуля")
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self._clock = clock or time.monotonic
        self._failures: dict[str, int] = {}
        self._opened_until: dict[str, float] = {}
        self._probe_in_flight: set[str] = set()

    def get_state(self, domain: str) -> str:
        """Вернуть состояние домена: closed, open или half-open."""
        opened_until = self._opened_until.get(domain)
        if opened_until is None:
            return "closed"
        if self._clock() < opened_until:
            return "open"
        return "half-open"

    def allow_request(self, domain: str) -> bool:
        """Можно ли сейчас выполнить запрос к домену."""
        state = self.get_state(domain)
        if state == "open":
            return False
        if state == "half-open":
            if domain in self._probe_in_flight:
                return False
            self._probe_in_flight.add(domain)
        return True

    def record_success(self, domain: str) -> None:
        """Успешный запрос закрывает breaker и сбрасывает счётчик ошибок."""
        self._failures.pop(domain, None)
        self._opened_until.pop(domain, None)
        self._probe_in_flight.discard(domain)

    def record_failure(self, domain: str) -> None:
        """Учесть ошибку; после порога открыть breaker на recovery_timeout."""
        self._probe_in_flight.discard(domain)
        failures = self._failures.get(domain, 0) + 1
        self._failures[domain] = failures
        if failures >= self.failure_threshold:
            self._opened_until[domain] = self._clock() + self.recovery_timeout

    def release_probe(self, domain: str) -> None:
        """Освободить половину open-состояния (например, при отмене запроса)."""
        self._probe_in_flight.discard(domain)

    def reset(self) -> None:
        """Сбросить состояние всех доменов."""
        self._failures.clear()
        self._opened_until.clear()
        self._probe_in_flight.clear()


class AsyncCrawler(BaseAsyncCrawler):
    """AsyncCrawler Дня 5: классификация ошибок, повторы и backoff.

    fetch_url() выполняет одну попытку и при ошибке бросает один из
    CrawlerError. Повторы выполняет retry_strategy: явно через
    execute_with_retry(crawler.fetch_url, url) или автоматически внутри
    fetch_and_parse(), fetch_urls() и crawl().
    """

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
        retry_strategy: RetryStrategy | None = None,
        circuit_breaker: CircuitBreaker | None = None,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        read_timeout: float = DEFAULT_READ_TIMEOUT,
        total_timeout: float | None = 30.0,
        timeout_multiplier: float = 1.5,
        parser: HTMLParser | None = None,
    ) -> None:
        if total_timeout is not None and total_timeout <= 0:
            raise ValueError("total_timeout должен быть больше нуля")
        if timeout_multiplier < 1.0:
            raise ValueError("timeout_multiplier должен быть не меньше 1.0")

        super().__init__(
            max_concurrent=max_concurrent,
            max_depth=max_depth,
            per_domain_limit=per_domain_limit,
            requests_per_second=requests_per_second,
            per_domain=per_domain,
            respect_robots=respect_robots,
            min_delay=min_delay,
            jitter=jitter,
            user_agent=user_agent,
            user_agents=user_agents,
            max_retries=0,  # повторы Дня 4 отключены: их выполняет RetryStrategy
            backoff_base=0.0,
            connect_timeout=connect_timeout,
            read_timeout=read_timeout,
            parser=parser,
        )
        self.retry_strategy = retry_strategy or RetryStrategy()
        self.circuit_breaker = circuit_breaker
        self.connect_timeout = connect_timeout
        self.read_timeout = read_timeout
        self.total_timeout = total_timeout
        self.timeout_multiplier = timeout_multiplier
        if total_timeout is not None:
            self._timeout = aiohttp.ClientTimeout(
                total=total_timeout,
                connect=connect_timeout,
                sock_read=read_timeout,
            )
        self.last_errors: dict[str, CrawlerError] = {}

    def get_timeout_for_attempt(self, attempt: int) -> aiohttp.ClientTimeout:
        """Таймауты попытки: растут в timeout_multiplier ** attempt раз."""
        if attempt < 0:
            raise ValueError("attempt не может быть отрицательным")
        factor = self.timeout_multiplier ** attempt
        return aiohttp.ClientTimeout(
            total=None if self.total_timeout is None else self.total_timeout * factor,
            connect=self.connect_timeout * factor,
            sock_read=self.read_timeout * factor,
        )

    async def _request_classified(
        self,
        url: str,
        user_agent: str,
        timeout: aiohttp.ClientTimeout | None = None,
    ) -> str:
        """Одна HTTP-попытка; ошибки превращаются в CrawlerError."""
        logger.info("Загрузка начата: %s", url)
        try:
            async with self._semaphore:
                async with self.session.get(
                    url, headers={"User-Agent": user_agent}, timeout=timeout
                ) as response:
                    status = response.status
                    if status >= 400:
                        retry_after = parse_retry_after(
                            response.headers.get("Retry-After")
                        )
                        error = classify_http_status(
                            status, url, retry_after=retry_after
                        )
                        logger.warning(
                            "HTTP %d при загрузке %s: %s",
                            status,
                            url,
                            type(error).__name__,
                        )
                        raise error
                    html = await response.text()

            if not html.strip():
                raise ParseError(f"Пустой HTML: {url}", url=url)
            logger.info(
                "Загрузка завершена успешно: %s (HTTP %d, символов: %d)",
                url,
                status,
                len(html),
            )
            return html
        except CrawlerError:
            raise
        except asyncio.TimeoutError as exc:
            logger.warning("Таймаут при загрузке %s: %s", url, type(exc).__name__)
            raise TransientError(
                f"Таймаут при загрузке {url}: {type(exc).__name__}", url=url
            ) from exc
        except aiohttp.ClientResponseError as exc:
            retry_after = parse_retry_after(
                exc.headers.get("Retry-After") if exc.headers else None
            )
            error = classify_http_status(exc.status, url, retry_after=retry_after)
            logger.warning(
                "HTTP %d при загрузке %s: %s", exc.status, url, type(error).__name__
            )
            raise error from exc
        except aiohttp.ClientError as exc:
            logger.warning(
                "Сетевая ошибка при загрузке %s: %s — %s",
                url,
                type(exc).__name__,
                exc,
            )
            raise NetworkError(
                f"Сетевая ошибка при загрузке {url}: {type(exc).__name__}: {exc}",
                url=url,
            ) from exc

    async def fetch_url(self, url: str) -> str:
        """Одна попытка загрузки с robots.txt, rate limiting и классификацией.

        При ошибке бросает TransientError / PermanentError / NetworkError /
        ParseError. Для автоматических повторов используйте
        retry_strategy.execute_with_retry(crawler.fetch_url, url),
        fetch_and_parse() или crawl().
        """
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
                raise PermanentError(
                    f"robots.txt запрещает загрузку: {url}", url=url
                )
            crawl_delay = self.robots_parser.get_crawl_delay(
                user_agent, base_url=url
            )

        domain = urlparse(url).netloc.lower() or None
        domain_key = domain or ""
        breaker = self.circuit_breaker
        if breaker is not None and not breaker.allow_request(domain_key):
            logger.warning(
                "Circuit breaker открыт для домена %s: пропуск %s",
                domain_key,
                url,
            )
            raise CircuitOpenError(
                f"Circuit breaker открыт для домена {domain_key}: {url}",
                url=url,
            )

        attempt = _current_attempt.get()
        if attempt > 0:
            logger.info("Повторная попытка %d: %s", attempt + 1, url)
        timeout = self.get_timeout_for_attempt(attempt)
        try:
            await self.rate_limiter.acquire(domain, crawl_delay=crawl_delay)
            html = await self._request_classified(
                url, user_agent, timeout=timeout
            )
        except (TransientError, NetworkError):
            if breaker is not None:
                breaker.record_failure(domain_key)
            raise
        except CrawlerError:
            # Сервер ответил (например, 404) — домен доступен, закрываем breaker.
            if breaker is not None:
                breaker.record_success(domain_key)
            raise
        except BaseException:
            if breaker is not None:
                breaker.release_probe(domain_key)
            raise
        if breaker is not None:
            breaker.record_success(domain_key)
        return html

    @staticmethod
    def _has_parse_data(result: dict[str, Any]) -> bool:
        return any(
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

    async def fetch_and_parse(self, url: str) -> dict[str, Any]:
        """Загрузить и распарсить URL с автоматическими повторами.

        Внутри RetryStrategy выполняются и загрузка, и парсинг: ошибки
        загрузки классифицируются в fetch_url, а сбой/пустой результат
        parse_html превращается в ParseError.
        """

        async def operation(target_url: str) -> dict[str, Any]:
            html = await self.fetch_url(target_url)
            try:
                result = await self.parser.parse_html(html, target_url)
            except CrawlerError:
                raise
            except Exception as exc:
                raise ParseError(
                    f"Ошибка парсинга {target_url}: "
                    f"{type(exc).__name__}: {exc}",
                    url=target_url,
                ) from exc
            if not isinstance(result, dict) or not self._has_parse_data(result):
                raise ParseError(
                    f"Не удалось извлечь данные: {target_url}", url=target_url
                )
            return result

        try:
            result = await self.retry_strategy.execute_with_retry(operation, url)
        except CrawlerError as exc:
            self.last_errors[url] = exc
            raise
        self.last_errors.pop(url, None)
        return result

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        """Параллельно загрузить URL с повторами; ошибки пропускаются."""
        if not urls:
            return {}

        async def load(url: str) -> str:
            try:
                html = await self.retry_strategy.execute_with_retry(
                    self.fetch_url, url
                )
            except CrawlerError as exc:
                self.last_errors[url] = exc
                return ""
            self.last_errors.pop(url, None)
            return html

        pages = await asyncio.gather(*(load(url) for url in urls))
        results = {url: html for url, html in zip(urls, pages) if html}
        logger.info(
            "Пакетная загрузка завершена: успешно %d из %d",
            len(results),
            len(urls),
        )
        return results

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
        """Обойти сайт с классификацией ошибок и автоматическими повторами."""
        self.last_errors.clear()
        self.retry_strategy.reset_stats()
        if self.circuit_breaker is not None:
            self.circuit_breaker.reset()
        results = await super().crawl(
            start_urls,
            max_pages=max_pages,
            same_domain_only=same_domain_only,
            include_patterns=include_patterns,
            exclude_patterns=exclude_patterns,
            max_depth=max_depth,
        )
        self._log_error_stats()
        return results

    @property
    def permanent_failed_urls(self) -> set[str]:
        """URL, для которых операция окончательно завершилась ошибкой."""
        return set(self.retry_strategy.permanent_failed_urls)

    def get_error_stats(self) -> dict[str, Any]:
        """Статистика ошибок: типы, повторы, задержки, permanent URL."""
        stats = self.retry_strategy.get_stats()
        stats["failed_urls"] = dict(self.failed_urls)
        stats["blocked_by_robots"] = len(self.blocked_urls)
        return stats

    def get_error_report(self) -> dict[str, Any]:
        """JSON-совместимый отчёт по ошибкам и попыткам для демонстрации."""
        return {
            "stats": self.get_error_stats(),
            "failed_urls": dict(self.failed_urls),
            "blocked_urls": sorted(self.blocked_urls),
            "error_log": self.retry_strategy.get_error_log(),
        }

    def _log_error_stats(self) -> None:
        stats = self.get_error_stats()
        logger.info(
            "Ошибки: по типам=%s | успешных повторов=%d | "
            "средняя задержка повтора=%.3f с | permanent URL=%d",
            stats["errors_by_type"],
            stats["successful_retries"],
            stats["average_retry_delay_seconds"],
            len(stats["permanent_failed_urls"]),
        )


__all__ = [
    "AsyncCrawler",
    "CircuitOpenError",
    "CircuitBreaker",
    "CrawlerError",
    "NetworkError",
    "ParseError",
    "PermanentError",
    "RetryStrategy",
    "TransientError",
    "classify_http_status",
    "parse_retry_after",
]
