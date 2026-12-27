"""День 1 — базовый асинхронный HTTP-клиент.

Класс AsyncCrawler загружает веб-страницы через aiohttp: ограничивает
число одновременных запросов, использует пул соединений, таймауты,
обработку ошибок и логирование.
"""

from __future__ import annotations

import asyncio
import logging
import ssl

import aiohttp
import certifi

logger = logging.getLogger(__name__)

DEFAULT_CONNECT_TIMEOUT = 5.0
DEFAULT_READ_TIMEOUT = 10.0
USER_AGENT = "AsyncCrawler/1.0"


class AsyncCrawler:
    """Асинхронный HTTP-клиент с ограничением числа одновременных запросов.

    Для всех запросов используется одна сессия aiohttp: её TCP-коннектор
    переиспользует соединения (connection pooling), а семафор не позволяет
    одновременно выполнять больше ``max_concurrent`` запросов.
    """

    def __init__(
        self,
        max_concurrent: int = 10,
        *,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        read_timeout: float = DEFAULT_READ_TIMEOUT,
    ) -> None:
        if max_concurrent < 1:
            raise ValueError("max_concurrent должно быть больше нуля")
        if connect_timeout <= 0 or read_timeout <= 0:
            raise ValueError("таймауты должны быть больше нуля")

        self.max_concurrent = max_concurrent
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._timeout = aiohttp.ClientTimeout(
            connect=connect_timeout,
            sock_read=read_timeout,  # в aiohttp это таймаут чтения (read)
        )
        self._session: aiohttp.ClientSession | None = None

    @property
    def session(self) -> aiohttp.ClientSession:
        """Вернуть сессию, создав её при первом обращении."""
        if self._session is None or self._session.closed:
            # CA-бандл certifi: системные сертификаты на Windows могут быть неполными.
            ssl_context = ssl.create_default_context(cafile=certifi.where())
            connector = aiohttp.TCPConnector(
                limit=self.max_concurrent,
                ssl=ssl_context,
            )
            self._session = aiohttp.ClientSession(
                connector=connector,
                timeout=self._timeout,
                headers={"User-Agent": USER_AGENT},
            )
        return self._session

    async def fetch_url(self, url: str) -> str:
        """Загрузить страницу по URL и вернуть её HTML.

        При ошибке метод логирует URL и тип ошибки и возвращает пустую
        строку, чтобы одна неудачная загрузка не прерывала остальные.
        """
        logger.info("Загрузка начата: %s", url)
        try:
            async with self._semaphore:
                async with self.session.get(url) as response:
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

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        """Параллельно загрузить URL и вернуть HTML только успешных страниц."""
        if not urls:
            return {}

        pages = await asyncio.gather(*(self.fetch_url(url) for url in urls))
        results = {url: html for url, html in zip(urls, pages) if html}
        logger.info(
            "Пакетная загрузка завершена: успешно %d из %d",
            len(results),
            len(urls),
        )
        return results

    async def close(self) -> None:
        """Закрыть HTTP-сессию и освободить соединения."""
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def __aenter__(self) -> AsyncCrawler:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()
