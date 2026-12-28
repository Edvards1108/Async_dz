"""День 2 — парсинг HTML и извлечение структурированных данных.

Модуль добавляет HTMLParser и расширяет AsyncCrawler из Дня 1
методом fetch_and_parse.
"""

from __future__ import annotations

import asyncio
import logging
from typing import Any
from urllib.parse import urljoin, urlparse

from bs4 import BeautifulSoup

from crawler_day1 import (
    DEFAULT_CONNECT_TIMEOUT,
    DEFAULT_READ_TIMEOUT,
    AsyncCrawler as BaseAsyncCrawler,
)

logger = logging.getLogger(__name__)


class HTMLParser:
    """Извлечение структурированных данных из HTML-страницы."""

    def __init__(self, parser: str = "lxml") -> None:
        self.parser = parser

    async def parse_html(self, html: str, url: str) -> dict[str, Any]:
        """Разобрать HTML и вернуть словарь с извлечёнными данными.

        Пустой или некорректный HTML не приводит к исключению: возвращается
        словарь со значениями по умолчанию. Если падает отдельный этап
        извлечения, остальные поля всё равно заполняются.
        """
        return await asyncio.to_thread(self._parse_html_sync, html, url)

    def _parse_html_sync(self, html: str, url: str) -> dict[str, Any]:
        result = self._empty_result(url)
        if not isinstance(html, str) or not html.strip():
            logger.warning("Пустой HTML для %s — возвращаю пустые поля", url)
            return result

        soup = self._make_soup(html, url)
        if soup is None:
            return result

        extractors = (
            ("metadata", lambda: self.extract_metadata(soup)),
            ("text", lambda: self.extract_text(soup)),
            ("links", lambda: self.extract_links(soup, url)),
            ("images", lambda: self.extract_images(soup, url)),
            ("headings", lambda: self.extract_headings(soup)),
            ("tables", lambda: self.extract_tables(soup)),
            ("lists", lambda: self.extract_lists(soup)),
        )
        for field, extractor in extractors:
            try:
                result[field] = extractor()
            except Exception as exc:
                logger.warning(
                    "Ошибка извлечения поля %s для %s: %s — %s",
                    field,
                    url,
                    type(exc).__name__,
                    exc,
                )

        metadata = result.get("metadata")
        if isinstance(metadata, dict):
            result["title"] = str(metadata.get("title") or "")
        return result

    def _make_soup(self, html: str, url: str) -> BeautifulSoup | None:
        """Создать BeautifulSoup; при ошибке основного парсера попробовать html.parser."""
        try:
            return BeautifulSoup(html, self.parser)
        except Exception as exc:
            logger.warning(
                "Не удалось разобрать HTML %s парсером %s: %s — %s",
                url,
                self.parser,
                type(exc).__name__,
                exc,
            )
            if self.parser == "html.parser":
                return None
            try:
                return BeautifulSoup(html, "html.parser")
            except Exception as fallback_exc:
                logger.warning(
                    "Не удалось разобрать HTML %s даже html.parser: %s — %s",
                    url,
                    type(fallback_exc).__name__,
                    fallback_exc,
                )
                return None

    @staticmethod
    def _empty_result(url: str) -> dict[str, Any]:
        """Заготовка результата с пустыми значениями для всех полей."""
        return {
            "url": url,
            "title": "",
            "text": "",
            "links": [],
            "metadata": {"title": "", "description": "", "keywords": []},
            "images": [],
            "headings": [],
            "tables": [],
            "lists": [],
        }

    def extract_links(
        self,
        soup: BeautifulSoup,
        base_url: str,
        *,
        include_external: bool = True,
    ) -> list[str]:
        """Вернуть уникальные абсолютные http(s)-ссылки из ``<a href>``.

        Относительные ссылки разрешаются относительно ``base_url``.
        Невалидные и не-веб ссылки (``mailto:``, ``javascript:`` и т.п.)
        пропускаются. При ``include_external=False`` остаются только ссылки
        того же хоста, что и ``base_url``.
        """
        base_host = urlparse(base_url).netloc.lower()
        links: list[str] = []
        seen: set[str] = set()

        for tag in soup.find_all("a", href=True):
            absolute = self._resolve_url(str(tag.get("href", "")), base_url)
            if absolute is None:
                continue
            if not include_external and urlparse(absolute).netloc.lower() != base_host:
                continue
            if absolute not in seen:
                seen.add(absolute)
                links.append(absolute)
        return links

    def extract_text(self, soup: BeautifulSoup, selector: str | None = None) -> str:
        """Извлечь видимый текст страницы или элементов по CSS-селектору."""
        if selector:
            nodes = soup.select(selector)
            parts = [self._visible_text(node) for node in nodes]
            return " ".join(part for part in parts if part)

        root = soup.body if soup.body is not None else soup
        return self._visible_text(root)

    @staticmethod
    def _visible_text(node: Any) -> str:
        """Текст узла без содержимого script/style/noscript."""
        chunks: list[str] = []
        for string in node.find_all(string=True):
            parent = string.parent
            if getattr(parent, "name", None) in {"script", "style", "noscript"}:
                continue
            text = " ".join(str(string).split())
            if text:
                chunks.append(text)
        return " ".join(chunks)

    def extract_metadata(self, soup: BeautifulSoup) -> dict[str, Any]:
        """Вернуть title, description и keywords из мета-тегов.

        ``keywords`` — список слов через запятую; отсутствующие значения
        заменяются пустыми строками или пустым списком.
        """
        title = soup.title.get_text(" ", strip=True) if soup.title else ""
        description = self._meta_content(soup, "description")
        keywords_raw = self._meta_content(soup, "keywords")
        keywords = [word.strip() for word in keywords_raw.split(",") if word.strip()]
        return {"title": title, "description": description, "keywords": keywords}

    @staticmethod
    def _meta_content(soup: BeautifulSoup, name: str) -> str:
        for meta in soup.find_all("meta"):
            meta_name = meta.get("name")
            if isinstance(meta_name, str) and meta_name.strip().lower() == name:
                content = meta.get("content")
                return content.strip() if isinstance(content, str) else ""
        return ""

    def extract_images(self, soup: BeautifulSoup, base_url: str) -> list[dict[str, str]]:
        """Вернуть изображения: абсолютный ``src`` и ``alt`` (пустой, если нет)."""
        images: list[dict[str, str]] = []
        for img in soup.find_all("img"):
            src = img.get("src")
            if not isinstance(src, str):
                continue
            absolute = self._resolve_url(src, base_url)
            if absolute is None:
                continue
            alt = img.get("alt")
            images.append(
                {
                    "src": absolute,
                    "alt": alt.strip() if isinstance(alt, str) else "",
                }
            )
        return images

    def extract_headings(self, soup: BeautifulSoup) -> list[dict[str, Any]]:
        """Вернуть все заголовки h1, h2, h3 в виде словарей level/text."""
        return [
            {"level": int(tag.name[1]), "text": tag.get_text(" ", strip=True)}
            for tag in soup.find_all(["h1", "h2", "h3"])
        ]

    def extract_tables(self, soup: BeautifulSoup) -> list[list[list[str]]]:
        """Вернуть таблицы: список таблиц → строк → текстов ячеек."""
        tables: list[list[list[str]]] = []
        for table in soup.find_all("table"):
            rows: list[list[str]] = []
            for row in table.find_all("tr"):
                cells = [
                    cell.get_text(" ", strip=True)
                    for cell in row.find_all(["th", "td"], recursive=False)
                ]
                if cells:
                    rows.append(cells)
            tables.append(rows)
        return tables

    def extract_lists(self, soup: BeautifulSoup) -> list[dict[str, Any]]:
        """Вернуть все ul/ol: тег списка и тексты его пунктов."""
        lists: list[dict[str, Any]] = []
        for tag in soup.find_all(["ul", "ol"]):
            items = [
                item.get_text(" ", strip=True)
                for item in tag.find_all("li", recursive=False)
            ]
            lists.append({"tag": tag.name, "items": items})
        return lists

    @staticmethod
    def _resolve_url(href: str, base_url: str) -> str | None:
        """Сделать ссылку абсолютной и проверить, что это http(s)-URL."""
        href = href.strip()
        if not href:
            return None

        absolute = urljoin(base_url, href)
        parsed = urlparse(absolute)
        if parsed.scheme not in ("http", "https") or not parsed.netloc:
            return None
        return absolute


class AsyncCrawler(BaseAsyncCrawler):
    """AsyncCrawler Дня 1, дополненный методом ``fetch_and_parse``."""

    def __init__(
        self,
        max_concurrent: int = 10,
        *,
        connect_timeout: float = DEFAULT_CONNECT_TIMEOUT,
        read_timeout: float = DEFAULT_READ_TIMEOUT,
        parser: HTMLParser | None = None,
    ) -> None:
        super().__init__(
            max_concurrent=max_concurrent,
            connect_timeout=connect_timeout,
            read_timeout=read_timeout,
        )
        self.parser = parser if parser is not None else HTMLParser()

    async def fetch_and_parse(self, url: str) -> dict[str, Any]:
        """Загрузить страницу и вернуть структурированный результат парсинга.

        При ошибке загрузки возвращается словарь с пустыми полями
        (подробности ошибки уже записаны в лог в fetch_url).
        """
        html = await self.fetch_url(url)
        return await self.parser.parse_html(html, url)


__all__ = ["AsyncCrawler", "HTMLParser"]
