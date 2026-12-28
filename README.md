# Async_dz

Учебный проект: асинхронный веб-краулер на Python (`asyncio`, `aiohttp`, `BeautifulSoup`).
Разработка идёт по дням: каждый следующий день дополняет и усложняет предыдущий.

## Возможности на текущий момент

- День 1 — базовый асинхронный HTTP-клиент:
  - параллельная загрузка URL с ограничением конкурентности (`asyncio.Semaphore`);
  - одна `aiohttp.ClientSession` и пул соединений (`aiohttp.TCPConnector`);
  - таймауты соединения и чтения (`connect`, `sock_read`);
  - обработка ошибок `asyncio.TimeoutError`, `aiohttp.ClientResponseError`, `aiohttp.ClientError`;
  - логирование начала загрузки, успеха и ошибок с URL и типом ошибки;
  - демонстрация и тесты.
- День 2 — парсинг HTML и извлечение данных:
  - класс `HTMLParser`: ссылки, текст, метаданные, изображения, заголовки, таблицы, списки;
  - относительные ссылки → абсолютные, проверка URL, опциональный фильтр внешних ссылок;
  - `AsyncCrawler.fetch_and_parse(url)` — загрузка и парсинг одним вызовом;
  - обработка битого/пустого HTML и частичные результаты при ошибках;
  - демонстрация и тесты.

## Структура проекта

```text
Async_dz/
├── README.md
├── requirements.txt
├── docs/
│   └── algorithm.md
├── src/
│   ├── main.py
│   ├── utils.py
│   ├── models.py
│   ├── crawler_day1.py
│   └── crawler_day2.py
└── tests/
    └── test_main.py
```

- `src/crawler_day1.py` — День 1: класс `AsyncCrawler`.
- `src/crawler_day2.py` — День 2: `HTMLParser` и расширенный `AsyncCrawler` с `fetch_and_parse`.
- `src/main.py` — демонстрации Дней 1–2.
- `src/utils.py` — настройка логирования.
- `src/models.py` — общие модели данных (пока не используется).
- `tests/test_main.py` — тесты Дней 1–2.
- `docs/algorithm.md` — описание архитектуры и алгоритма.
- Следующие дни будут добавляться файлами `src/crawler_day3.py`, ... и импортировать предыдущие.

## Запуск и проверка

Из корня репозитория:

```bash
python -m pip install -r requirements.txt
python -B src/main.py
```

`python -B src/main.py` запускает `demo_day1()` и `demo_day2()`: загрузку,
парсинг страниц и вывод статистики.

Тесты:

```bash
python -B tests/test_main.py
# или
python -m pytest -q
```

Флаг `-B` не создаёт `.pyc`-файлы.

## Описание классов

### День 1. Базовый асинхронный HTTP-клиент
Файл: `src/crawler_day1.py`

- `AsyncCrawler(max_concurrent=10, *, connect_timeout=5.0, read_timeout=10.0)` — асинхронный HTTP-клиент с ограничением числа одновременных запросов.
- `async fetch_url(url) -> str` — загрузить страницу и вернуть её HTML. При ошибке пишет в лог URL и тип ошибки и возвращает `""`.
- `async fetch_urls(urls) -> dict[str, str]` — параллельно загрузить список URL; возвращает только успешно загруженные страницы.
- `async close()` — закрыть сессию; класс также поддерживает `async with`.

Как устроено:

- семафор `asyncio.Semaphore(max_concurrent)` ограничивает конкурентность;
- `aiohttp.ClientSession` создаётся лениво и переиспользуется; `TCPConnector(limit=max_concurrent)` образует пул соединений;
- таймауты: `connect` — установка соединения, `sock_read` — чтение ответа;
- ошибки: `asyncio.TimeoutError` (включая `aiohttp.ServerTimeoutError`), `aiohttp.ClientResponseError` (4xx/5xx), `aiohttp.ClientError` (сеть);
- логируются начало загрузки, успешное завершение (HTTP-статус и размер) и ошибки.

### День 2. Парсинг HTML и извлечение данных
Файл: `src/crawler_day2.py`

`HTMLParser`:

- `async parse_html(html, url) -> dict` — разобрать HTML и вернуть словарь с полями `url`, `title`, `text`, `links`, `metadata`, а также `images`, `headings`, `tables`, `lists`.
- `extract_links(soup, base_url, *, include_external=True) -> list[str]` — уникальные абсолютные http(s)-ссылки; относительные разрешаются через `urljoin`, невалидные и `mailto:`/`javascript:` пропускаются; при `include_external=False` остаются только ссылки того же хоста.
- `extract_text(soup, selector=None) -> str` — видимый текст `<body>` без `script/style/noscript`; при передаче CSS-селектора — текст только выбранных элементов.
- `extract_metadata(soup) -> dict` — `title`, `description`, `keywords` (список слов).
- `extract_images(soup, base_url) -> list[dict]` — `{"src": абсолютный URL, "alt": ...}`.
- `extract_headings(soup) -> list[dict]` — `{"level": 1..3, "text": ...}` для h1–h3.
- `extract_tables(soup) -> list[list[list[str]]]` — таблицы → строки → ячейки.
- `extract_lists(soup) -> list[dict]` — `{"tag": "ul"|"ol", "items": [...]}`.

Расширение `AsyncCrawler`:

- `class AsyncCrawler(BaseAsyncCrawler)` в `crawler_day2.py` импортирует `AsyncCrawler` Дня 1.
- `async fetch_and_parse(url) -> dict` — вызывает `fetch_url(url)`, затем `parser.parse_html(html, url)`.
- Наследуются сессия, семафор, таймауты и `close()`; при ошибке загрузки возвращается структура с пустыми полями и исходным `url`.

Устойчивость к ошибкам:

- `lxml` при ошибке парсинга заменяется fallback-парсером `html.parser`;
- каждый этап извлечения обёрнут в отдельный `try/except`: ошибка одного поля логируется, остальные результаты сохраняются;
- пустой/некорректный HTML не приводит к исключению.

## Примечания

- `requirements.txt` содержит `aiohttp`, `aiofiles` (по заданию), `beautifulsoup4`, `lxml` (парсинг, День 2), `certifi` (CA-сертификаты для HTTPS) и `pytest` (запуск тестов).
- `docs/algorithm.md` описывает архитектуру и алгоритм по дням.
