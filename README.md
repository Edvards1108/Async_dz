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
- День 3 — управление конкурентностью, очередями и обходом сайта:
  - `CrawlerQueue`: приоритетная очередь URL, глубина, статусы и статистика;
  - `SemaphoreManager`: общий лимит и лимит на домен, отслеживание активных задач;
  - `AsyncCrawler.crawl(...)`: обход по очереди с `max_depth`, `max_pages` и фильтрами URL;
  - `visited_urls`, `failed_urls`, `processed_urls`, `url_depths`;
  - прогресс в лог и сохранение результатов в JSON.
- День 4 — rate limiting и правила вежливости:
  - `RateLimiter`: лимит запросов в секунду по доменам или глобально;
  - `RobotsParser`: загрузка, разбор и кэширование `robots.txt`, `Disallow`, `Allow`, `Crawl-delay`;
  - `min_delay`, `jitter`, экспоненциальный backoff и настраиваемый User-Agent;
  - мониторинг скорости, средней задержки и заблокированных robots.txt URL.

## Структура проекта

```text
Async_dz/
├── README.md
├── requirements.txt
├── docs/
│   └── algorithm.md
├── data/
│   └── day3_results.json
├── src/
│   ├── main.py
│   ├── utils.py
│   ├── models.py
│   ├── crawler_day1.py
│   ├── crawler_day2.py
│   ├── crawler_day3.py
│   └── crawler_day4.py
└── tests/
    └── test_main.py
```

- `src/crawler_day1.py` — День 1: класс `AsyncCrawler`.
- `src/crawler_day2.py` — День 2: `HTMLParser` и расширенный `AsyncCrawler` с `fetch_and_parse`.
- `src/crawler_day3.py` — День 3: `CrawlerQueue`, `SemaphoreManager` и расширенный `AsyncCrawler` с `crawl`.
- `src/crawler_day4.py` — День 4: `RateLimiter`, `RobotsParser` и `AsyncCrawler` с robots.txt и задержками.
- `src/main.py` — демонстрации Дней 1–4.
- `src/utils.py` — настройка логирования.
- `src/models.py` — общие модели данных (пока не используется).
- `tests/test_main.py` — тесты Дней 1–4.
- `docs/algorithm.md` — описание архитектуры и алгоритма.
- `data/day3_results.json` — результат запуска `demo_day3()`.
- Следующие дни будут добавляться файлами `src/crawler_day5.py`, ... и импортировать предыдущие.

## Запуск и проверка

Из корня репозитория:

```bash
python -m pip install -r requirements.txt
python -B src/main.py
```

`python -B src/main.py` запускает `demo_day1()`, `demo_day2()`, `demo_day3()` и
`demo_day4()`: загрузку, парсинг, обход локального сайта, robots.txt, rate
limiting, задержки и статистику.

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

### День 3. Конкурентность, очередь и обход сайта
Файл: `src/crawler_day3.py`

`CrawlerQueue`:

- `add_url(url, priority=0, depth=0) -> bool` — добавить URL; меньшее значение `priority` обрабатывается раньше, при равенстве — порядок добавления; повторный URL возвращает `False`.
- `async get_next() -> str | None` — достать следующий URL или `None`, если очередь пуста.
- `mark_processed(url)`, `mark_failed(url, error)` — отметить результат обработки.
- `get_stats() -> dict` — `total`, `queued`, `in_progress`, `processed`, `failed`.
- `pending` — количество URL в очереди; `depths` — глубина каждого URL.

`SemaphoreManager(max_concurrent=10, per_domain_limit=5)`:

- `async with manager.limit(url)` — общий лимит и лимит на один домен (`netloc`);
- `active_tasks` / `max_active_tasks` — текущее и максимальное число активных задач;
- `get_stats() -> dict`.

Расширение `AsyncCrawler`:

- `AsyncCrawler(max_concurrent=10, *, max_depth=2, per_domain_limit=5, ...)`.
- `async crawl(start_urls, max_pages=100, *, same_domain_only=False, include_patterns=None, exclude_patterns=None, max_depth=None) -> dict[str, dict]` — обход через очередь; возвращает `processed_urls`.
- `max_pages` считает URL, взятые в обработку (успешные и неудачные); `max_depth`: стартовые URL — глубина 0.
- `include_patterns` / `exclude_patterns` — regex по полному URL; фильтры применяются к найденным ссылкам, стартовые URL обрабатываются всегда.
- `same_domain_only` — оставлять ссылки только на домены стартовых URL.
- Состояние: `visited_urls` (URL, взятые в обработку), `failed_urls` (`url → текст ошибки`), `processed_urls` (`url → результат парсинга`), `url_depths`.
- Найденные ссылки добавляются с `priority = depth` — сначала более близкие к старту.
- Прогресс после каждой пачки: `обработано`, `в очереди`, `ошибок`, `скорость, стр/с`.
- `demo_day3()` поднимает локальный сайт на `aiohttp.web`, обходит его с `max_depth=2`, `same_domain_only=True`, `exclude_patterns=[r"/private$"]` и сохраняет результат в `data/day3_results.json`.

### День 4. Rate Limiting и robots.txt
Файл: `src/crawler_day4.py`

`RateLimiter(requests_per_second=1.0, per_domain=True, *, min_delay=0.0, jitter=0.0)`:

- `async acquire(domain=None, *, crawl_delay=0.0)` — дождаться разрешения на запрос; при `per_domain=True` лимит свой у каждого домена, при `per_domain=False` — общий;
- интервал между стартами: `max(1 / requests_per_second, min_delay, crawl_delay) + random(0, jitter)`;
- `get_stats()` — `requests`, `current_rps`, `avg_delay_seconds`, `total_wait_seconds`; `reset()`.

`RobotsParser(fetch_func=None, *, user_agent=...)`:

- `async fetch_robots(base_url) -> dict`: загружает `/robots.txt`, парсит `Disallow`/`Allow`, `Sitemap` и `Crawl-delay`; результат кэшируется по домену;
- `can_fetch(url, user_agent="*") -> bool` — проверка по закэшированным правилам;
- `get_crawl_delay(user_agent="*", base_url=None) -> float` — `Crawl-delay` для домена (поддерживаются дробные значения; без `base_url` берётся последний загруженный домен).

Расширение `AsyncCrawler`:

- параметры: `requests_per_second=1.0`, `per_domain=True`, `respect_robots=False`, `min_delay=0.0`, `jitter=0.0`, `user_agent=USER_AGENT`, `user_agents=None`, `max_retries=2`, `backoff_base=0.5`;
- `fetch_url(url)` перед запросом проверяет robots.txt (если `respect_robots=True`), применяет rate limiter и `Crawl-delay`, при ошибке повторяет запрос с задержкой `backoff_base * 2**attempt`;
- ротация User-Agent: если задан `user_agents`, значения перебираются по кругу; `user_agent`/`user_agents` реально отправляются в заголовке `User-Agent`;
- `blocked_urls` — URL, запрещённые robots.txt; они не запрашиваются, логируются и получают `failed_urls[url] = "заблокировано robots.txt"`;
- `get_speed_stats()` — `requests`, `current_rps`, `avg_delay_seconds`, `total_wait_seconds`, `blocked_by_robots`;
- `demo_day4()` обходит локальный сайт с `respect_robots=True`, `requests_per_second=2.0`, `min_delay=0.5`, `user_agent="MyBot/1.0"` и печатает статистику и заблокированные URL.

## Примечания

- `requirements.txt` содержит `aiohttp`, `aiofiles` (по заданию), `beautifulsoup4`, `lxml` (парсинг, День 2), `certifi` (CA-сертификаты для HTTPS) и `pytest` (запуск тестов).
- `docs/algorithm.md` описывает архитектуру и алгоритм по дням.
- День 3 не добавляет новых зависимостей; `data/day3_results.json` создаётся при запуске `demo_day3()`.
- День 4 не добавляет новых зависимостей: используются `urllib.robotparser`, `random`, `time` и уже установленный `aiohttp`.
