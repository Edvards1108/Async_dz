# Архитектура проекта

## Общая идея

Учебный асинхронный веб-краулер на Python (`asyncio`, `aiohttp`).
Разработка идёт по дням: каждый следующий день дополняет и расширяет
предыдущий.

## Структура по дням

- День 1 (`src/crawler_day1.py`) — базовый асинхронный HTTP-клиент `AsyncCrawler`.
- День 2 (`src/crawler_day2.py`) — `HTMLParser` и расширенный `AsyncCrawler` с `fetch_and_parse`.
- День 3 (`src/crawler_day3.py`) — `CrawlerQueue`, `SemaphoreManager` и обход сайта через `AsyncCrawler.crawl`.
- День 4 (`src/crawler_day4.py`) — `RateLimiter`, `RobotsParser`, rate limiting, robots.txt, задержки и backoff.
- День 5 (`src/crawler_day5.py`) — классификация ошибок, `RetryStrategy`, повторы, backoff и `CircuitBreaker`.
- Следующие дни (`src/crawler_day6.py`, ...) импортируют и расширяют предыдущие.
- `src/main.py` — общая точка запуска демонстраций.
- `tests/test_main.py` — тесты по дням.
- `src/utils.py`, `src/models.py` — общие утилиты и модели данных.

## День 1 — базовый асинхронный HTTP-клиент

### Компоненты

- `AsyncCrawler` — HTTP-клиент с ограничением числа одновременных запросов.
- `aiohttp.ClientSession` — одна сессия на все запросы; создаётся лениво.
- `aiohttp.TCPConnector(limit=max_concurrent)` — пул соединений.
- `asyncio.Semaphore(max_concurrent)` — ограничение конкурентности.
- `aiohttp.ClientTimeout(connect=5, sock_read=10)` — таймауты соединения и чтения.

### Алгоритм

1. `fetch_url(url)` пишет в лог начало загрузки и захватывает семафор.
2. Внутри семафора выполняется GET-запрос с настроенными таймаутами.
3. После ответа вызывается `response.raise_for_status()`: ошибки 4xx/5xx
   становятся `ClientResponseError`.
4. При успехе метод логирует URL, HTTP-статус и размер HTML, затем возвращает HTML.
5. `fetch_urls(urls)` запускает `fetch_url` для всех URL через `asyncio.gather`;
   конкурентность ограничена семафором. Возвращается словарь `{url: html}`
   только для успешно загруженных страниц.
6. `close()` закрывает сессию и освобождает соединения. Класс также
   поддерживает `async with`.

### Обработка ошибок

При ошибке метод `fetch_url` пишет в лог URL и тип ошибки и возвращает пустую
строку, поэтому одна неудачная загрузка не прерывает остальные:

- `asyncio.TimeoutError` (включая `aiohttp.ServerTimeoutError`) — таймаут;
- `aiohttp.ClientResponseError` — HTTP-ошибка (404, 500 и т.п.);
- `aiohttp.ClientError` — сетевая ошибка.

### Демонстрация

`python -B src/main.py` загружает 8 URL параллельно (`max_concurrent=5`),
выводит статус каждого запроса и общее время, затем загружает те же URL
последовательно и показывает выигрыш по времени.

### Тестирование

`tests/test_main.py` использует локальный тестовый сервер `aiohttp`:
успешная загрузка, 404, таймаут, сетевая ошибка, пропуск неудачных URL
в `fetch_urls` и сравнение последовательной и параллельной загрузки.

## День 2 — парсинг HTML и извлечение данных

### Компоненты

- `HTMLParser` — разбор HTML через BeautifulSoup (`lxml`) и извлечение
  ссылок, текста, метаданных, изображений, заголовков, таблиц и списков.
- `AsyncCrawler` (`crawler_day2`) — наследник `AsyncCrawler` Дня 1;
  добавляет метод `fetch_and_parse(url)`.

### Формат результата parse_html и fetch_and_parse

- `url` — исходный URL;
- `title` — заголовок страницы;
- `text` — видимый текст (`<body>` без `script/style/noscript`);
- `links` — уникальные абсолютные http(s)-ссылки;
- `metadata` — словарь `title`, `description`, `keywords` (список);
- `images` — `[{"src": ..., "alt": ...}]` с абсолютным `src`;
- `headings` — `[{"level": 1..3, "text": ...}]`;
- `tables` — список таблиц → строк → текстов ячеек;
- `lists` — `[{"tag": "ul"|"ol", "items": [...]}]`.

### Алгоритм

1. `parse_html(html, url)` выполняет разбор в отдельном потоке
   (`asyncio.to_thread`), чтобы не блокировать event loop.
2. BeautifulSoup вызывается с `lxml`; при ошибке — fallback на `html.parser`
   с предупреждением в лог.
3. Ссылки разрешаются через `urljoin(base_url, href)`, затем проверяются схема
   `http`/`https` и `netloc`. `mailto:`, `javascript:` и пустые ссылки
   пропускаются, дубликаты удаляются; при `include_external=False` остаются
   только ссылки того же хоста.
4. Каждый извлекатель (метаданные, текст, ссылки, изображения, заголовки,
   таблицы, списки) вызывается отдельно: ошибка одного логируется, остальные
   поля сохраняются.
5. Пустой или некорректный HTML возвращает структуру со значениями
   по умолчанию.
6. `fetch_and_parse(url)` наследует загрузку из Дня 1:
   `fetch_url(url)` → `parser.parse_html(html, url)`. При ошибке загрузки
   возвращается пустая структура с исходным `url`.

### Тестирование

Тесты Дня 2: валидный HTML, битый и пустой HTML, ссылки и относительные URL,
фильтр внешних ссылок, `extract_text` с selector, метаданные, изображения,
заголовки, таблицы, списки, `fetch_and_parse` (успех и ошибка загрузки),
частичный результат при ошибке извлекателя.

## День 3 — управление конкурентностью и очередью

### Компоненты

- `CrawlerQueue` — приоритетная очередь URL на `heapq` с хранением глубины
  и статусов (`queued`, `in_progress`, `processed`, `failed`).
  Меньшее значение `priority` обрабатывается раньше; при равном приоритете
  сохраняется порядок добавления. Повторный URL не добавляется.
- `SemaphoreManager` — общий семафор `max_concurrent` и семафор на домен
  (`netloc`) с лимитом `per_domain_limit`; учитывает `active_tasks` и
  `max_active_tasks`.
- `AsyncCrawler` (`crawler_day3`) — наследник `AsyncCrawler` Дня 2;
  добавляет `crawl(start_urls, max_pages=100, ...)`.

### Состояние обхода

- `visited_urls` — URL, взятые в обработку (успешные и неудачные);
- `failed_urls` — `url → текст ошибки`;
- `processed_urls` — `url → результат parse_html`; он же возвращается из `crawl`;
- `url_depths` — глубина каждого обнаруженного URL (старт — 0);
- `_seen_urls` — все URL, поставленные в очередь, для защиты от дублей.

### Алгоритм

1. `crawl` нормализует стартовые URL (`http/https`, без фрагмента), кладёт их
   в очередь с `priority=0`, `depth=0` и сбрасывает состояние предыдущего
   запуска.
2. Планировщик держит не больше `max_concurrent` активных задач.
   Перед загрузкой задача проходит `async with semaphore_manager.limit(url)`:
   сначала доменный семафор, затем глобальный.
3. Задача вызывает `fetch_and_parse(url)`. Если результат пустой (ошибка
   загрузки/парсинга), URL попадает в `failed_urls`, очередь получает
   `mark_failed`; остальные URL продолжают обрабатываться.
4. При успехе результат сохраняется в `processed_urls`, очередь получает
   `mark_processed`. Если `depth + 1 <= max_depth`, ссылки из `links`
   нормализуются, проверяются на дубли и проходят фильтры:
   - `same_domain_only` — `netloc` должен входить в домены стартовых URL;
   - `include_patterns` — regex должен найтись хотя бы один раз;
   - `exclude_patterns` — ни один regex не должен найтись.
   Новые URL добавляются с `priority = depth` (сначала ближние к старту).
5. `max_pages` ограничивает число URL, взятых в обработку (включая
   неудачные). Планировщик останавливается, когда активных задач нет и
   нельзя взять новые URL.
6. После каждой пачки задач в лог пишется строка прогресса:
   `обработано`, `в очереди`, `ошибок`, `скорость` (стр./с); в конце —
   итоговая строка. `demo_day3()` обходит локальный сайт на `aiohttp.web`
   с `max_depth=2`, `same_domain_only=True`, `exclude_patterns=[r"/private$"]`
   и сохраняет `processed_urls` в `data/day3_results.json`.

### Тестирование

Тесты Дня 3: приоритеты и статистика очереди, доменный/глобальный лимиты
семафоров, ограничение глубины (1 и 2), фильтры, отсутствие повторных
запросов и дублей, `max_pages`, частичные результаты и прогресс в логе.

## День 4 — Rate Limiting и robots.txt

### Компоненты

- `RateLimiter` — ограничение частоты запросов. При `per_domain=True` у
  каждого домена свой лимит, при `per_domain=False` — общий. Интервал между
  стартами запросов: `max(1 / requests_per_second, min_delay, crawl_delay)`
  плюс случайный `jitter`. Расписание хранится по домену (или общему ключу),
  ожидание идёт через `asyncio.sleep`; несколько ожидающих задач получают
  разные слоты.
- `RobotsParser` — загружает `/robots.txt` для домена, разбирает правила
  через `urllib.robotparser.RobotFileParser` и кэширует их. Дробные
  `Crawl-delay` дополнительно разбираются вручную. Поддерживает
  `Disallow`/`Allow` для конкретного `User-agent` и `*`, `Sitemap`.
- `AsyncCrawler` (`crawler_day4`) — наследник `AsyncCrawler` Дня 3. Добавляет
  `RateLimiter`, `RobotsParser`, настраиваемый `User-Agent` и ротацию,
  `min_delay`, `jitter`, экспоненциальный backoff и счётчики скорости.

### Состояние и статистика

- `blocked_urls` — URL, запрещённые robots.txt; они не запрашиваются и
  логируются через warning, а в `failed_urls` получают причину
  `"заблокировано robots.txt"`;
- `get_speed_stats()` — `requests`, `current_rps`, `avg_delay_seconds`,
  `total_wait_seconds`, `blocked_by_robots`;
- `rate_limiter.get_stats()` считает запросы и интервалы между их стартами;
  `current_rps` — по последним 20 запросам.

### Алгоритм

1. `fetch_url(url)` выбирает User-Agent (из `user_agents` по кругу или
   `user_agent`). Если `respect_robots=True`, загружает/берёт из кэша
   `robots.txt` для домена и проверяет `can_fetch(url, user_agent)`.
   Запрещённый URL логируется, добавляется в `blocked_urls` и не запрашивается.
2. Для разрешённого URL вычисляется `Crawl-delay` для текущего User-Agent.
   Перед каждой попыткой вызывается `rate_limiter.acquire(domain,
   crawl_delay=...)`; тем самым учитываются `requests_per_second`,
   `min_delay` и `Crawl-delay`.
3. Запрос выполняется с заголовком `User-Agent` выбранного агента. Ошибки
   (`TimeoutError`, `ClientResponseError`, `ClientError`) логируются.
4. При неудаче и наличии попыток выполняется `await asyncio.sleep(backoff_delay(attempt))`,
   где задержка равна `backoff_base * 2**attempt`, затем запрос повторяется
   (снова через `rate_limiter.acquire`).
5. `crawl(...)` перед стартом сбрасывает `blocked_urls`, счётчики
   `RateLimiter` и перебирает User-Agent с начала. Дальше работает обход
   Дня 3; после него blocked URL получают понятную причину в `failed_urls`
   и записывается итоговая статистика скорости.
6. `demo_day4()` поднимает локальный сайт с `/robots.txt` (`Disallow:
   /private`, `Allow: /private/public`, `Crawl-delay: 0.2`), обходит его с
   `requests_per_second=2.0`, `min_delay=0.5`, `respect_robots=True` и
   печатает статистику и список заблокированных URL.

### Тестирование

Тесты Дня 4: лимит одного домена, независимость разных доменов и общий
лимит при `per_domain=False`, парсинг и кэш robots.txt, `Disallow`/`Allow`,
`Crawl-delay` и User-Agent-группы, блокировка URL без запроса и запись в
`blocked_urls`, `min_delay`, отправка и ротация `User-Agent`,
экспоненциальный backoff после HTTP 500.

## День 5 — классификация ошибок, повторы и backoff

### Компоненты

- `CrawlerError` — базовое исключение с полями `url`, `status`,
  `retry_after`. Наследники:
  - `TransientError` — таймауты, 408/425, 429, 500/502/503/504;
  - `PermanentError` — 401/403/404 и остальные 4xx;
  - `NetworkError` — DNS, connection refused, обрыв соединения;
  - `ParseError` — ошибка `parse_html` или пустой результат разбора;
  - `CircuitOpenError` — домен временно заблокирован `CircuitBreaker`.
- `classify_http_status(status, url, retry_after=None)` — статус → ошибка;
  `parse_retry_after(value)` — секунды или HTTP-date → секунды
  (нечисловые/бесконечные значения → `None`).
- `RetryStrategy` — вызывает корутинную функцию и повторяет вызовы при
  разрешённых ошибках. Параметры: `max_retries=3`, `backoff_factor=2.0`,
  `retry_on=None` (по умолчанию `[TransientError, NetworkError]`),
  `base_delay=1.0`, `max_retries_by_type`, `backoff_by_type`, `sleep_func`.
- `AsyncCrawler` Дня 5 — наследник `AsyncCrawler` Дня 4. `fetch_url` —
  одна классифицирующая попытка; повторы выполняет `retry_strategy` в
  `fetch_and_parse`, `fetch_urls` и `crawl`. Дополняет таймауты
  `total_timeout`, `timeout_multiplier`, а также опциональный `CircuitBreaker`.
- `CircuitBreaker(failure_threshold=3, recovery_timeout=30.0, clock=None)` —
  счётчик последовательных ошибок по домену и временная блокировка.

### RetryStrategy: алгоритм

1. Проверить `callable(coro)`; запомнить URL из первого строкового аргумента
   (или из `error.url`), чтобы писать его в лог и статистику.
2. Вызвать `await coro(*args, **kwargs)`; перед вызовом установить
   `ContextVar` с номером попытки (с нуля), после вызова — сбросить.
   Номер попытки нужен `fetch_url` для роста таймаутов.
3. При исключении: увеличить `errors_by_type[type(exc).__name__]`.
   - Если исключение не входит в `retry_on` (или это `CircuitOpenError`) —
     записать финальную ошибку, пополнить `permanent_failed_urls` (и
     `permanent_error_urls` для `PermanentError`, `circuit_open_urls` для
     `CircuitOpenError`) и пробросить исключение.
   - Иначе проверить лимиты: число уже сделанных повторов этого типа
     меньше `max_retries_by_type` для типа (или общего `max_retries`) и
     общее число повторов меньше `max_retries`. При исчерпании —
     `exhausted_urls` и проброс. Счётчик повторов ведётся отдельно для
     каждого типа ошибки; общий `max_retries` — верхний предел.
   - Иначе вычислить задержку: `base_delay * factor ** type_attempt`, где
     `type_attempt` — число уже сделанных повторов этого типа, а `factor` —
     `backoff_by_type` для типа или `backoff_factor`. Для ошибок с
     `retry_after` (429, 408/425, 500/503 и др.) итоговая задержка
     `max(delay, retry_after)`.
   - Записать попытку в `error_log`, залогировать тип/URL/попытку/задержку,
     `await sleep_func(delay)` и повторить. После сна увеличить
     `total_retries`, добавить задержку в `retry_delays`. Если сон отменён
     (`CancelledError`), запись получает `outcome="cancelled"`, а повтор не
     засчитывается.
4. При успехе удалить URL из списков окончательных ошибок; если были
   ошибки — увеличить `successful_retries` (число восстановленных
   операций) и вернуть результат. `max_retries` — число повторов после
   первой попытки, всего попыток не больше `max_retries + 1`.
5. `get_stats()` возвращает `total_attempts`, `total_retries`,
   `total_errors`, `errors_by_type`, `successful_retries`,
   `average_retry_delay_seconds` (среднее по запланированным задержкам
   повторов), `retry_delays_seconds`, `permanent_failed_urls`,
   `permanent_error_urls`, `exhausted_urls`, `circuit_open_urls`.

### Интеграция с AsyncCrawler

1. В `AsyncCrawler` Дня 5 конструктор создаёт `retry_strategy` (переданный
   или `RetryStrategy()`), отключает встроенный retry Дня 4
   (`max_retries=0`), хранит `last_errors` и опциональный `circuit_breaker`.
2. `fetch_url(url)` выбирает User-Agent, проверяет robots.txt (при
   `respect_robots=True`, запрещённый URL → `PermanentError` без запроса),
   берёт `Crawl-delay`, вызывает `rate_limiter.acquire`, затем
   `_request_classified` с `aiohttp.ClientTimeout`, построенным из
   `get_timeout_for_attempt(_current_attempt.get())`.
3. `_request_classified`: статус ≥ 400 → `classify_http_status`
   (`Retry-After` читается для 429, 408/425 и 5xx); `TimeoutError` →
   `TransientError`; `aiohttp.ClientError` → `NetworkError`; пустой HTML →
   `ParseError`. Порядок `except` важен: `TimeoutError` проверяется до
   `ClientError`.
4. `fetch_and_parse(url)` оборачивает «fetch + parse» в
   `retry_strategy.execute_with_retry`; сбой `parse_html` или пустой
   результат → `ParseError`. `fetch_urls` повторяет каждый URL и пропускает
   окончательно неудачные; `crawl` сбрасывает статистику и работает через
   `fetch_and_parse`, не прерываясь на ошибках отдельных URL. Не оборачивайте
   `fetch_and_parse`/`crawl` во внешний `execute_with_retry` — повторы
   вложатся.
5. `get_timeout_for_attempt(n)`: `connect`, `sock_read`, `total` умножаются
   на `timeout_multiplier ** n` (по умолчанию 1.5), поэтому повторы получают
   больше времени. В `total_timeout=None` общий таймаут отключается.
6. Таймауты попытки передаются в `session.get(timeout=...)`; номер попытки
   доступен в `fetch_url` через `ContextVar`, поэтому растёт и при внешнем
   вызове `retry_strategy.execute_with_retry(crawler.fetch_url, url)`.
7. `CircuitBreaker`: перед запросом `allow_request(domain)`. После порога
   последовательных `TransientError`/`NetworkError` домен открывается на
   `recovery_timeout`; по истечении — half-open, разрешается одна проба.
   Успех (или не-временный ответ, например 404) закрывает breaker, ошибка
   снова открывает. Если breaker открыт, `fetch_url` бросает
   `CircuitOpenError` без HTTP-запроса (не повторяется; URL попадает в
   `circuit_open_urls` и `permanent_failed_urls`). Успешная загрузка URL
   убирает его из списков окончательных ошибок.
8. `demo_day5()` поднимает локальный сайт с `/flaky` (2×503 → успех),
   `/rate-limited` (429 с `Retry-After: 0.1` → успех), `/server-error`
   (500), `/not-found`, `/forbidden`, `/timeout`, печатает статистику и
   сохраняет JSON-отчёт `data/day5_error_report.json`.

### Тестирование

Тесты Дня 5: классификация 429/500/503 и 401/403/404, `parse_retry_after`
(секунды и HTTP-date, отсечение `inf`/`nan`), экспоненциальный backoff и
успех после повторов, исчерпание лимита, отсутствие повторов для
`PermanentError` и `ParseError`, свои лимит/backoff по типу и смешанная
последовательность типов, повторы 503 и 429 с `Retry-After`, 500 с
ограниченным числом попыток, таймаут как `TransientError` и рост таймаутов,
`crawl` после ошибок и полная статистика, robots-blocked URL без повторов,
`ParseError`, `NetworkError`, отмена во время backoff, `CircuitBreaker` и
его интеграция с краулером.
