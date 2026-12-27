# Async_dz

Учебный проект: асинхронный веб-краулер на Python (`asyncio`, `aiohttp`).
Разработка идёт по дням: каждый следующий день дополняет и усложняет предыдущий.

## Возможности на текущий момент

- День 1 — базовый асинхронный HTTP-клиент:
  - параллельная загрузка URL с ограничением конкурентности (`asyncio.Semaphore`);
  - одна `aiohttp.ClientSession` и пул соединений (`aiohttp.TCPConnector`);
  - таймауты соединения и чтения (`connect`, `sock_read`);
  - обработка ошибок `asyncio.TimeoutError`, `aiohttp.ClientResponseError`, `aiohttp.ClientError`;
  - логирование начала загрузки, успеха и ошибок с URL и типом ошибки;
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
│   └── crawler_day1.py
└── tests/
    └── test_main.py
```

- `src/crawler_day1.py` — День 1: класс `AsyncCrawler`.
- `src/main.py` — демонстрация Дня 1: параллельная и последовательная загрузка.
- `src/utils.py` — настройка логирования.
- `src/models.py` — общие модели данных (пока не используется).
- `tests/test_main.py` — тесты Дня 1.
- `docs/algorithm.md` — описание архитектуры и алгоритма.
- Следующие дни будут добавляться файлами `src/crawler_day2.py`, ... и импортировать предыдущие.

## Запуск и проверка

Из корня репозитория:

```bash
python -m pip install -r requirements.txt
python -B src/main.py
```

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

## Примечания

- `requirements.txt` содержит `aiohttp`, `aiofiles` (по заданию), `certifi` (CA-сертификаты для HTTPS) и `pytest` (запуск тестов).
- `docs/algorithm.md` описывает архитектуру и алгоритм по дням.
