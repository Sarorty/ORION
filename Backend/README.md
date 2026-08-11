# ORION Aggregator — Backend

Это первый цех фабрики ORION — агрегатор: конвейер, который собирает публикации
из источников (ленты, реестры, страницы), скачивает их с уважением к хосту,
разбирает и складывает в PostgreSQL, оставляя за собой отлаживаемый журнал
решений. Этот репозиторий — только каркас: проект, база, миграции и харнесс
тестов. Домен (реестр источников, очередь, журнал решений, конвейер) добавляют
следующие задачи.

## Стек

Python 3.13, FastAPI, SQLAlchemy 2 (async, asyncpg), Alembic (async), PostgreSQL 17,
pydantic-settings, httpx, pytest + pytest-asyncio. Управление зависимостями и
окружением — `uv`.

## Быстрый старт

Установить зависимости (создаст `.venv` и поставит пакет в editable-режиме):

```bash
uv sync
```

Поднять базы данных (dev на `55432`, test на tmpfs на `55433`):

```bash
docker compose up -d
docker compose ps   # оба сервиса должны быть healthy
```

Настроить окружение (по умолчанию `Settings` уже указывает на локальные базы —
файл `.env` нужен только для отклонений от значений по умолчанию):

```bash
cp .env.example .env
```

Прогнать миграции на dev-базу:

```bash
uv run alembic upgrade head
```

Запустить тесты (тестовая база мигрируется автоматически один раз за сессию;
каждый тест работает во вложенной транзакции и откатывается после себя):

```bash
uv run pytest
```

## Проверка типов и стиля

```bash
uv run mypy src/orion_aggregator
uv run ruff check .
```

## Структура

```
src/orion_aggregator/   # пакет (src-layout, устанавливается editable через uv)
  config.py              # Settings — pydantic-settings, префикс ORION_
  db/base.py              # DeclarativeBase с naming_convention
  db/session.py           # make_engine, make_sessionmaker
migrations/              # Alembic в async-режиме (env.py читает URL из Settings)
tests/                   # conftest.py поднимает alembic upgrade head один раз за сессию
```
