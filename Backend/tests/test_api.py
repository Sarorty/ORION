"""Тесты служебного API (`orion_aggregator.api.app`) — Task 10.

Запросы идут через `httpx.ASGITransport` прямо к объекту приложения — без
поднятия реального сервера (решение 8 задачи). `lifespan` в тестах поэтому
не запускается: `ASGITransport` пересылает только HTTP-запросы и не шлёт
lifespan-события, а обе зависимости приложения, `get_session` и
`get_app_settings`, подменены через `app.dependency_overrides`. `get_session`
переопределён на ту же savepoint-изолированную сессию, что и у остальных
тестов пакета (`session` из `conftest.py`), — поэтому проба БД в `/health` и
запросы `/metrics/acceptance` бьют в настоящую тестовую базу, а не в
заглушку, и любые строки, записанные тестом через эту сессию, видны
приложению в том же самом, ещё не закоммиченном, соединении.

Сам `lifespan` — со всем, что он делает на старте, — покрыт отдельно, в
`tests/test_app_lifespan.py`: он поднимает `app.router.lifespan_context` и
ходит в `/health` через неподменённый `get_session`.
"""

import asyncio
import socket
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import httpx
import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.api.app import _probe_database, app, get_app_settings, get_session
from orion_aggregator.config import Settings, get_settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.journal import ConfigSnapshotRegistry, DecisionJournal, PipelineStage
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.source import Source

pytestmark = pytest.mark.asyncio


def _override_settings(settings: Settings):
    def _get() -> Settings:
        return settings

    return _get


def _override_session(session: AsyncSession):
    async def _get() -> AsyncIterator[AsyncSession]:
        yield session

    return _get


@pytest_asyncio.fixture
async def client(session: AsyncSession, tmp_path: Path) -> AsyncIterator[httpx.AsyncClient]:
    """`httpx.AsyncClient` поверх `ASGITransport(app=app)`. Переопределения
    снимаются по завершении теста (`finally`), чтобы одно переопределение не
    утекло в соседний тест этого модуля — все они используют общий объект
    `app`."""
    app.dependency_overrides[get_session] = _override_session(session)
    app.dependency_overrides[get_app_settings] = _override_settings(Settings(blob_root=tmp_path))
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac
    finally:
        app.dependency_overrides.clear()


@pytest_asyncio.fixture
async def source(session: AsyncSession) -> Source:
    src = Source(
        name="Unit 42",
        home_url="https://unit42.paloaltonetworks.com/",
        type=SourceType.FEED,
        entry_point_url="https://unit42.paloaltonetworks.com/feed/",
        next_crawl_at=datetime.now(UTC),
    )
    session.add(src)
    await session.flush()
    return src


async def test_health_endpoint_reports_database_and_blob_store(client):
    response = await client.get("/health")
    assert response.status_code == 200
    body = response.json()
    assert body["database"] == "ok"
    assert body["blob_store"] == "ok"
    assert body["status"] == "ok"


async def test_health_endpoint_returns_503_when_blob_store_is_not_writable(
    session: AsyncSession, tmp_path: Path
):
    """`"ok"` безусловно — хуже отсутствующего health-check'а: если каталог
    `blob_root` недоступен для записи, `/health` обязан отразить это статусом
    503 и полем `blob_store`, а не молча вернуть `"ok"`."""
    unwritable = tmp_path / "unwritable"
    unwritable.mkdir()
    unwritable.chmod(0o500)  # можно читать и заходить, нельзя писать

    app.dependency_overrides[get_session] = _override_session(session)
    app.dependency_overrides[get_app_settings] = _override_settings(Settings(blob_root=unwritable))
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            response = await ac.get("/health")
    finally:
        app.dependency_overrides.clear()
        unwritable.chmod(0o700)  # иначе pytest не сможет удалить tmp_path

    assert response.status_code == 503
    body = response.json()
    assert body["blob_store"] == "error"
    assert body["status"] == "error"


def _closed_port() -> int:
    """Порт, который заведомо никто не слушает: занимаем свободный порт у ядра
    и тут же освобождаем. Константа вроде 1 была бы гаданием о чужой машине."""
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return int(probe.getsockname()[1])


def _dead_database_urls() -> list[tuple[str, str]]:
    """Две ФОРМЫ отказа базы, умершей после старта приложения, — обе
    воспроизведены прогоном на настоящем uvicorn (аудит этапа 0, находка 4.3):

    * соединение не устанавливается — `OSError` (`ConnectionRefusedError`,
      `socket.gaierror`);
    * соединение устанавливается, а сервер отвергает его сам — НАТИВНОЕ
      исключение asyncpg (`InvalidCatalogNameError`, `InvalidPasswordError`),
      которое не является ни `SQLAlchemyError`, ни `OSError`.

    Вторая форма стоит здесь именно потому, что различает две починки:
    предложенное аудитом `except (SQLAlchemyError, OSError)` закрывает только
    первую, и без этого случая узкий перехват дожил бы до следующего аудита.
    """
    live = urlsplit(str(get_settings().test_database_url))
    return [
        (
            "соединение не устанавливается",
            f"postgresql+asyncpg://orion:orion@127.0.0.1:{_closed_port()}/orion_test",
        ),
        ("сервер жив, базы нет", urlunsplit(live._replace(path="/no_such_database"))),
    ]


@pytest.mark.parametrize("label,database_url", _dead_database_urls(), ids=lambda v: v[:24])
async def test_health_endpoint_returns_503_when_the_database_is_unreachable(
    label: str, database_url: str, tmp_path: Path
):
    """База, умершая ПОСЛЕ старта, обязана давать 503 с `database: "error"`, а
    не 500 без тела (аудит этапа 0, находка 4.3).

    Проба ходит в НАСТОЯЩИЙ движок с нерабочим адресом, а не в заглушку с
    заранее заданным исключением: смысл теста ровно в том, ЧЕМ на самом деле
    падает asyncpg на фазе установления связи, — а это ровно тот вопрос, на
    котором ошибся узкий перехват.

    `raise_app_exceptions=False` у транспорта — чтобы тест видел то же, что
    видит оператор через uvicorn (HTTP 500, `text/plain`), а не получал
    исключение в лицо и не проверял вместо ответа трассировку.
    """
    engine = make_engine(database_url)
    sessionmaker = make_sessionmaker(engine)

    async def _dead_session() -> AsyncIterator[AsyncSession]:
        async with sessionmaker() as s:
            yield s

    app.dependency_overrides[get_session] = _dead_session
    app.dependency_overrides[get_app_settings] = _override_settings(Settings(blob_root=tmp_path))
    try:
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            response = await ac.get("/health")
    finally:
        app.dependency_overrides.clear()
        await engine.dispose()

    assert response.status_code == 503, f"{label}: {response.status_code} {response.text[:80]!r}"
    body = response.json()
    assert body["database"] == "error"
    assert body["status"] == "error"
    # Проба хранилища от отказа базы не страдает: оператор обязан видеть, ЧТО
    # именно сломано, — ради этого пробы и делались настоящими.
    assert body["blob_store"] == "ok"


async def test_health_endpoint_reports_both_probes_when_both_are_broken(
    session: AsyncSession, tmp_path: Path
):
    """Мёртвая база НЕ отменяет пробу хранилища.

    Утверждение `blob_store == "ok"` в тесте выше не отличает «проверили и
    ок» от «не проверяли»: если проба хранилища выполняется только при живой
    базе, оба теста остаются зелёными, а оператор во время инцидента видит
    `database: error, blob_store: ok`, чинит базу и не знает, что хранилище
    тоже мертво. 503 при этом отдаётся в обоих случаях — ломается ровно тот
    сигнал «что именно сломано», ради которого пробы делались настоящими.

    Поэтому здесь сломаны ОБА: база недостижима и `blob_root` недоступен для
    записи, и ответ обязан назвать обе поломки.
    """
    unwritable = tmp_path / "unwritable"
    unwritable.mkdir()
    unwritable.chmod(0o500)

    engine = make_engine(f"postgresql+asyncpg://orion:orion@127.0.0.1:{_closed_port()}/orion_test")
    sessionmaker = make_sessionmaker(engine)

    async def _dead_session() -> AsyncIterator[AsyncSession]:
        async with sessionmaker() as s:
            yield s

    app.dependency_overrides[get_session] = _dead_session
    app.dependency_overrides[get_app_settings] = _override_settings(Settings(blob_root=unwritable))
    try:
        transport = httpx.ASGITransport(app=app, raise_app_exceptions=False)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            response = await ac.get("/health")
    finally:
        app.dependency_overrides.clear()
        unwritable.chmod(0o700)
        await engine.dispose()

    assert response.status_code == 503
    body = response.json()
    assert body["database"] == "error"
    assert body["blob_store"] == "error"
    assert body["status"] == "error"


async def test_health_probe_leaves_no_files_behind(client, tmp_path: Path):
    """Проба записи убирает за собой.

    Проба ходит по расписанию (обычно раз в несколько секунд) и пишет
    временный файл прямо в `blob_root` — туда же, где лежат настоящие копии
    страниц. Не удалённый пробный файл — это тысячи `.health-probe-*` в сутки
    вперемешку с блобами: сначала мусор в хранилище, потом упёршиеся квота или
    inode'ы, и падает хранилище, а не health-check. Ни один существующий тест
    после `/health` в каталог не заглядывает.
    """
    assert list(tmp_path.iterdir()) == []

    for _ in range(2):
        response = await client.get("/health")
        assert response.status_code == 200
        assert response.json()["blob_store"] == "ok"

    assert list(tmp_path.iterdir()) == []


async def test_probe_database_does_not_swallow_cancellation():
    """Отмена запроса — не отказ базы.

    `_probe_database` перехватывает НАМЕРЕННО слепо (`except Exception`), и
    докстринг отдельно проговаривает, что `BaseException` при этом не ловится:
    `asyncio.CancelledError` означает снятие запроса, а не поломку базы, и
    проглотить его значило бы соврать «база в порядке» отменённому запросу и
    помешать корректному завершению по сигналу. Ширину этого перехвата не
    сторожил никто — расширение до `BaseException` не роняло ни одного теста.
    """

    class _CancellingSession:
        async def execute(self, *args, **kwargs):
            raise asyncio.CancelledError

    with pytest.raises(asyncio.CancelledError):
        await _probe_database(_CancellingSession())


async def test_acceptance_metrics_endpoint_returns_values_and_thresholds(
    client, session: AsyncSession, source: Source
):
    """Форма ответа несёт не только число, но и порог с вердиктом — читатель
    не обязан помнить пороги приёмки наизусть (Task 10 brief, §Decisions 6)."""
    journal = DecisionJournal(
        session, config_snapshot_id=await ConfigSnapshotRegistry(session).ensure({"v": 1})
    )
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.UNKNOWN_FAILURE,
        reason="классификатор не смог присвоить типизированный исход",
        source_id=source.id,
        url_normalized="https://a.example/generic",
        source_rules_version=1,
    )
    await journal.record(
        stage=PipelineStage.CLASSIFY,
        outcome=Outcome.ACCEPTED,
        reason="прошёл классификацию",
        source_id=source.id,
        url_normalized="https://a.example/specific",
        source_rules_version=1,
    )

    response = await client.get(
        "/metrics/acceptance",
        params={"since": "2000-01-01T00:00:00Z", "until": "2100-01-01T00:00:00Z"},
    )

    assert response.status_code == 200
    body = response.json()
    # Знаменатель — решения групп FETCH_FAILED/EXTRACT_FAILED, а не все
    # решения окна (решение Р6, ответ 4 сверки): ACCEPTED — группа TAKEN, в
    # знаменатель не входит, поэтому доля считается от единственного решения
    # знаменателя (UNKNOWN_FAILURE) — 1.0, а не 0.5.
    assert body["generic_outcome_share"]["value"] == pytest.approx(1.0)
    assert body["generic_outcome_share"]["threshold"] == 0.01
    assert body["generic_outcome_share"]["meets_threshold"] is False
    assert body["refetch_ratio"]["threshold"] == 1.05
    assert body["outcome_breakdown"]["taken"]["accepted"] == 1
    assert body["outcome_breakdown"]["extract_failed"]["unknown_failure"] == 1


async def test_refetch_ratio_exactly_at_the_threshold_meets_it(
    client, session: AsyncSession, source: Source
):
    """Порог записан как «≤ 1,05»: значение РОВНО 1.05 — сдано, а не провалено.

    Сравнение с порогом сторожили только равенство самой константы 1.05 в
    ответе и данные, дающие значение далеко от неё, — то есть подмена `<=` на
    `<` не роняла ничего. Это ложный ОТКАЗ (дешёвый, виден сразу), но
    объявлять несданным ровно то значение, которое брифом объявлено сданным, —
    это расхождение кода с критерием приёмки, а не консервативная настройка.

    21 загрузка по 20 различным адресам даёт ровно 21/20 = 1.05 в двоичной
    арифметике без округления.
    """
    window_start = datetime(2026, 6, 1, tzinfo=UTC)
    fetches = [
        Fetch(
            source_id=source.id,
            url_normalized=f"https://a.example/threshold-{i}",
            final_url=f"https://a.example/threshold-{i}",
            outcome=Outcome.ACCEPTED,
            fetched_at=window_start + timedelta(minutes=i),
        )
        for i in range(20)
    ]
    # Двадцать первая загрузка — повтор уже виденного адреса: 21 / 20 = 1.05.
    fetches.append(
        Fetch(
            source_id=source.id,
            url_normalized="https://a.example/threshold-0",
            final_url="https://a.example/threshold-0",
            outcome=Outcome.ACCEPTED,
            fetched_at=window_start + timedelta(minutes=30),
        )
    )
    session.add_all(fetches)
    await session.flush()

    response = await client.get(
        "/metrics/acceptance",
        params={
            "since": window_start.isoformat(),
            "until": (window_start + timedelta(days=1)).isoformat(),
        },
    )

    assert response.status_code == 200
    body = response.json()
    assert body["refetch_ratio"]["value"] == 1.05
    assert body["refetch_ratio"]["threshold"] == 1.05
    assert body["refetch_ratio"]["meets_threshold"] is True


async def test_acceptance_metrics_endpoint_reports_zero_refetch_ratio_for_an_empty_window(client):
    """Окно без единой загрузки — валидный ответ 200 с `refetch_ratio.value
    == 0.0`, а не 500 от деления на ноль внутри `metrics.refetch_ratio`."""
    response = await client.get(
        "/metrics/acceptance",
        params={"since": "1999-01-01T00:00:00Z", "until": "1999-01-02T00:00:00Z"},
    )

    assert response.status_code == 200
    body = response.json()
    assert body["refetch_ratio"]["value"] == 0.0
    assert body["refetch_ratio"]["meets_threshold"] is True
    assert body["outcome_breakdown"] == {}


# ---------------------------------------------------------------------------
# Окно приёмочных метрик: только метка с часовым поясом, ответ — всегда в UTC.
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("since", "until"),
    [
        ("2026-05-10T12:00:00", "2026-05-10T13:00:00+00:00"),
        ("2026-05-10T12:00:00+00:00", "2026-05-10T13:00:00"),
        ("2026-05-10T12:00:00", "2026-05-10T13:00:00"),
    ],
)
async def test_acceptance_metrics_endpoint_rejects_a_naive_window(client, since, until):
    """Метка без часового пояса отвергается кодом 422, а не принимается молча.

    Наивная метка принималась с кодом 200, и asyncpg кодировал её в
    `timestamptz` по ЛОКАЛЬНОЙ зоне процесса: окно всех трёх метрик съезжало
    на смещение сервера, а поле `window` возвращало ту же наивную строку
    эхом. Прямое нарушение Global Constraint плана этапа 0 — «в коде datetime
    только с tzinfo=UTC».

    Перекос при этом ВСЕГДА в сторону приёмки: обе пороговые метрики — «чем
    меньше, тем лучше», и обе дают `0.0` на пустом окне, поэтому съехавшее
    окно способно дать только ложное «этап сдан» и не способно дать ложную
    тревогу. Плюс невоспроизводимость: один и тот же запрос по одним и тем же
    данным давал разные числа с ноутбука разработчика, из контейнера и с
    машины подрядчика.
    """
    response = await client.get("/metrics/acceptance", params={"since": since, "until": until})

    assert response.status_code == 422
    naive_params = {
        name for name, value in (("since", since), ("until", until)) if "+" not in value
    }
    reported = {error["loc"][-1]: error["type"] for error in response.json()["detail"]}
    assert set(reported) == naive_params
    assert set(reported.values()) == {"timezone_aware"}


async def test_acceptance_metrics_window_is_echoed_in_utc(client):
    """`window` в ответе — та же точка времени, приведённая к UTC, а не эхо
    того, что прислал вызывающий.

    Окно `[15:00, 16:00)` в поясе +03:00 и окно `[12:00, 13:00)` в UTC — одна
    и та же пара мгновений и один и тот же ответ; в поле `window` они обязаны
    выглядеть одинаково, иначе два одинаковых по смыслу прогона приёмки
    невозможно сравнить глазами, а сохранённый ответ невозможно прочитать без
    знания того, из какого пояса его получали."""
    response = await client.get(
        "/metrics/acceptance",
        params={"since": "2026-05-10T15:00:00+03:00", "until": "2026-05-10T16:00:00+03:00"},
    )

    assert response.status_code == 200
    assert response.json()["window"] == {
        "since": "2026-05-10T12:00:00+00:00",
        "until": "2026-05-10T13:00:00+00:00",
    }


async def test_acceptance_metrics_narrow_window_selects_by_instant(
    client, session: AsyncSession, source: Source
):
    """Узкое окно, заданное в НЕ-UTC поясе, отбирает строки по мгновению, а не
    по показаниям настенных часов.

    Существующие тесты этого не видят: они передают столетнее окно
    (2000-01-01 … 2100-01-01) или пустую базу, поэтому сдвиг окна на любое
    смещение в часах ничего в их результате не меняет. Здесь окно шириной
    полчаса и две загрузки ОДНОГО адреса в двадцати минутах друг от друга,
    так что результат численно различает три исхода: посчитаны обе — 2.0,
    ни одной — 0.0, ровно одна (верная) — 1.0.

    Тест сторожит не только исходный дефект, но и неверный способ его
    починить: `since.replace(tzinfo=UTC)` вместо `since.astimezone(UTC)`
    сохраняет цифры настенных часов и сдвигает окно на смещение вызывающего
    — на столетнем окне это по-прежнему незаметно, здесь окно уезжает с
    обеих загрузок и метрика падает до 0.0."""
    inside = datetime(2026, 5, 10, 12, 0, tzinfo=UTC)
    outside = inside + timedelta(minutes=40)
    session.add_all(
        [
            Fetch(
                source_id=source.id,
                url_normalized="https://a.example/narrow",
                final_url="https://a.example/narrow",
                outcome=Outcome.ACCEPTED,
                fetched_at=moment,
            )
            for moment in (inside, outside)
        ]
    )
    await session.flush()

    plus_three = timezone(timedelta(hours=3))
    response = await client.get(
        "/metrics/acceptance",
        params={
            "since": (inside - timedelta(minutes=10)).astimezone(plus_three).isoformat(),
            "until": (inside + timedelta(minutes=20)).astimezone(plus_three).isoformat(),
        },
    )

    assert response.status_code == 200
    assert response.json()["refetch_ratio"]["value"] == 1.0
