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
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta, timezone
from pathlib import Path
from urllib.parse import urlsplit, urlunsplit

import httpx
import pytest
import pytest_asyncio
from acceptance_data import (
    attempts,
    create_subset,
    failed_group_decisions,
    make_source,
    observe,
)
from sqlalchemy.ext.asyncio import AsyncSession

from orion_aggregator.api.app import _probe_database, app, get_app_settings, get_session
from orion_aggregator.config import Settings, get_settings
from orion_aggregator.db.session import make_engine, make_sessionmaker
from orion_aggregator.domain.outcomes import Outcome
from orion_aggregator.domain.source_state import SourceType
from orion_aggregator.journal import ConfigSnapshotRegistry, DecisionJournal, PipelineStage
from orion_aggregator.models.fetch import Fetch
from orion_aggregator.models.reachable_subset import ReachableSubsetRepository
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


@asynccontextmanager
async def _client_over(
    session: AsyncSession, settings: Settings
) -> AsyncIterator[httpx.AsyncClient]:
    """Клиент поверх `ASGITransport(app=app)` с подменёнными зависимостями.

    Одно тело на все фикстуры клиента: вторая копия этой обвязки разошлась бы с
    первой в том, что именно подменено, — и тест ходил бы в базу, которую сам не
    заполнял. Переопределения снимаются в `finally`, чтобы одно не утекло в
    соседний тест: объект `app` у всех общий.
    """
    app.dependency_overrides[get_session] = _override_session(session)
    app.dependency_overrides[get_app_settings] = _override_settings(settings)
    try:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            yield ac
    finally:
        app.dependency_overrides.clear()


@pytest_asyncio.fixture
async def client(session: AsyncSession, tmp_path: Path) -> AsyncIterator[httpx.AsyncClient]:
    """Клиент БЕЗ настроенной метки подмножества: `reachable_subset_label`
    остаётся своим умолчанием `None`, то есть запрос без параметра `subset`
    метрику Р9 не считает."""
    async with _client_over(session, Settings(blob_root=tmp_path)) as ac:
        yield ac


@pytest_asyncio.fixture
def client_with_label(session: AsyncSession, tmp_path: Path):
    """Фабрика клиента, которому метка подмножества задана НАСТРОЙКОЙ.

    Ветка запасной метки — единственный путь, по которому зелёный приёмочный
    вердикт за весь этап выносится БЕЗ параметра в запросе, и направление
    возможной ошибки здесь в сторону молчаливой приёмки. Фабрика, а не
    фикстура-значение: сцены задают разные метки, включая заведомо
    несуществующую.
    """

    @asynccontextmanager
    async def make(label: str) -> AsyncIterator[httpx.AsyncClient]:
        settings = Settings(blob_root=tmp_path, reachable_subset_label=label)
        async with _client_over(session, settings) as ac:
            yield ac

    return make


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
            stage=PipelineStage.FETCH,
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
            stage=PipelineStage.FETCH,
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
                stage=PipelineStage.FETCH,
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


# ---------------------------------------------------------------------------
# Приёмочная метрика Р9: доля успешных скачиваний, попыток на страницу,
# покрытие подмножества и обе разбивки по источникам.
# ---------------------------------------------------------------------------


@pytest_asyncio.fixture
async def ten_pages_of_one_subset(session: AsyncSession) -> Source:
    """Девять взятых страниц из десяти у единственного источника подмножества —
    ровно та картина, на которой порог 0,9 берётся с запасом в ноль."""
    inside = await make_source(session, "https://in.example/", name="внутри")
    await create_subset(session, "этап-1", reachable=[inside])
    for n in range(9):
        await attempts(session, inside, f"https://in.example/{n}", [Outcome.ACCEPTED])
    await attempts(session, inside, "https://in.example/paid", [Outcome.PAYWALL])
    return inside


_WIDE_WINDOW = {"since": "2000-01-01T00:00:00Z", "until": "2100-01-01T00:00:00Z"}


async def test_acceptance_metrics_reports_download_success_rate_for_a_named_subset(
    client, ten_pages_of_one_subset
):
    """Приёмочное число публикуется вместе со своим знаменателем и с меткой
    подмножества, по которому посчитано: величина без названного состава
    непроверяема, а Р9 требует, чтобы двое, считая независимо, получили одно
    число."""
    body = (
        await client.get("/metrics/acceptance", params={**_WIDE_WINDOW, "subset": "этап-1"})
    ).json()

    assert body["download_success_rate"]["value"] == 0.9
    assert body["download_success_rate"]["threshold"] == 0.9
    assert body["download_success_rate"]["meets_threshold"] is True
    assert body["download_success_rate"]["pages_taken"] == 9
    assert body["download_success_rate"]["pages_settled"] == 10
    assert body["download_success_rate"]["subset"]["label"] == "этап-1"
    assert body["download_success_rate"]["subset"]["size"] == 1


async def test_acceptance_metrics_publishes_attempts_per_page_without_a_threshold(
    client, session: AsyncSession, ten_pages_of_one_subset
):
    """Вторая величина Р9 стоит рядом с первой и НЕ имеет порога: на этапе 1
    его не на чем назначить, а назначенный наугад хуже отсутствующего.
    Отсутствие порога — решение, поэтому оно видно в ответе явным `null`, а не
    отсутствующим ключом, который читается как недоделка.

    Два ПОВТОРА по одному из тех же десяти адресов (а не одиннадцатый адрес)
    дают ровно 12 попыток на 10 страниц — 1.2. Знаменатель у обеих величин при
    этом ОДИН: первая остаётся 0.9, потому что последнее решение повторяемого
    адреса по-прежнему неудача."""
    await attempts(
        session,
        ten_pages_of_one_subset,
        "https://in.example/paid",
        [Outcome.TIMEOUT, Outcome.PAYWALL],
    )
    body = (
        await client.get("/metrics/acceptance", params={**_WIDE_WINDOW, "subset": "этап-1"})
    ).json()

    assert body["attempts_per_page"]["value"] == 1.2
    assert body["attempts_per_page"]["threshold"] is None
    assert "meets_threshold" not in body["attempts_per_page"]
    assert body["download_success_rate"]["value"] == 0.9


async def test_acceptance_metrics_publishes_the_coverage_of_the_subset(
    client, session: AsyncSession, ten_pages_of_one_subset
):
    """ТРЕТЬЕ ЧИСЛО рядом с числителем и знаменателем. Метрика фильтрует по
    стадии загрузки, поэтому источник, лёгший целиком, из знаменателя ИСЧЕЗАЕТ
    и долю тем самым улучшает. Покрытие называет таких поимённо и с причиной, а
    причины сходятся в сумме прямо в ответе."""
    fallen = await make_source(session, "https://fallen.example/", name="упавший")
    await create_subset(session, "этап-1-с-упавшим", reachable=[ten_pages_of_one_subset, fallen])
    await observe(session, fallen, Outcome.ROBOTS_DISALLOWED, unavailable_kind="unreachable")

    body = (
        await client.get(
            "/metrics/acceptance", params={**_WIDE_WINDOW, "subset": "этап-1-с-упавшим"}
        )
    ).json()
    coverage = body["download_success_rate"]["coverage"]

    assert body["download_success_rate"]["value"] == 0.9  # доля не пострадала…
    assert coverage["sources_silent"] == 1  # …а половина подмножества молчит
    assert coverage["unreachable"] == 1
    assert coverage["sources_settled"] + coverage["sources_silent"] == coverage["subset_size"] == 2
    assert (
        coverage["robots_forbidden"]
        + coverage["unreachable"]
        + coverage["not_crawled"]
        + coverage["crawled_without_pages"]
        == coverage["sources_silent"]
    )


async def test_acceptance_metrics_without_a_subset_reports_no_verdict_not_a_pass(client):
    """Не названное подмножество — не повод показать зелёное. Непосчитанная
    метрика никогда не считается взятой."""
    body = (await client.get("/metrics/acceptance", params=_WIDE_WINDOW)).json()

    assert body["download_success_rate"]["value"] is None
    assert body["download_success_rate"]["meets_threshold"] is False
    assert "подмножество не названо" in body["download_success_rate"]["reason"]
    assert body["attempts_per_page"]["value"] is None
    assert body["attempts_per_page"]["threshold"] is None


async def test_acceptance_metrics_of_an_empty_window_names_the_empty_denominator(
    client, session: AsyncSession
):
    """Метка есть, решений в окне нет: `value = null`, вердикт отрицательный и
    причина названа. `0.0` здесь означал бы вердикт по данным, которых нет, а
    `1.0` — молчаливую приёмку непроведённого прогона."""
    inside = await make_source(session, "https://in.example/", name="внутри")
    await create_subset(session, "этап-1", reachable=[inside])

    body = (
        await client.get("/metrics/acceptance", params={**_WIDE_WINDOW, "subset": "этап-1"})
    ).json()

    assert body["download_success_rate"]["value"] is None
    assert body["download_success_rate"]["meets_threshold"] is False
    assert "знаменатель пуст" in body["download_success_rate"]["reason"]


async def test_acceptance_metrics_rejects_an_unknown_subset(client):
    """422, а не нули: опечатка в запросе не должна выглядеть как факт о
    системе."""
    response = await client.get(
        "/metrics/acceptance", params={**_WIDE_WINDOW, "subset": "нет-такого"}
    )
    assert response.status_code == 422


async def test_acceptance_metrics_marks_refetch_ratio_as_not_enforced_on_stage_1(client):
    """Порог 1,05 недостижим до отрицательного кэша этапа 3 и на этапе 1 не
    предъявляется. Значение печатается честным, но помечено — иначе красную
    строку в отчёте о приёмке придётся объяснять устно."""
    body = (await client.get("/metrics/acceptance", params=_WIDE_WINDOW)).json()

    assert body["refetch_ratio"]["enforced"] is False
    assert body["refetch_ratio"]["enforced_from_stage"] == 3
    # Значение и вердикт при этом остаются на месте: пометка снимает
    # предъявление порога, а не прячет число.
    assert "value" in body["refetch_ratio"]
    assert "meets_threshold" in body["refetch_ratio"]


async def test_generic_outcome_share_by_source_endpoint_lists_every_source_with_counts(
    client, session: AsyncSession
):
    """Разбивка возвращает СЧЁТЧИКИ, а не только долю, и блок `overall`,
    совпадающий с общей метрикой на том же окне: два числа в одном ответе
    обязаны сходиться прямо в ответе."""
    broken = await make_source(session, "https://broken.example/", name="кривой")
    healthy = await make_source(session, "https://healthy.example/", name="здоровый")
    await failed_group_decisions(session, broken, generic=8, specific=2)
    await failed_group_decisions(session, healthy, generic=0, specific=40)

    body = (
        await client.get("/metrics/generic-outcome-share/by-source", params=_WIDE_WINDOW)
    ).json()

    assert [(r["source_name"], r["generic"], r["total"]) for r in body["sources"]] == [
        ("кривой", 8, 10),
        ("здоровый", 0, 40),
    ]
    assert body["overall"]["share"] == 0.16
    assert body["overall"]["generic"] == sum(r["generic"] for r in body["sources"])
    assert body["overall"]["total"] == sum(r["total"] for r in body["sources"])


async def test_download_success_by_source_endpoint_ranks_sources_by_their_share(
    client, session: AsyncSession
):
    """Приёмочное число без разбивки публиковать нельзя: по фактическим данным
    один источник даёт 40% знаменателя. Эндпоинт отдаёт долю каждого, а не
    оставляет читателя вычислять её самому."""
    dominant = await make_source(session, "https://dominant.example/", name="доминирующий")
    modest = await make_source(session, "https://modest.example/", name="скромный")
    await create_subset(session, "этап-1", reachable=[dominant, modest])
    for n in range(8):
        await attempts(session, dominant, f"https://dominant.example/{n}", [Outcome.ACCEPTED])
    for n in range(2):
        await attempts(session, modest, f"https://modest.example/{n}", [Outcome.ACCEPTED])

    body = (
        await client.get(
            "/metrics/download-success/by-source", params={**_WIDE_WINDOW, "subset": "этап-1"}
        )
    ).json()

    assert [r["source_name"] for r in body["sources"]] == ["доминирующий", "скромный"]
    assert body["sources"][0]["share_of_denominator"] == 0.8
    assert body["overall"]["pages_settled"] == sum(r["pages_settled"] for r in body["sources"])


async def test_download_success_by_source_endpoint_rejects_an_unknown_subset(client):
    """Тот же отказ, что и у приёмочного эндпоинта: неизвестная метка — 422, а
    не пустой список источников, который читается как «никто ничего не дал»."""
    response = await client.get(
        "/metrics/download-success/by-source", params={**_WIDE_WINDOW, "subset": "нет-такого"}
    )
    assert response.status_code == 422


async def test_reachable_subset_endpoint_shows_both_included_and_excluded_sources(
    client, session: AsyncSession
):
    """Знаменатель проверяем только тогда, когда его можно прочитать: Р9
    требует, чтобы двое, считая независимо, получили одно число."""
    inside = await make_source(session, "https://in.example/", name="внутри")
    outside = await make_source(session, "https://out.example/", name="снаружи")
    await create_subset(session, "этап-1", reachable=[inside], unreachable=[outside])

    body = (await client.get("/sources/reachable-subset/этап-1")).json()

    assert body["probed_at"] and body["network"] and body["document_path"]
    assert [(m["name"], m["reachable"]) for m in body["members"]] == [
        ("внутри", True),
        ("снаружи", False),
    ]
    # Причина вердикта едет вместе с ним: «почему источника нет в знаменателе»
    # обязано отвечаться базой, а не документом, который к моменту вопроса уже
    # разойдётся с ней.
    assert all(m["probe_reason"] for m in body["members"])
    assert [m["probe_outcome"] for m in body["members"]] == ["accepted", "bot_protection"]


async def test_reachable_subset_endpoint_answers_404_for_an_unknown_label(client):
    """Неизвестная метка — 404, а не пустой снимок: пустой снимок читался бы
    как «замер сделан, достижимых нет»."""
    response = await client.get("/sources/reachable-subset/нет-такого")
    assert response.status_code == 404


# ---------------------------------------------------------------------------
# Запасная метка подмножества из настройки — ветка, по которой выносится
# зелёный приёмочный вердикт БЕЗ параметра в запросе.
#
# Направление возможной ошибки здесь в сторону молчаливой приёмки, поэтому
# сцены поимённо перебирают все три исхода ветки: метка есть в настройке,
# метка запроса её перекрывает, метка настройки неизвестна.
# ---------------------------------------------------------------------------


async def test_the_subset_label_from_the_settings_is_used_when_the_request_omits_it(
    client_with_label, session: AsyncSession
):
    """Развёрнутый стенд приёмки называет свой снимок ОДИН раз в окружении, а
    не в каждом запросе. Ответ обязан назвать метку, по которой посчитал, — без
    неё величина непроверяема (Р9: двое, считая независимо, обязаны получить
    одно число)."""
    inside = await make_source(session, "https://in.example/", name="внутри")
    await create_subset(session, "этап-1", reachable=[inside])
    await attempts(session, inside, "https://in.example/a", [Outcome.ACCEPTED])

    async with client_with_label("этап-1") as client:
        body = (await client.get("/metrics/acceptance", params=_WIDE_WINDOW)).json()

    assert body["download_success_rate"]["subset"]["label"] == "этап-1"
    assert body["download_success_rate"]["value"] == 1.0
    assert body["download_success_rate"]["meets_threshold"] is True
    assert "reason" not in body["download_success_rate"]


async def test_an_explicit_subset_parameter_beats_the_one_from_the_settings(
    client_with_label, session: AsyncSession
):
    """Параметр запроса ПОБЕЖДАЕТ настройку, и ответ называет победившую метку.
    Иначе стенд, настроенный на одно подмножество, молча отвечал бы по нему на
    вопрос о другом — то есть публиковал бы число под чужим именем."""
    configured = await make_source(session, "https://configured.example/", name="из настройки")
    asked = await make_source(session, "https://asked.example/", name="из запроса")
    await create_subset(session, "этап-1", reachable=[configured])
    await create_subset(session, "этап-1-другой", reachable=[asked])
    await attempts(session, configured, "https://configured.example/a", [Outcome.ACCEPTED])
    await attempts(session, asked, "https://asked.example/a", [Outcome.TIMEOUT])

    async with client_with_label("этап-1") as client:
        body = (
            await client.get(
                "/metrics/acceptance", params={**_WIDE_WINDOW, "subset": "этап-1-другой"}
            )
        ).json()

    assert body["download_success_rate"]["subset"]["label"] == "этап-1-другой"
    # Числа тоже от запрошенного подмножества, а не от настроенного: совпадение
    # одной лишь метки прошло бы и при ответе по чужим данным.
    assert body["download_success_rate"]["value"] == 0.0
    assert body["download_success_rate"]["meets_threshold"] is False


async def test_an_unknown_subset_label_in_the_settings_is_refused_not_zeroed(client_with_label):
    """Опечатка в ОКРУЖЕНИИ судится так же, как опечатка в запросе: 422, а не
    нули. Настройка читается из `ORION_REACHABLE_SUBSET_LABEL`, то есть
    опечатка в ней достижима ровно так же, — а нули читались бы как «ничего не
    скачали», то есть как факт о системе."""
    async with client_with_label("нет-такого") as client:
        response = await client.get("/metrics/acceptance", params=_WIDE_WINDOW)

    assert response.status_code == 422


async def test_download_success_rate_exactly_at_the_threshold_meets_it(
    client, session: AsyncSession
):
    """Порог записан как «≥ 0,9»: значение РОВНО 0.9 — сдано, а не провалено.

    Сцена названа по образцу соседней метрики
    (`test_refetch_ratio_exactly_at_the_threshold_meets_it`): у неё граница
    подписана именем, у этой была закреплена лишь попутно — и асимметрия
    читается как недоделка. Подмена `>=` на `>` здесь ложный ОТКАЗ (дешёвый,
    виден сразу), но объявлять несданным ровно то значение, которое Р9
    объявляет сданным, — это расхождение кода с критерием приёмки.

    Девять взятых страниц из десяти дают ровно 0.9 в двоичной арифметике без
    округления; одиннадцатая, невзятая, уводит долю ниже порога — так сцена
    различает обе стороны сравнения, а не одну.
    """
    inside = await make_source(session, "https://in.example/", name="внутри")
    await create_subset(session, "этап-1", reachable=[inside])
    for n in range(9):
        await attempts(session, inside, f"https://in.example/{n}", [Outcome.ACCEPTED])
    await attempts(session, inside, "https://in.example/paid", [Outcome.PAYWALL])

    body = (
        await client.get("/metrics/acceptance", params={**_WIDE_WINDOW, "subset": "этап-1"})
    ).json()
    assert body["download_success_rate"]["value"] == 0.9
    assert body["download_success_rate"]["threshold"] == 0.9
    assert body["download_success_rate"]["meets_threshold"] is True

    await attempts(session, inside, "https://in.example/gone", [Outcome.PAGE_NOT_FOUND])
    below = (
        await client.get("/metrics/acceptance", params={**_WIDE_WINDOW, "subset": "этап-1"})
    ).json()
    assert below["download_success_rate"]["value"] < 0.9
    assert below["download_success_rate"]["meets_threshold"] is False


async def test_both_readings_of_a_snapshot_agree_on_the_order(client, session: AsyncSession):
    """Два чтения одного снимка — репозиторий и эндпоинт — обязаны дать ОДНУ
    последовательность.

    Р10 требует сверять два носителя состава подмножества командой, а не
    глазами (это делает задача 13), и расхождение порядков сделает сверку либо
    ложноположительной, либо ложноотрицательной.

    Имена намеренно расставлены ПРОТИВ адресов: «Аврора» живёт на `z.example`,
    «Ярость» — на `a.example`. Сортировка по адресу точки входа и сортировка по
    имени дают на этих данных противоположные последовательности, поэтому
    совпадение двух чтений здесь — факт, а не совпадение по построению.
    """
    aurora = await make_source(session, "https://z.example/", name="Аврора")
    fury = await make_source(session, "https://a.example/", name="Ярость")
    excluded = await make_source(session, "https://m.example/", name="Бездна")
    await create_subset(session, "этап-1", reachable=[aurora, fury], unreachable=[excluded])

    from_repository = [
        m.source_id for m in await ReachableSubsetRepository(session).members("этап-1")
    ]
    body = (await client.get("/sources/reachable-subset/этап-1")).json()
    from_endpoint = [uuid.UUID(m["source_id"]) for m in body["members"]]

    assert from_repository == from_endpoint
    # И порядок именно тот, что обещан обоими докстрингами: достижимые первыми,
    # затем по имени. Утверждение поимённое — совпадение двух чтений само по
    # себе прошло бы и при двух ОДИНАКОВО неверных порядках.
    assert [m["name"] for m in body["members"]] == ["Аврора", "Ярость", "Бездна"]


async def test_the_overall_block_describes_the_window_even_when_the_list_is_cut_by_limit(
    client, session: AsyncSession
):
    """`limit` режет СПИСОК, а не окно: блок `overall` обязан остаться общей
    метрикой всего окна.

    Сцена заведена по измерению, а не по опасению. Мутация «считать `overall`
    сложением урезанной выдачи» ВЫЖИЛА на первом круге починки: ни один тест не
    передавал `limit` этому эндпоинту, и свойство, обещанное докстрингом,
    держалось одним лишь докстрингом. Цена молчания прямая — приёмочный отчёт,
    в котором общая доля посчитана по верхушке списка, то есть по самым кривым
    источникам, и потому завышена.

    Числа различают обе реализации: у кривого 8 из 10, у здорового 0 из 40,
    вместе 8 из 50 = 0.16. Сложение одной лишь первой строки дало бы 0.8.
    """
    broken = await make_source(session, "https://broken.example/", name="кривой")
    healthy = await make_source(session, "https://healthy.example/", name="здоровый")
    await failed_group_decisions(session, broken, generic=8, specific=2)
    await failed_group_decisions(session, healthy, generic=0, specific=40)

    body = (
        await client.get(
            "/metrics/generic-outcome-share/by-source", params={**_WIDE_WINDOW, "limit": 1}
        )
    ).json()

    assert [r["source_name"] for r in body["sources"]] == ["кривой"]
    assert (body["overall"]["generic"], body["overall"]["total"]) == (8, 50)
    assert body["overall"]["share"] == 0.16
    # И сумма урезанного списка с ним НЕ сходится — это не дефект, а смысл
    # `limit`: обрезан список, окно не тронуто.
    assert sum(r["total"] for r in body["sources"]) != body["overall"]["total"]
