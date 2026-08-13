"""Сторож потолка времени сюиты: сам механизм возврата и ПОЛНОТА его применения.

ЗАЩИТА ЗДЕСЬ МЕСТНАЯ, И ЭТО НЕ КОМПРОМИСС. `acceptance_run.main` в своём
`finally` обнуляет `ITIMER_REAL`, а `install_time_bomb` перехватывает `SIGALRM`
— тем же таймером и тем же сигналом pytest-timeout сторожит потолок теста. Сюите
вернуть своё может только код, стоящий ВОКРУГ самого разоружающего вызова:
попытка накрыть всё автоиспользуемой фикстурой корневого `conftest.py` была
сделана и снята по зонду — она не успевает вмешаться ни в зависшее тело теста,
ни в зависший teardown обычной фикстуры (числа и разбор — в
`tests/process_alarm.py`).

ОТСЮДА ВТОРАЯ ПОЛОВИНА СТОРОЖА. Раз защита пишется руками у каждого вызова, её
слабое место — забывчивость: сцена, заведённая завтра в другом каталоге, вернёт
дыру молча. Поэтому здесь сторожится не только механизм, но и ПОЛНОТА — разбором
синтаксиса ВСЕГО дерева `tests/`, а не доверием к автору. Забытая обёртка
краснеет здесь, с именем файла и номером строки, а не повисшим прогоном.

ЧТО ИМЕННО СТОРОЖИТСЯ, ЧЕТЫРЬМЯ РАЗНЫМИ УТВЕРЖДЕНИЯМИ:

1. **механизм** — что `keeping_the_process_alarm` возвращает оба состояния
   после кода, который их снёс;
2. **обратная половина механизма** — что он возвращает то, что БЫЛО, а не
   взводит таймер по своему усмотрению;
3. **полнота** — что каждый вызов разоружающего кода в дереве `tests/` стоит
   внутри обёртки;
4. **зрячесть самого разбора, двумя сценами** — что он видит оба способа
   назвать этот код и что он отличает обёрнутый вызов от голого. Без них сцена
   полноты зелена оттого, что не нашла ничего или сочла обёрнутым всё подряд, —
   то есть сторожит пустоту, оставаясь при этом уверенно зелёной.

ПОЧЕМУ СТОРОЖА ПОЛНОТЫ НЕ СДЕЛАТЬ ЧЕРЕЗ СОСЕДНИЙ ТЕСТ. Первым побуждением было:
один тест снимает потолок, следующий проверяет, что тот на месте. Так не
работает, и это проверено прогоном, а не выведено: pytest-timeout взводит таймер
ЗАНОВО на каждом тесте, и соседний видит свои честные тридцать секунд
независимо от того, что натворил предыдущий. Отсюда и настоящий радиус дыры:
страдает не соседний тест, а хвост текущего вместе с его teardown — то есть то
место, где повисший цикл некому остановить.
"""

from __future__ import annotations

import ast
import dataclasses
import signal
from pathlib import Path

import pytest
from acceptance_run import install_time_bomb
from process_alarm import keeping_the_process_alarm

SENTINEL_S = 120.0
"""Остаток сторожевого таймера сцены: заведомо больше её длительности (доли
секунды) и заведомо отличим от нуля, который остаётся после чужого снятия."""

TESTS_ROOT = Path(__file__).parent
"""Корень разбираемого дерева. Берётся от `__file__`, а не пишется строкой:
переехавший файл обязан сторожить своё дерево, а не отсутствующее."""

DISARMING_NAMES = frozenset({"main", "install_time_bomb"})
"""Что в `acceptance_run` разоружает потолок сюиты. `install_time_bomb` — своим
обработчиком `SIGALRM`, `main` — обнулением `ITIMER_REAL` в `finally`. Прочие
имена модуля сигналов не трогают, и требовать обёртку вокруг них незачем."""

WRAPPER_NAME = "keeping_the_process_alarm"
"""Имя обёртки. Совпадает с импортом этого же файла — сцена ниже проверяет свой
собственный вызов `install_time_bomb` наравне с чужими."""


def _sentinel_alarm(_signum: int, _frame: object) -> None:
    """Обработчик-метка: по нему сцена узнаёт СВОЙ `SIGALRM` среди чужих.

    Сработать не должен ни разу — таймер взводится на две минуты вперёд и
    снимается в `finally`, — а сработав, обязан сказать об этом громко."""
    raise AssertionError("сторожевой таймер сцены сработал: сцена шла дольше, чем задумано")


@dataclasses.dataclass(frozen=True)
class _CallSite:
    """Найденный разбором вызов разоружающего кода."""

    path: Path
    lineno: int
    name: str
    """Как он назван в исходнике: `acceptance_run.main` или голое
    `install_time_bomb`. Хранится, потому что по нему сцена зрячести различает
    два способа импорта."""
    wrapped: bool

    def __str__(self) -> str:
        return f"{self.path}:{self.lineno} — {self.name}(...)"


def _names_the_disarming_code_goes_by(tree: ast.Module) -> tuple[frozenset[str], frozenset[str]]:
    """Под какими именами ЭТОТ модуль видит разоружающий код.

    Два способа, и оба живые в дереве: `import acceptance_run` плюс
    `acceptance_run.main(...)` (так зовут сцены приёмочного прогона) и
    `from acceptance_run import install_time_bomb` плюс голый вызов (так зовёт
    этот файл). Псевдонимы (`as`) учитываются: разбор идёт по тому, что реально
    написано, а не по тому, что принято писать.
    """
    module_aliases: set[str] = set()
    bare_aliases: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            module_aliases.update(
                alias.asname or alias.name for alias in node.names if alias.name == "acceptance_run"
            )
        elif isinstance(node, ast.ImportFrom) and node.module == "acceptance_run":
            bare_aliases.update(
                alias.asname or alias.name for alias in node.names if alias.name in DISARMING_NAMES
            )
    return frozenset(module_aliases), frozenset(bare_aliases)


def _spans_covered_by_the_wrapper(tree: ast.Module) -> list[tuple[int, int]]:
    """Строки, накрытые телом `with keeping_the_process_alarm():`.

    Мерится ТЕЛО оператора, а не он целиком: строка с самим `with` под защитой
    ещё не находится, и вызов, приписанный к ней, был бы засчитан зря.
    """
    spans: list[tuple[int, int]] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.With | ast.AsyncWith):
            continue
        opens = any(
            isinstance(item.context_expr, ast.Call)
            and _called_name(item.context_expr.func) == WRAPPER_NAME
            for item in node.items
        )
        if opens:
            body = node.body
            spans.append((body[0].lineno, body[-1].end_lineno or body[-1].lineno))
    return spans


def _called_name(func: ast.expr) -> str | None:
    """Последнее звено имени вызываемого: `f` у `f()`, `f` у `mod.f()`."""
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def _call_sites_in(path: Path) -> list[_CallSite]:
    """Все вызовы разоружающего кода в одном файле, с отметкой «под обёрткой».

    Разбор синтаксический, а не текстовый, и это существенно: в
    `tests/bootstrap/test_acceptance_run.py` лежит строковый литерал с
    `acceptance_run.install_time_bomb(1.0)` — исходник ребёнка, который сцена
    запускает ОТДЕЛЬНЫМ процессом. Обёртка ему не нужна и не помогла бы (там
    бомба обязана сработать), а `grep` потребовал бы её и был бы неправ.
    """
    tree = ast.parse(path.read_text(encoding="utf-8"))
    module_aliases, bare_aliases = _names_the_disarming_code_goes_by(tree)
    spans = _spans_covered_by_the_wrapper(tree)

    sites: list[_CallSite] = []
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        func = node.func
        if (
            isinstance(func, ast.Attribute)
            and isinstance(func.value, ast.Name)
            and func.value.id in module_aliases
            and func.attr in DISARMING_NAMES
        ):
            name = f"{func.value.id}.{func.attr}"
        elif isinstance(func, ast.Name) and func.id in bare_aliases:
            name = func.id
        else:
            continue
        wrapped = any(start <= node.lineno <= end for start, end in spans)
        sites.append(_CallSite(path=path, lineno=node.lineno, name=name, wrapped=wrapped))
    return sites


def _call_sites_in_the_whole_tree() -> list[_CallSite]:
    """Всё дерево `tests/`, а не свой каталог: полнота на то и полнота."""
    sites: list[_CallSite] = []
    for path in sorted(TESTS_ROOT.rglob("*.py")):
        sites.extend(_call_sites_in(path))
    return sites


def test_the_process_alarm_comes_back_after_code_that_disarmed_it() -> None:
    """МЕХАНИЗМ. Сцена ставит СВОЙ обработчик и СВОЙ таймер, отдаёт управление
    настоящему `install_time_bomb` — тому самому коду, который в бою
    перехватывает `SIGALRM` и взводит собственную бомбу, — и после выхода из
    контекста требует обратно оба состояния.

    Бомба здесь настоящая, а не подменённая: подменённая `SIGALRM` не трогает
    вовсе, и половина утверждения про обработчик оказалась бы пустой. Взводится
    она на час, а сцена длится доли секунды, так что сработать ей не на чем.

    Уберите возврат обработчика — на `SIGALRM` останется `detonate`, то есть
    `os._exit(2)` на месте потолка сюиты. Уберите возврат таймера — падает не
    «потолок выключен», а «возврат ПРОДЛИЛ потолок»: внутри контекста бомба
    взвелась на 3600 с, и без восстановления остаток равен им, а не нулю.
    """
    previous = signal.signal(signal.SIGALRM, _sentinel_alarm)
    signal.setitimer(signal.ITIMER_REAL, SENTINEL_S)
    try:
        with keeping_the_process_alarm():
            install_time_bomb(3600.0)
        left, _ = signal.getitimer(signal.ITIMER_REAL)
        handler = signal.getsignal(signal.SIGALRM)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0.0)
        signal.signal(signal.SIGALRM, previous)

    assert handler is _sentinel_alarm, (
        f"на SIGALRM остался чужой обработчик ({handler!r}): "
        "потолок сюиты подменён, и первый же таймаут вместо красного теста "
        "выйдет из процесса через os._exit"
    )
    assert left > 0.0, "таймер не возвращён: потолок времени сюиты выключен на хвост теста"
    assert left <= SENTINEL_S, (
        f"возврат ПРОДЛИЛ потолок ({left:.1f} с при обещанных {SENTINEL_S:.1f} с): "
        "сюите обещаны тридцать секунд на тест, а не тридцать секунд после каждого вызова"
    )


@pytest.mark.parametrize("disarm", [True, False], ids=["таймер снесли", "таймер не трогали"])
def test_the_guard_returns_the_alarm_only_when_there_was_one(disarm: bool) -> None:
    """Обратная половина механизма: контекст возвращает то, что БЫЛО, а не
    взводит таймер по своему усмотрению.

    Без неё код, безусловно взводящий таймер на выходе, прошёл бы сцену выше —
    и тихо дарил бы каждому тесту, который ничего не трогал, лишний потолок из
    ниоткуда. Здесь таймера нет вовсе, и после контекста его тоже не должно
    быть, снимал его кто-нибудь внутри или нет.
    """
    previous = signal.signal(signal.SIGALRM, _sentinel_alarm)
    signal.setitimer(signal.ITIMER_REAL, 0.0)
    try:
        with keeping_the_process_alarm():
            if disarm:
                signal.setitimer(signal.ITIMER_REAL, 0.0)
        left, _ = signal.getitimer(signal.ITIMER_REAL)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0.0)
        signal.signal(signal.SIGALRM, previous)

    assert left == 0.0, (
        f"контекст взвёл таймер, которого не было ({left!r}): "
        "возврат обязан восстанавливать прежнее состояние, а не выдумывать своё"
    )


def test_every_call_that_disarms_the_process_alarm_is_wrapped() -> None:
    """ПОЛНОТА, и она же — единственное, что здесь заменяет забытую фикстуру.

    Утверждение не про механизм, а про то, что механизм применён ВЕЗДЕ: во всём
    дереве `tests/` нет вызова `acceptance_run.main` или `install_time_bomb`,
    стоящего вне `with keeping_the_process_alarm():`. Сцена, заведённая завтра в
    другом каталоге и забывшая обёртку, краснеет здесь — с именем файла и
    номером строки, — а не повисшим на минуты чужим прогоном.

    Почему сторожить приходится именно так. Дыра ничего после себя не
    оставляет: снятый потолок не виден ни по коду возврата, ни по выводу, а
    проявляется тем, что зависший хвост теста и его teardown некому прервать.
    Проверить это исполнением нельзя — пришлось бы зависать по-настоящему, — а
    разбором исходника можно и дёшево.

    Уберите `with keeping_the_process_alarm():` вокруг вызова `main` в
    `_run_main` — сцена назовёт эту строку.
    """
    unwrapped = [site for site in _call_sites_in_the_whole_tree() if not site.wrapped]

    assert not unwrapped, (
        "вызов, снимающий потолок времени сюиты, стоит без обёртки "
        f"{WRAPPER_NAME}:\n  " + "\n  ".join(str(site) for site in unwrapped) + "\n"
        "после такого вызова хвост теста и весь его teardown идут без потолка — "
        "ровно та дыра, из-за которой 12.08.2026 зациклившийся pytest дорос до "
        "122 ГиБ и уронил машину"
    )


def test_the_scan_sees_both_ways_a_scene_can_name_the_disarming_code() -> None:
    """ЗРЯЧЕСТЬ РАЗБОРА. Сцена полноты выше зелена и тогда, когда разбор не
    нашёл НИЧЕГО, — а ослепить его можно молча: сменой имени в
    `DISARMING_NAMES`, потерей одной из двух веток поиска, переездом дерева.

    Поэтому здесь утверждается, что разбор видит оба живых способа назвать этот
    код: через модуль (`acceptance_run.main(...)` — так зовут сцены приёмочного
    прогона) и голым именем из `from`-импорта (`install_time_bomb(...)` — так
    зовёт этот файл). Обе формы ищутся разными ветками разбора, и утверждение
    ловит потерю любой из них.
    """
    sites = _call_sites_in_the_whole_tree()
    forms = {site.name for site in sites}

    assert "acceptance_run.main" in forms, (
        "разбор не нашёл ни одного вызова acceptance_run.main через модуль: "
        f"сцена полноты сторожит пустоту (найдено всего {len(sites)} вызовов: {sorted(forms)})"
    )
    assert "install_time_bomb" in forms, (
        "разбор не нашёл голого вызова install_time_bomb из from-импорта — "
        f"того самого, что стоит в этом файле (найдено: {sorted(forms)})"
    )


_TWO_CALLS_ONE_WRAPPED = """
import acceptance_run
from acceptance_run import install_time_bomb
from process_alarm import keeping_the_process_alarm


def wrapped() -> None:
    with keeping_the_process_alarm():
        acceptance_run.main([])


def bare() -> None:
    install_time_bomb(1.0)
"""
"""Образец на две строки: одна под обёрткой, одна без. Разбирается, но никогда
не исполняется — вызывать в сюите настоящую бомбу ради проверки разбора незачем."""


def test_the_scan_tells_a_wrapped_call_from_a_bare_one(tmp_path: Path) -> None:
    """ЗРЯЧЕСТЬ РАЗБОРА, вторая половина: он различает обёрнутый вызов и голый.

    Без этой сцены разбор, объявляющий обёрнутым ВСЁ подряд, прошёл бы сцену
    полноты идеально зелёным — и был бы сторожем ровно ничего. Здесь ему
    подсовывается образец, где заведомо есть и то, и другое, и требуется, чтобы
    он назвал голым ровно одну строку — ту самую.

    Образец лежит в `tmp_path`, а не в дереве `tests/`: попав туда, он уронил бы
    сцену полноты по-настоящему, и обе сцены сторожили бы уже собственный
    реквизит.
    """
    sample = tmp_path / "sample_module.py"
    sample.write_text(_TWO_CALLS_ONE_WRAPPED, encoding="utf-8")

    found = {(site.name, site.wrapped) for site in _call_sites_in(sample)}

    assert ("acceptance_run.main", True) in found, (
        f"вызов внутри with keeping_the_process_alarm() не признан обёрнутым (найдено: "
        f"{sorted(found)}): разбор либо не увидел его вовсе, либо считает голым всё подряд — "
        "во втором случае сцена полноты краснела бы на исправном дереве"
    )
    assert ("install_time_bomb", False) in found, (
        f"голый вызов не признан голым (найдено: {sorted(found)}): если разбор считает "
        "обёрнутым всё подряд, сцена полноты зелена при любом состоянии дерева и не "
        "сторожит ничего"
    )
