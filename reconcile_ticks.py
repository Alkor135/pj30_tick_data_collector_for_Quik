r"""Сверяет сделки текущей сессии из QUIK с недельными SQLite и ставит пропуски в очередь.

Снимок готовит reconcile_ticks.lua. Сверка открывает базы для чтения, сообщает
о расхождениях и передаёт отсутствующие сделки в штатный spool. Режим --scheduled
ждёт первый снимок, затем завершается после каждой отдельной попытки Планировщика.
Режим --watch выполняет почасовые проверки внутри одного процесса.

Для задачи Windows: .\.venv\Scripts\python.exe .\reconcile_ticks.py --scheduled
В постоянном процессе: .\.venv\Scripts\python.exe .\reconcile_ticks.py --watch
Разовый запрос к QUIK: .\.venv\Scripts\python.exe .\reconcile_ticks.py --once
Отдельный прогон: .\.venv\Scripts\python.exe .\reconcile_ticks.py --snapshot C:\ticks\snapshot.tsv --spool-dir C:\ticks\spool --data-dir C:\ticks\data
"""

import argparse
from contextlib import closing
from datetime import datetime, time, timedelta
from hashlib import sha256
from pathlib import Path
import re
import sqlite3
import sys
from time import monotonic, sleep
from uuid import uuid4

from collect_ticks import (
    DEFAULT_DATA_DIR, DEFAULT_SPOOL_DIR, LEGACY_COLUMNS, REPAIR_PREFIX, TICK_COLUMNS, UNIX_EPOCH_MSK,
    iter_trade_rows, lock_path, migrate_exchange_time, read_batch, read_only_uri, to_unix_microseconds,
)


ROOT = Path(__file__).resolve().parent
EXCHANGE_DIR = DEFAULT_SPOOL_DIR / "reconcile"
REPORT_PATH = ROOT / "logs" / "reconcile_ticks.log"
INTERVAL = 3600
PACKET_ROWS = 2000
SNAPSHOT_STATUS = {
    "offline": "QUIK не подключён к серверу",
    "waiting": "в QUIK ещё нет сделок или справочник контрактов не готов",
    "changed": "таблица QUIK была сброшена или заменена во время чтения",
    "incomplete": "для части сделок в QUIK нет времени или даты экспирации",
    "error": "QLua не смогла прочитать данные или сохранить снимок",
}
SNAPSHOT_READY = {
    "ready": "",
    "ready_ri": "Семейство MIX пропущено · неполные данные о контрактах или сделках в QUIK",
    "ready_mx": "Семейство RTS пропущено · неполные данные о контрактах или сделках в QUIK",
}
STAGING_SQL = """
CREATE TABLE source (
    code TEXT NOT NULL, ts INTEGER NOT NULL, num INTEGER NOT NULL,
    price REAL NOT NULL, qty INTEGER NOT NULL, flags INTEGER NOT NULL,
    PRIMARY KEY (code, num, ts, price, qty, flags)
) WITHOUT ROWID;
CREATE TABLE existing (
    code TEXT NOT NULL, ts INTEGER NOT NULL, num INTEGER NOT NULL,
    price REAL NOT NULL, qty INTEGER NOT NULL, flags INTEGER NOT NULL,
    queued INTEGER NOT NULL,
    PRIMARY KEY (code, num, ts)
) WITHOUT ROWID;
"""
CLASSIFY_SQL = """
CREATE TEMP TABLE results AS
WITH identities AS (
    SELECT code, num, COUNT(*) AS versions FROM source GROUP BY code, num
)
SELECT s.*, CASE
    WHEN i.versions > 1 THEN 'неоднозначная сделка в QUIK'
    WHEN EXISTS (
        SELECT 1 FROM existing AS other WHERE other.code = s.code AND other.num = s.num AND other.ts <> s.ts
    ) THEN 'возможный дубль'
    WHEN e.ts IS NULL THEN 'отсутствует'
    WHEN e.price <> s.price OR e.qty <> s.qty OR e.flags <> s.flags THEN 'расхождение полей'
    WHEN e.queued = 1 THEN 'в очереди'
    ELSE 'совпадает'
END AS outcome
FROM source AS s
JOIN identities AS i ON i.code = s.code AND i.num = s.num
LEFT JOIN existing AS e ON e.code = s.code AND e.num = s.num AND e.ts = s.ts;
"""


class SnapshotUnavailable(Exception):
    """Обозначает временную недоступность подходящего снимка QUIK."""


def exchange_datetime(microseconds):
    """Возвращает биржевую дату и время МСК для метки microseconds в микросекундах Unix."""
    return UNIX_EPOCH_MSK + timedelta(microseconds=microseconds)


def snapshot_header(stream):
    """Читает заголовок двоичного потока stream и возвращает идентификатор запроса и статус."""
    line = stream.readline(128)
    if not re.fullmatch(rb"[0-9a-f]{32}\t[a-z_]+\r?\n", line):
        raise ValueError("некорректный заголовок снимка QUIK")
    return line.decode("ascii").split()


def load_existing(staging, data_dir, spool):
    """Копирует в staging сделки за даты снимка из очереди spool и недельных баз data_dir."""
    first, last = staging.execute("SELECT MIN(ts), MAX(ts) FROM source").fetchone()
    start = datetime.combine(exchange_datetime(first).date(), time.min) - timedelta(seconds=1)
    stop = datetime.combine(exchange_datetime(last).date() + timedelta(days=1), time.min) + timedelta(seconds=1)
    start_us, stop_us = to_unix_microseconds(start), to_unix_microseconds(stop)
    codes = {code for (code,) in staging.execute("SELECT DISTINCT code FROM source")}
    # Импортёр удаляет пакет после фиксации. Чтение базы после очереди учитывает исчезнувшие пакеты.
    for package in sorted(spool.glob("*.tsv")):
        try:
            batch = read_batch(package)
        except (FileNotFoundError, ValueError):
            continue
        staging.executemany(
            "INSERT OR IGNORE INTO existing VALUES (?, ?, ?, ?, ?, ?, 1)",
            (row for rows in batch.values() for row in rows
             if row[0] in codes and start_us <= row[1] < stop_us),
        )

    for code in codes:
        monday = start.date() - timedelta(days=start.weekday())
        while monday < stop.date():
            path = data_dir / f"ticks_{monday.isoformat()}.sqlite"
            monday += timedelta(days=7)
            if not path.exists():
                continue
            with closing(sqlite3.connect(read_only_uri(path), uri=True, timeout=5)) as active:
                active.execute("BEGIN")
                columns = tuple(row[1] for row in active.execute("PRAGMA table_info(trades)"))
                if columns == TICK_COLUMNS:
                    rows = active.execute(
                        """SELECT contract_code, exchange_ts_us, trade_num, price, qty, flags FROM trades
                           WHERE contract_code = ? AND exchange_ts_us >= ? AND exchange_ts_us < ?""",
                        (code, start_us, stop_us),
                    )
                elif columns == LEGACY_COLUMNS:
                    active.create_function("msk_to_unix_us", 1, migrate_exchange_time)
                    rows = active.execute(
                        """SELECT contract_code, msk_to_unix_us(exchange_ts), trade_num, price, qty, flags FROM trades
                           WHERE contract_code = ? AND exchange_ts >= ? AND exchange_ts < ?""",
                        (code, start.isoformat(timespec="microseconds"), stop.isoformat(timespec="microseconds")),
                    )
                else:
                    raise ValueError(f"{path.name}: неизвестная схема таблицы trades")
                staging.executemany("INSERT OR REPLACE INTO existing VALUES (?, ?, ?, ?, ?, ?, 0)", rows)


def encode_batch(rows):
    """Преобразует строки rows в двоичный TSV для действующего импортёра SQLite."""
    lines = []
    for code, microseconds, number, price, qty, flags in rows:
        stamp = exchange_datetime(microseconds).isoformat(timespec="microseconds")
        lines.append(f"SPBFUT\t{code}\t{stamp}\t{number}\t{price}\t{qty}\t{flags}\n")
    return "".join(lines).encode("ascii")


def publish_missing(staging, spool):
    """Публикует только отсутствующие сделки из staging в spool и возвращает число новых и ожидающих строк."""
    missing = staging.execute(
        """SELECT code, ts, num, price, qty, flags FROM results WHERE outcome = 'отсутствует'
           ORDER BY code, ts, num"""
    )
    queued = 0
    pending = staging.execute("SELECT COUNT(*) FROM results WHERE outcome = 'в очереди'").fetchone()[0]
    while rows := missing.fetchmany(PACKET_ROWS):
        body = encode_batch(rows)
        spool.mkdir(parents=True, exist_ok=True)
        target = spool / f"{REPAIR_PREFIX}{sha256(body).hexdigest()}.tsv"
        if target.exists():
            pending += len(rows)
            continue
        temporary = target.with_suffix(".part")
        try:
            temporary.write_bytes(body)
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
        queued += len(rows)
    return queued, pending


def summarize(staging):
    """Возвращает сводку из staging по контрактам и до 50 примеров расхождений."""
    groups = staging.execute(
        """SELECT code, outcome, COUNT(*), MIN(ts), MAX(ts) FROM results
           GROUP BY code, outcome ORDER BY code, outcome"""
    )
    lines = [
        f"{code} · {outcome} · {count} · {format_stamp(first)} — {format_stamp(last)} МСК"
        for code, outcome, count, first, last in groups
    ]
    for code, outcome, number, stamp in staging.execute(
        """SELECT code, outcome, num, ts FROM results WHERE outcome NOT IN ('совпадает', 'отсутствует', 'в очереди')
           ORDER BY code, ts, num LIMIT 50"""
    ):
        lines.append(f"{code} · {outcome} · № {number} · {format_stamp(stamp)} МСК")
    return lines


def format_stamp(stamp):
    """Форматирует биржевую метку stamp для отчёта с шестью знаками дробной части."""
    return exchange_datetime(stamp).isoformat(sep=" ", timespec="microseconds")


def reconcile(snapshot, data_dir, spool, expected_token=None):
    """Сверяет готовый snapshot с data_dir, публикует пропуски в spool и возвращает отчёт."""
    with closing(sqlite3.connect("")) as staging, snapshot.open("rb") as source:
        token, status = snapshot_header(source)
        if expected_token is not None and token != expected_token:
            raise SnapshotUnavailable("снимок относится к другому запросу")
        if status not in SNAPSHOT_READY:
            raise SnapshotUnavailable(SNAPSHOT_STATUS.get(status, "неизвестный статус снимка QUIK"))
        staging.executescript(STAGING_SQL)
        staging.executemany(
            "INSERT OR IGNORE INTO source VALUES (?, ?, ?, ?, ?, ?)",
            (row for _, row in iter_trade_rows(source, snapshot, first_line=2)),
        )
        if not staging.execute("SELECT 1 FROM source LIMIT 1").fetchone():
            raise SnapshotUnavailable("в снимке QUIK нет сделок выбранных контрактов")
        load_existing(staging, data_dir, spool)
        staging.executescript(CLASSIFY_SQL)
        lines = summarize(staging)
        if SNAPSHOT_READY[status]:
            lines.insert(0, SNAPSHOT_READY[status])
        queued, pending = publish_missing(staging, spool)
        return "\n".join([*lines, f"Передано в очередь {queued} · уже в очереди {pending}"])


def request_snapshot(directory, timeout):
    """Посылает Lua запрос через directory и ждёт до timeout секунд снимок с тем же идентификатором."""
    request = directory / "request.txt"
    temporary = request.with_suffix(".part")
    snapshot = directory / "snapshot.tsv"
    token = uuid4().hex
    try:
        temporary.write_text(token + "\n", encoding="ascii")
        temporary.replace(request)
        deadline = monotonic() + timeout
        while monotonic() < deadline:
            try:
                with snapshot.open("rb") as stream:
                    response_token, status = snapshot_header(stream)
            except FileNotFoundError:
                pass
            else:
                if response_token == token:
                    if status not in SNAPSHOT_READY:
                        raise SnapshotUnavailable(SNAPSHOT_STATUS.get(status, "неизвестный статус снимка QUIK"))
                    return snapshot, token
            sleep(0.25)
        raise SnapshotUnavailable("QUIK не ответил на запрос снимка за отведённое время")
    finally:
        request.unlink(missing_ok=True)
        temporary.unlink(missing_ok=True)


def write_report(message):
    """Перезаписывает единый ограниченный по размеру отчёт текстом message и временем проверки."""
    stamp = datetime.now().astimezone().isoformat(sep=" ", timespec="seconds")
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    temporary = REPORT_PATH.with_suffix(".tmp")
    try:
        temporary.write_text(f"[{stamp}]\n{message[:16000]}\n", encoding="utf-8")
        temporary.replace(REPORT_PATH)
    finally:
        temporary.unlink(missing_ok=True)


def attempt_reconciliation(args):
    """Запрашивает и сверяет один снимок. Возвращает код и отчёт, код None означает ожидание данных."""
    try:
        snapshot, token = request_snapshot(args.exchange_dir, args.timeout)
        return 0, reconcile(snapshot, args.data_dir, args.spool_dir, token)
    except SnapshotUnavailable as error:
        return None, f"Сверка отложена · {error}"
    except (OSError, sqlite3.Error, ValueError) as error:
        return 1, f"Ошибка сверки · {error}"


def run_scheduled(args):
    """Ждёт первый доступный снимок, затем выполняет одну попытку на запуск и возвращает код."""
    ready = args.exchange_dir / ".schedule-ready"
    first = not ready.exists()
    previous_message = None
    while True:
        result, message = attempt_reconciliation(args)
        if not first or message != previous_message:
            write_report(message)
            previous_message = message
        if result == 0:
            if first:
                ready.touch()
            return 0
        if result is not None or not first:
            return result or 0
        sleep(5)


def watch(args):
    """Ждёт старта QUIK по args, затем выполняет сверку каждый час с отчётом по последней попытке."""
    first = True
    previous_message = None
    while True:
        started = monotonic()
        result, message = attempt_reconciliation(args)
        if result == 0:
            first = False
        if not first or message != previous_message:
            write_report(message)
            previous_message = message
        sleep(5 if first else max(0, INTERVAL - (monotonic() - started)))


def main():
    """Читает параметры командной строки, запускает выбранный режим и возвращает код завершения."""
    parser = argparse.ArgumentParser(description="Сверка и догрузка тиков RTS и MIX из QUIK.")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--scheduled", action="store_true", help="режим ежечасной задачи Windows")
    mode.add_argument("--watch", action="store_true", help="выполнять сверку каждый час в одном процессе")
    mode.add_argument("--once", action="store_true", help="один раз запросить снимок у QUIK")
    mode.add_argument("--snapshot", type=Path, help="использовать ранее сохранённый снимок")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR, help="каталог недельных баз")
    parser.add_argument("--spool-dir", type=Path, default=DEFAULT_SPOOL_DIR, help="каталог пакетов для импорта")
    parser.add_argument("--exchange-dir", type=Path, default=EXCHANGE_DIR, help="каталог обмена снимками с Lua")
    parser.add_argument("--timeout", type=int, default=180, help="секунды ожидания одного снимка")
    args = parser.parse_args()
    if args.timeout <= 0:
        parser.error("--timeout должен быть положительным")
    if (args.watch or args.scheduled) and args.timeout >= INTERVAL:
        parser.error("--timeout для почасовой сверки должен быть меньше часа")

    try:
        args.exchange_dir.mkdir(parents=True, exist_ok=True)
        with lock_path(args.exchange_dir / ".reconcile.lock"):
            if args.scheduled:
                return run_scheduled(args)
            if args.watch:
                watch(args)
            elif args.snapshot:
                print(reconcile(args.snapshot, args.data_dir, args.spool_dir))
            else:
                snapshot, token = request_snapshot(args.exchange_dir, args.timeout)
                print(reconcile(snapshot, args.data_dir, args.spool_dir, token))
    except KeyboardInterrupt:
        return 0
    except (OSError, sqlite3.Error, RuntimeError, SnapshotUnavailable, ValueError) as error:
        print(f"Сверка не завершена · {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
