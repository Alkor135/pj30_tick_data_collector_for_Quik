r"""Сохраняет обезличенные сделки ближайших фьючерсов RTS и MIX из QUIK.

Читает готовые пакеты основного экспорта и сверки из папки spool и добавляет их в SQLite.
Каждая база содержит сделки за календарную неделю по биржевому времени МСК.
Время хранится целым числом микросекунд с начала эпохи Unix в UTC.
Недельная база старого формата обновляется при первой записи в неё.
Импорт проверяет возможные дубли рядом с уже догруженными тиками.
Пакет удаляется только после фиксации записей во всех затронутых базах.
Сводка о новых сделках содержит локальное время обработки.

Постоянный сбор: .\.venv\Scripts\python.exe .\collect_ticks.py
Разовый импорт: .\.venv\Scripts\python.exe .\collect_ticks.py --once
Другой каталог баз: .\.venv\Scripts\python.exe .\collect_ticks.py --data-dir C:\data_quote\tick_data
"""

import argparse
from collections import defaultdict
from contextlib import closing, contextmanager
from datetime import datetime, timedelta
import math
import msvcrt
from pathlib import Path
import re
import sqlite3
import sys
from time import sleep

DEFAULT_DATA_DIR = Path(r"C:\data_quote\tick_data")
DEFAULT_SPOOL_DIR = Path(__file__).resolve().parent / "spool"
CONTRACT_PATTERN = re.compile(r"(?:RI|MX)[FGHJKMNQUVXZ][0-9]")
UNIX_EPOCH_MSK = datetime(1970, 1, 1, 3)
MICROSECOND = timedelta(microseconds=1)
TICK_COLUMNS = ("contract_code", "exchange_ts_us", "trade_num", "price", "qty", "flags")
REPAIR_PREFIX = "reconcile-"
LEGACY_COLUMNS = ("family", "class_code", "contract_code", "exchange_ts", "trade_num", "price", "qty", "flags")
TABLE_SQL = """
CREATE TABLE {name} (
    contract_code TEXT NOT NULL,
    exchange_ts_us INTEGER NOT NULL,
    trade_num INTEGER NOT NULL,
    price REAL NOT NULL,
    qty INTEGER NOT NULL,
    flags INTEGER NOT NULL,
    PRIMARY KEY (contract_code, exchange_ts_us, trade_num)
) STRICT, WITHOUT ROWID
"""
INSERT_SQL = """
INSERT INTO trades (contract_code, exchange_ts_us, trade_num, price, qty, flags)
VALUES (?, ?, ?, ?, ?, ?)
ON CONFLICT (contract_code, exchange_ts_us, trade_num) DO NOTHING
"""
REPAIR_KEYS_SQL = """
CREATE TABLE IF NOT EXISTS backfilled_trades (
    contract_code TEXT NOT NULL,
    trade_num INTEGER NOT NULL,
    exchange_ts_us INTEGER NOT NULL,
    PRIMARY KEY (contract_code, trade_num, exchange_ts_us)
) STRICT, WITHOUT ROWID
"""
DAY_US = timedelta(days=1) // MICROSECOND
SECOND_US = timedelta(seconds=1) // MICROSECOND
MIDNIGHT_US = -3 * 3600 * SECOND_US


def parse_exchange_time(text):
    """Преобразует метку text из QUIK в биржевое время МСК без смещения в объекте."""
    timestamp = datetime.fromisoformat(text)
    if timestamp.tzinfo is not None or timestamp.isoformat(timespec="microseconds") != text:
        raise ValueError("ожидалось биржевое время в формате YYYY-MM-DDTHH:MM:SS.ffffff")
    return timestamp


def to_unix_microseconds(timestamp):
    """Переводит локальное время timestamp из МСК (UTC+3) в целые микросекунды Unix."""
    return (timestamp - UNIX_EPOCH_MSK) // MICROSECOND


def trade_day_start(stamp):
    """Возвращает начало календарного дня МСК для метки stamp в микросекундах Unix."""
    return (stamp - MIDNIGHT_US) // DAY_US * DAY_US + MIDNIGHT_US


def read_only_uri(path):
    """Возвращает SQLite URI только для чтения файла path, в том числе для UNC-пути."""
    uri = path.resolve().as_uri()
    if not uri.startswith("file:///"):
        uri = "file:////" + uri.removeprefix("file://")
    return uri + "?mode=ro"


def migrate_exchange_time(text):
    """Возвращает целочисленное время Unix для текстовой метки text из прежней SQLite."""
    return to_unix_microseconds(parse_exchange_time(text))


def prepare_trade_table(connection):
    """Создаёт таблицу сделок или переводит прежнюю схему в новый формат одной транзакцией."""
    columns = tuple(row[1] for row in connection.execute("PRAGMA table_info(trades)"))
    if not columns:
        connection.execute(TABLE_SQL.format(name="trades"))
        return
    if columns == TICK_COLUMNS:
        return
    if columns != LEGACY_COLUMNS:
        raise sqlite3.OperationalError("Неизвестная схема таблицы trades")

    connection.create_function("msk_to_unix_us", 1, migrate_exchange_time, deterministic=True)
    with connection:
        connection.execute("BEGIN IMMEDIATE")
        connection.execute(TABLE_SQL.format(name="trades_migrated"))
        connection.execute("""
            INSERT INTO trades_migrated (contract_code, exchange_ts_us, trade_num, price, qty, flags)
            SELECT contract_code, msk_to_unix_us(exchange_ts), trade_num, price, qty, flags
            FROM trades
        """)
        connection.execute("DROP TABLE trades")
        connection.execute("ALTER TABLE trades_migrated RENAME TO trades")


def iter_trade_rows(source, path, first_line=1):
    """Читает двоичные строки source с номера first_line, возвращает неделю и проверенную сделку из path."""
    for number, line in enumerate(source, start=first_line):
        try:
            if not line.endswith(b"\n"):
                raise ValueError("незавершённая строка")
            class_code, code, ts, trade, price, qty, flags = line.decode("ascii").rstrip("\r\n").split("\t")
            if class_code != "SPBFUT" or not CONTRACT_PATTERN.fullmatch(code):
                raise ValueError("неизвестный класс или код контракта")
            timestamp = parse_exchange_time(ts)

            trade_num, quantity, flag_bits = int(trade), int(qty), int(flags)
            trade_price = float(price)
            if not (0 < trade_num < 2**63 and 0 < quantity < 2**63 and 0 <= flag_bits < 2**63):
                raise ValueError("недопустимый номер, объём или флаги сделки")
            if not math.isfinite(trade_price):
                raise ValueError("цена должна быть конечным числом")
        except ValueError as error:
            raise ValueError(f"{path.name}, строка {number}: {error}") from error

        day = timestamp.date()
        monday = day - timedelta(days=day.weekday())
        yield monday, (code, to_unix_microseconds(timestamp), trade_num, trade_price, quantity, flag_bits)


def read_batch(path):
    """Возвращает проверенные строки пакета path, сгруппированные по понедельникам ISO-недель."""
    by_week = defaultdict(list)
    with path.open("rb") as source:
        for monday, row in iter_trade_rows(source, path):
            by_week[monday].append(row)
    if not by_week:
        raise ValueError(f"{path.name}: пустой пакет")
    return by_week


@contextmanager
def lock_path(path):
    """Удерживает файловую блокировку path до выхода из блока."""
    with path.open("a+b") as lock:
        lock.seek(0)
        try:
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError as error:
            raise RuntimeError(f"Не удалось получить блокировку {path}. Проверьте запущенные сборщики.") from error
        try:
            yield
        finally:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_UNLCK, 1)


def insert_repairs(connection, rows):
    """Записывает строки догрузки rows через connection и возвращает число новых и спорных сделок."""
    connection.execute(REPAIR_KEYS_SQL)
    seen = {}
    inserted, conflicts = 0, 0
    for row in rows:
        code, stamp, number, *_ = row
        day = trade_day_start(stamp)
        if (code, day) not in seen:
            numbers = defaultdict(set)
            for existing_num, existing_stamp in connection.execute(
                """SELECT trade_num, exchange_ts_us FROM trades
                   WHERE contract_code = ? AND exchange_ts_us >= ? AND exchange_ts_us < ?""",
                (code, day - SECOND_US, day + DAY_US + SECOND_US),
            ):
                numbers[existing_num].add(existing_stamp)
            seen[code, day] = numbers
        known_times = seen[code, day][number]
        if any(known != stamp for known in known_times):
            conflicts += 1
            continue
        if connection.execute(INSERT_SQL, row).rowcount:
            connection.execute("INSERT OR IGNORE INTO backfilled_trades VALUES (?, ?, ?)", (code, number, stamp))
            known_times.add(stamp)
            inserted += 1
    return inserted, conflicts


def has_backfilled_variant(connection, row):
    """Проверяет в connection, есть ли у сделки row уже догруженная версия с иным временем."""
    code, stamp, number, *_ = row
    day = trade_day_start(stamp)
    return connection.execute(
        """SELECT 1 FROM backfilled_trades JOIN trades USING (contract_code, trade_num, exchange_ts_us)
           WHERE contract_code = ? AND trade_num = ? AND exchange_ts_us <> ?
           AND exchange_ts_us >= ? AND exchange_ts_us < ? LIMIT 1""",
        (code, number, stamp, day - SECOND_US, day + DAY_US + SECOND_US),
    ).fetchone() is not None


def adjacent_trade_keys(path, start, stop, repair):
    """Читает коды и номера на границе БД path за интервал [start, stop) в микросекундах Unix.

    Для догрузки проверяет сделки, для прямого пакета проверяет только ранее догруженные сделки.
    """
    if not path.exists():
        return set()
    with closing(sqlite3.connect(read_only_uri(path), uri=True, timeout=5)) as adjacent:
        adjacent.execute("BEGIN")
        if not repair:
            if not adjacent.execute("SELECT 1 FROM sqlite_schema WHERE name = 'backfilled_trades'").fetchone():
                return set()
            return set(adjacent.execute(
                """SELECT contract_code, trade_num FROM backfilled_trades
                   JOIN trades USING (contract_code, trade_num, exchange_ts_us)
                   WHERE exchange_ts_us >= ? AND exchange_ts_us < ?""", (start, stop),
            ))
        columns = tuple(row[1] for row in adjacent.execute("PRAGMA table_info(trades)"))
        if not columns:
            return set()
        if columns == LEGACY_COLUMNS:
            bounds = [UNIX_EPOCH_MSK + timedelta(microseconds=value) for value in (start, stop)]
            return set(adjacent.execute(
                "SELECT contract_code, trade_num FROM trades WHERE exchange_ts >= ? AND exchange_ts < ?",
                tuple(bound.isoformat(timespec="microseconds") for bound in bounds),
            ))
        return set(adjacent.execute(
            "SELECT contract_code, trade_num FROM trades WHERE exchange_ts_us >= ? AND exchange_ts_us < ?",
            (start, stop),
        ))


class TickStore:
    """Держит открытым одно соединение с недельной базой SQLite."""

    def __init__(self, data_dir):
        """Сохраняет каталог data_dir, в котором будут создаваться базы."""
        self.data_dir = data_dir
        self.week = None
        self.connection = None
        self.has_backfill = False

    def get_connection(self, week):
        """Возвращает соединение с базой недели week, при необходимости создавая её."""
        if self.week == week:
            return self.connection

        self.close()
        path = self.data_dir / f"ticks_{week.isoformat()}.sqlite"
        connection = sqlite3.connect(path, timeout=10, isolation_level="IMMEDIATE")
        try:
            if connection.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise sqlite3.OperationalError(f"Не удалось включить WAL для {path}")
            connection.execute("PRAGMA synchronous=FULL")
            prepare_trade_table(connection)
            self.has_backfill = connection.execute(
                "SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = 'backfilled_trades'"
            ).fetchone() is not None
        except BaseException:
            connection.close()
            raise

        self.week = week
        self.connection = connection
        return connection

    def exclude_week_edge_variants(self, week, rows, repair):
        """Исключает из rows возможные дубли на границе week, учитывая режим repair."""
        begin = to_unix_microseconds(datetime.fromisoformat(week.isoformat()))
        end = begin + 7 * DAY_US
        excluded = set()
        for days, start, stop, edge_start in (
            (-7, begin - SECOND_US, begin, begin),
            (7, end, end + SECOND_US, end - SECOND_US),
        ):
            candidates = [row for row in rows if edge_start <= row[1] < edge_start + SECOND_US]
            if candidates:
                neighbour = week + timedelta(days=days)
                path = self.data_dir / f"ticks_{neighbour.isoformat()}.sqlite"
                keys = adjacent_trade_keys(path, start, stop, repair)
                excluded.update(row for row in candidates if (row[0], row[2]) in keys)
        return [row for row in rows if row not in excluded]

    def import_batch(self, path):
        """Фиксирует сделки пакета path по неделям, удаляет пакет и возвращает число новых сделок."""
        by_week = read_batch(path)
        repair = path.name.startswith(REPAIR_PREFIX)
        inserted, conflicts = 0, 0
        for week, rows in sorted(by_week.items()):
            eligible = self.exclude_week_edge_variants(week, rows, repair)
            if not eligible:
                conflicts += len(rows)
                continue
            connection = self.get_connection(week)
            with connection:
                if repair or self.has_backfill:
                    connection.execute("BEGIN IMMEDIATE")
                if repair:
                    added, skipped = insert_repairs(connection, eligible)
                else:
                    if self.has_backfill:
                        eligible = [row for row in eligible if not has_backfilled_variant(connection, row)]
                    added = connection.executemany(INSERT_SQL, eligible).rowcount
                    skipped = 0
            if repair:
                self.has_backfill = True
            inserted += added
            conflicts += len(rows) - len(eligible) + skipped
        path.unlink()
        if conflicts:
            print(f"{path.name} · пропущено возможных дублей {conflicts}", file=sys.stderr, flush=True)
        return inserted

    def close(self):
        """Закрывает текущее соединение с недельной базой."""
        if self.connection is not None:
            self.connection.close()
            self.connection = None
            self.week = None


def collect(args):
    """Обрабатывает пакеты по параметрам args, выводит сводку и возвращает код завершения."""
    args.spool_dir.mkdir(parents=True, exist_ok=True)
    args.data_dir.mkdir(parents=True, exist_ok=True)
    store = TickStore(args.data_dir)
    rejected = set()
    with lock_path(args.spool_dir / ".import.lock"), lock_path(args.data_dir / ".collector.lock"):
        try:
            print(f"Пакеты: {args.spool_dir}\nБазы: {args.data_dir}", flush=True)
            while True:
                imported = 0
                retry = False
                for path in sorted(args.spool_dir.glob("*.tsv")):
                    if path in rejected:
                        continue
                    try:
                        imported += store.import_batch(path)
                    except ValueError as error:
                        rejected.add(path)
                        print(f"Пакет оставлен для проверки: {error}", file=sys.stderr, flush=True)
                    except (OSError, sqlite3.Error) as error:
                        retry = True
                        print(f"Повтор импорта {path.name}: {error}", file=sys.stderr, flush=True)
                        break
                if imported:
                    processed_at = datetime.now().astimezone().isoformat(sep=" ", timespec="seconds")
                    print(f"[{processed_at}] Новых сделок: {imported}", flush=True)
                if args.once:
                    return int(bool(rejected) or retry)
                sleep(2 if retry else 0.25)
        finally:
            store.close()


def main():
    """Читает аргументы командной строки, запускает сборщик и возвращает код завершения."""
    parser = argparse.ArgumentParser(description="Запись сделок по ближайшим фьючерсам RTS и MIX из QUIK в SQLite.")
    parser.add_argument("--data-dir", type=Path, default=DEFAULT_DATA_DIR,
                        help=f"каталог недельных баз, по умолчанию {DEFAULT_DATA_DIR}")
    parser.add_argument("--spool-dir", type=Path, default=DEFAULT_SPOOL_DIR,
                        help="каталог готовых пакетов, по умолчанию spool в папке проекта")
    parser.add_argument("--once", action="store_true", help="импортировать готовые пакеты и завершить работу")
    try:
        return collect(parser.parse_args())
    except KeyboardInterrupt:
        print("Сборщик остановлен.", flush=True)
        return 0
    except (OSError, RuntimeError) as error:
        print(f"Ошибка сборщика: {error}", file=sys.stderr, flush=True)
        return 1


if __name__ == "__main__":
    sys.exit(main())
