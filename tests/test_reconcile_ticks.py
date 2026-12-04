r"""Проверяет сверку тиков, штатный импорт догрузки и настройку расписания Windows.

Формирует снимки QUIK и недельные SQLite только во временной папке tests.
Для проверок регистрации использует pwsh.exe из PATH.
Запуск: .\.venv\Scripts\python.exe -m unittest discover -s tests -p test_reconcile_ticks.py -v
"""

from argparse import Namespace
from contextlib import closing
import sqlite3
import subprocess
import sys
import tempfile
from time import monotonic, sleep
import unittest
from pathlib import Path
from unittest.mock import patch

import reconcile_ticks


ROOT = Path(__file__).resolve().parents[1]
TOKEN = "1234567890abcdef1234567890abcdef"


def trade(number, clock, price=100, code="RIZ6", day="2026-12-04"):
    """Возвращает TSV-строку QUIK по номеру, времени, цене, коду и дате сделки."""
    return f"SPBFUT\t{code}\t{day}T{clock}\t{number}\t{price}\t2\t1025\n"


class ReconciliationTests(unittest.TestCase):
    """Проверяет отчёт, состав пакета и изменения в недельной базе."""

    def setUp(self):
        """Создаёт временные каталоги базы, пакетов и снимок для одного теста."""
        temporary = tempfile.TemporaryDirectory(dir=ROOT / "tests")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.spool = self.root / "spool"
        self.spool.mkdir()
        self.data = self.root / "data"
        self.snapshot = self.root / "snapshot.tsv"
        self.exchange = self.root / "exchange"

    def run_script(self, name, *args):
        """Запускает скрипт name с временными каталогами и возвращает результат процесса."""
        return subprocess.run(
            [sys.executable, "-X", "utf8", str(ROOT / name), "--data-dir", str(self.data),
             "--spool-dir", str(self.spool), *map(str, args)],
            capture_output=True, encoding="utf-8", timeout=15, check=False,
        )

    def seed(self, *rows):
        """Импортирует исходные строки rows через действующий сборщик."""
        (self.spool / "initial.tsv").write_text("".join(rows), encoding="ascii", newline="")
        result = self.run_script("collect_ticks.py", "--once")
        self.assertEqual(result.returncode, 0, result.stderr)

    def compare(self, *rows):
        """Записывает строки rows в снимок и возвращает результат разовой сверки."""
        self.snapshot.write_text(f"{TOKEN}\tready\n" + "".join(rows), encoding="ascii", newline="")
        return self.run_script("reconcile_ticks.py", "--snapshot", self.snapshot, "--exchange-dir", self.exchange)

    def test_repairs_only_missing_trades_and_replays_safely(self):
        """Оставляет прежнюю цену, ставит в очередь один тик и безопасно сверяет повтор."""
        first = trade(41, "10:00:00.123456")
        self.seed(first)
        result = self.compare(trade(41, "10:00:00.123456", 101), trade(42, "10:01:00.234567"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("расхождение полей", result.stdout)
        self.assertEqual(len(list(self.spool.glob("*.tsv"))), 1)
        self.assertEqual(self.run_script("collect_ticks.py", "--once").returncode, 0)
        with closing(sqlite3.connect(self.data / "ticks_2026-11-30.sqlite")) as db:
            self.assertEqual(db.execute("SELECT trade_num, price FROM trades ORDER BY trade_num").fetchall(),
                             [(41, 100), (42, 100)])
        self.assertEqual(self.compare(first, trade(42, "10:01:00.234567")).returncode, 0)
        self.assertEqual(list(self.spool.glob("*.tsv")), [])

    def test_leaves_alternate_timestamp_and_ambiguous_snapshot_out_of_queue(self):
        """Сообщает о вероятном дубле в базе и о двух версиях сделки в снимке."""
        self.seed(trade(41, "10:00:00.123456"))
        result = self.compare(trade(41, "10:00:00.123000"),
                              trade(42, "10:01:00.000000"), trade(42, "10:01:00.000001"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("возможный дубль", result.stdout)
        self.assertIn("неоднозначная сделка в QUIK", result.stdout)
        self.assertEqual(list(self.spool.glob("*.tsv")), [])

    def test_batch_is_not_published_if_last_snapshot_row_is_invalid(self):
        """Сохраняет очередь пустой, если после корректной строки снимок оборван."""
        result = self.compare(trade(42, "10:01:00.000000"), "malformed")
        self.assertEqual(result.returncode, 1)
        self.assertIn("незавершённая строка", result.stdout + result.stderr)
        self.assertEqual(list(self.spool.glob("*.tsv")), [])

    def test_request_consumes_fresh_snapshot_instead_of_previous_answer(self):
        """Передаёт запрос через каталог обмена и ждёт снимок именно для этого запроса."""
        self.exchange.mkdir()
        answer = self.exchange / "snapshot.tsv"
        answer.write_text(f"{TOKEN}\tready\n" + trade(99, "10:00:00.000000"), encoding="ascii")
        command = [
            sys.executable, "-X", "utf8", str(ROOT / "reconcile_ticks.py"), "--once", "--timeout", "8",
            "--exchange-dir", str(self.exchange), "--data-dir", str(self.data), "--spool-dir", str(self.spool),
        ]
        with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, encoding="utf-8") as process:
            try:
                request = self.exchange / "request.txt"
                deadline = monotonic() + 5
                while not request.exists() and monotonic() < deadline:
                    sleep(0.02)
                self.assertTrue(request.exists())
                token = request.read_text(encoding="ascii").strip()
                fresh = self.exchange / "fresh.part"
                fresh.write_text(f"{token}\tready\n" + trade(42, "10:01:00.000000"), encoding="ascii")
                fresh.replace(answer)
                _, error = process.communicate(timeout=10)
                self.assertEqual(process.returncode, 0, error)
            finally:
                if process.poll() is None:
                    process.kill()
                    process.communicate()
        batch, = self.spool.glob("*.tsv")
        self.assertIn("\t42\t", batch.read_text(encoding="ascii"))
        self.assertFalse(request.exists())

    def test_repeated_check_reuses_identical_pending_batch(self):
        """Не создаёт вторую копию уже ожидающего импорта пакета."""
        row = trade(42, "10:01:00.000000")
        self.assertEqual(self.compare(row).returncode, 0)
        packaged = tuple(self.spool.glob("*.tsv"))
        self.assertEqual(len(packaged), 1)
        repeated = self.compare(row)
        self.assertEqual(repeated.returncode, 0, repeated.stderr)
        self.assertIn("уже в очереди 1", repeated.stdout)
        self.assertEqual(tuple(self.spool.glob("*.tsv")), packaged)

    def test_reads_legacy_schema_without_migrating_database(self):
        """Сверяет старую текстовую метку и оставляет миграцию действующему импортёру."""
        self.data.mkdir()
        db_path = self.data / "ticks_2026-11-30.sqlite"
        with closing(sqlite3.connect(db_path)) as db, db:
            db.execute("CREATE TABLE trades(family, class_code, contract_code, exchange_ts, trade_num, price, qty, flags)")
            db.execute("INSERT INTO trades VALUES ('RTS','SPBFUT','RIZ6','2026-12-04T10:00:00.123456',41,100,2,1025)")
        result = self.compare(trade(41, "10:00:00.123456"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(list(self.spool.glob("*.tsv")), [])
        with closing(sqlite3.connect(db_path)) as db:
            columns = [row[1] for row in db.execute("PRAGMA table_info(trades)")]
            self.assertIn("exchange_ts", columns)
            self.assertNotIn("exchange_ts_us", columns)

    def test_detects_alternate_timestamp_across_week_within_snapshot_days(self):
        """Находит вероятный дубль в предыдущей недельной базе, если снимок охватывает обе даты."""
        self.seed(trade(41, "23:59:59.999999", day="2026-11-29"))
        result = self.compare(trade(41, "00:00:00.000000", day="2026-11-30"),
                              trade(51, "23:59:59.000000", code="MXZ6", day="2026-11-29"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("RIZ6 · возможный дубль", result.stdout)
        batch, = self.spool.glob("*.tsv")
        self.assertIn("\t51\t", batch.read_text(encoding="ascii"))
        self.assertNotIn("\t41\t", batch.read_text(encoding="ascii"))

    def test_detects_variant_just_across_midnight_even_with_one_snapshot_date(self):
        """Находит отличающуюся на микросекунду метку в соседней недельной базе."""
        self.seed(trade(41, "23:59:59.999999", day="2026-11-29"))
        result = self.compare(trade(41, "00:00:00.000000", day="2026-11-30"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("возможный дубль", result.stdout)
        self.assertEqual(list(self.spool.glob("*.tsv")), [])

    def test_detects_other_timestamp_in_ready_package(self):
        """Считает готовый пакет частью очереди даже при остановленном импортёре."""
        pending = self.spool / "live.tsv"
        pending.write_text(trade(41, "10:00:00.123000"), encoding="ascii", newline="")
        result = self.compare(trade(41, "10:00:00.123456"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("возможный дубль", result.stdout)
        self.assertEqual(list(self.spool.glob("*.tsv")), [pending])

    def test_import_rechecks_timestamp_if_live_package_arrives_after_comparison(self):
        """Сверяет время ещё раз в момент записи пакета, если позже появилась прямая выгрузка."""
        self.assertEqual(self.compare(trade(41, "10:00:00.123456")).returncode, 0)
        self.seed(trade(41, "10:00:00.123000"))
        with closing(sqlite3.connect(self.data / "ticks_2026-11-30.sqlite")) as db:
            self.assertEqual(db.execute("SELECT exchange_ts_us FROM trades").fetchall(),
                             [(1796367600123000,)])

    def test_late_live_variant_does_not_duplicate_imported_repair(self):
        """После перезапуска импортёра видит, что другой вариант номера уже был догружен."""
        self.assertEqual(self.compare(trade(41, "10:00:00.123456")).returncode, 0)
        self.assertEqual(self.run_script("collect_ticks.py", "--once").returncode, 0)
        self.seed(trade(41, "10:00:00.123000"))
        with closing(sqlite3.connect(self.data / "ticks_2026-11-30.sqlite")) as db:
            self.assertEqual(db.execute("SELECT exchange_ts_us FROM trades").fetchall(),
                             [(1796367600123456,)])

    def test_import_rechecks_week_boundary_in_both_arrival_orders(self):
        """Находит номер в соседней недельной базе, если два варианта разделила полночь."""
        for number, repair_first in ((45, False), (46, True)):
            with self.subTest(repair_first=repair_first):
                result = self.compare(trade(number, "00:00:00.000000", day="2026-11-30"))
                self.assertEqual(result.returncode, 0, result.stderr)
                if repair_first:
                    self.assertEqual(self.run_script("collect_ticks.py", "--once").returncode, 0)
                self.seed(trade(number, "23:59:59.999999", day="2026-11-29"))
        with closing(sqlite3.connect(self.data / "ticks_2026-11-23.sqlite")) as db:
            self.assertEqual(db.execute("SELECT trade_num FROM trades").fetchall(), [(45,)])
        with closing(sqlite3.connect(self.data / "ticks_2026-11-30.sqlite")) as db:
            self.assertEqual(db.execute("SELECT trade_num FROM trades").fetchall(), [(46,)])

    def test_watch_waits_for_first_snapshot_then_retries_on_hourly_interval(self):
        """Проверяет пробуждение при первой готовности и часовой интервал после последующего сбоя."""
        report_path = self.root / "logs" / "reconcile_ticks.log"
        self.snapshot.write_text(f"{TOKEN}\tready\n" + trade(42, "10:01:00.000000"), encoding="ascii")
        args = Namespace(exchange_dir=self.exchange, timeout=1, data_dir=self.data, spool_dir=self.spool)
        attempts, reports = [], []
        seconds = 0

        def fake_request(directory, timeout):
            """Подставляет недоступность QUIK на первой и третьей попытке по тестовым часам."""
            attempts.append(seconds)
            if len(attempts) in (1, 4):
                raise reconcile_ticks.SnapshotUnavailable("QUIK не подключён")
            if len(attempts) == 2:
                raise sqlite3.OperationalError("База временно недоступна")
            return self.snapshot, TOKEN

        def advance(delay):
            """Сохраняет текущий отчёт, переводит часы на delay секунд и завершает тест после четырёх попыток."""
            nonlocal seconds
            reports.append(report_path.read_text(encoding="utf-8"))
            seconds += delay
            if len(reports) == 5:
                raise KeyboardInterrupt

        with (patch.object(reconcile_ticks, "REPORT_PATH", report_path),
              patch.object(reconcile_ticks, "request_snapshot", fake_request),
              patch.object(reconcile_ticks, "monotonic", lambda: seconds),
              patch.object(reconcile_ticks, "sleep", advance),
              self.assertRaises(KeyboardInterrupt)):
            reconcile_ticks.watch(args)
        self.assertEqual(attempts, [0, 5, 10, 3610, 7210])
        self.assertIn("Ошибка сверки", reports[1])
        self.assertIn("Передано в очередь 1", reports[2])
        self.assertIn("Сверка отложена", reports[3])
        self.assertIn("уже в очереди 1", reports[4])
        self.assertEqual(len(list(report_path.parent.iterdir())), 1)

    def test_schedule_can_be_previewed_with_separate_paths(self):
        """Проверяет команду и расписание до полуночи без регистрации задачи Windows."""
        command = [
            "pwsh.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
            str(ROOT / "register_tick_reconciliation.ps1"), "-PythonPath", sys.executable,
            "-DataDir", str(self.data), "-SpoolDir", str(self.spool), "-Enable", "-WhatIf",
        ]
        result = subprocess.run(command, capture_output=True, timeout=15, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(rb"\User\QUIK Tick Reconciliation", result.stdout)
        self.assertIn(b"--scheduled", result.stdout)
        self.assertIn(b"08:00", result.stdout)
        self.assertIn(b"00:00", result.stdout)
        self.assertIn(b"PT1H", result.stdout)
        self.assertIn(b"PT55M", result.stdout)
        self.assertIn(str(self.data).encode(), result.stdout)
        self.assertIn(str(self.spool).encode(), result.stdout)

    def test_schedule_preview_explains_how_to_enable_registration(self):
        """При обычном запуске показывает, что для регистрации нужен -Enable."""
        command = [
            "pwsh.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
            str(ROOT / "register_tick_reconciliation.ps1"), "-PythonPath", sys.executable,
        ]
        result = subprocess.run(command, capture_output=True, timeout=15, check=False)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn(b"-Enable", result.stdout)

    def test_schedule_reports_setup_error_and_exits_with_no_pause(self):
        """Показывает ошибку отсутствующего Python и возвращает код 1 с -NoPause."""
        missing = self.root / "missing-python.exe"
        command = [
            "pwsh.exe", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File",
            str(ROOT / "register_tick_reconciliation.ps1"), "-PythonPath", str(missing), "-NoPause",
        ]
        result = subprocess.run(command, capture_output=True, timeout=15, check=False)
        self.assertEqual(result.returncode, 1)
        self.assertIn(missing.name.encode(), result.stderr)

    def test_schedule_launcher_accepts_whatif_and_preserves_task_path(self):
        """Передаёт -WhatIf запускателю Windows и выводит полный путь задачи."""
        result = subprocess.run(
            ["cmd.exe", "/d", "/c", "enable_tick_reconciliation.cmd", "-WhatIf"],
            cwd=ROOT, input=b"\r\n", capture_output=True, timeout=15, check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertGreaterEqual(result.stdout.count(rb"\User\QUIK Tick Reconciliation"), 2)

    def test_scheduled_first_run_waits_then_following_runs_finish_after_one_attempt(self):
        """Ждёт первый снимок, а при последующем отключении завершает один часовой запуск."""
        self.exchange.mkdir()
        report_path = self.root / "logs" / "reconcile_ticks.log"
        self.snapshot.write_text(f"{TOKEN}\tready\n" + trade(42, "10:01:00.000000"), encoding="ascii")
        args = Namespace(exchange_dir=self.exchange, timeout=1, data_dir=self.data, spool_dir=self.spool)
        offline = reconcile_ticks.SnapshotUnavailable("QUIK не подключён")
        with (patch.object(reconcile_ticks, "REPORT_PATH", report_path),
              patch.object(reconcile_ticks, "request_snapshot", side_effect=[offline, (self.snapshot, TOKEN), offline])
              as request,
              patch.object(reconcile_ticks, "sleep") as pause):
            self.assertEqual(reconcile_ticks.run_scheduled(args), 0)
            self.assertIn("Передано в очередь 1", report_path.read_text(encoding="utf-8"))
            self.assertEqual(reconcile_ticks.run_scheduled(args), 0)
            self.assertIn("Сверка отложена", report_path.read_text(encoding="utf-8"))
        self.assertEqual(request.call_count, 3)
        pause.assert_called_once_with(5)


if __name__ == "__main__":
    unittest.main()
