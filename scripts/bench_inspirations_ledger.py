#!/usr/bin/env python3
"""Benchmark AxionDB SQL ledger transfers against TigerBeetle.

TigerBeetle: formats and starts a single-node --development replica on a
temporary /dev/shm (tmpfs) data file, then drives the interactive `tigerbeetle
repl` through a small PTY/ANSI-cursor responder. Each command creates up to
`--tb-batch` (default 5, maximum tested 6) transfers; the REPL line editor's
~512-byte input buffer bounds batch command length. Timing is write-to-response
from the REPL JSON status output, excluding prompt/drain handshake between
commands; the REPL/PTY/JSON-printing overhead is included in each latency.

AxionDB: launches a fresh `axion serve` process (temp data dir, ephemeral
PGWire TCP port) via scripts/bench_compare.py's stdlib PGWire v3 client. Schema:
  accounts  (id INT PRIMARY KEY, balance INT NOT NULL)
  transfers (id INT PRIMARY KEY, debit INT NOT NULL, credit INT NOT NULL,
             amount INT NOT NULL)
Each timed op is one explicit transaction (BEGIN, UPDATE debit account,
UPDATE credit account, INSERT transfer, COMMIT) moving 1 unit from account 1
to account 2. Axion SQL UPDATE assigns literal values, so the client supplies
the deterministic new balances (initial 1,000,000); the transaction still
atomically updates both accounts and inserts the transfer and commits durably
through `axion serve`'s normal LSM/WAL path.

Verification (not timed): TigerBeetle lookup_accounts checks
debits_posted/credits_posted sums and lookup_transfers checks first/last
transfer rows; Axion checks final account balances and transfer
COUNT/SUM/MIN/MAX. Any mismatch raises and exits non-zero.

Usage:
  python3 scripts/bench_inspirations_ledger.py --self-check
  python3 scripts/bench_inspirations_ledger.py \
      --axion-bin target/release/axion \
      --tigerbeetle-bin /tmp/opencode/insp-bench/tigerbeetle \
      --counts 1000,10000 --seed 42 \
      --json-out ledger.json --markdown-out ledger.md
"""

from __future__ import annotations

import argparse
import datetime as _dt
import fcntl
import json
import os
import pty
import re
import select
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import termios
import time
from pathlib import Path
from typing import Any, Callable

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPT_DIR))

from bench_compare import (  # noqa: E402
    AxionServerProcess,
    connect_pg,
    percentile_nearest_rank,
)

TB_INITIAL_BALANCE = 1_000_000
TB_BATCH_DEFAULT = 5
TB_MAX_SAFE_BATCH = 6  # command length ~453 chars; ~512-byte REPL line limit
AXION_STATEMENTS_PER_TRANSFER = 5
ANSI_RE = re.compile(rb"\x1b\[[0-9;?]*[A-Za-z]")
OSC_RE = re.compile(rb"\x1b\][^\x07]*(?:\x07|\x1b\\)")
STATUS_RE = re.compile(r'"status"\s*:\s*"([^"]+)"')
JSON_OBJECT_RE = re.compile(r"\{[^{}]*\}")


def percentile_ms(sorted_values: list[float], pct: float) -> float:
    return percentile_nearest_rank(sorted_values, pct)


def summarize_latencies(latencies_ms: list[float]) -> dict[str, Any]:
    ordered = sorted(latencies_ms)
    total_ms = sum(ordered)
    return {
        "ops": len(ordered),
        "total_ms": round(total_ms, 4),
        "ops_per_sec": round(len(ordered) / (total_ms / 1000.0), 2) if total_ms > 0 else None,
        "latency_ms": {
            "p50": round(percentile_ms(ordered, 50), 6),
            "p95": round(percentile_ms(ordered, 95), 6),
            "p99": round(percentile_ms(ordered, 99), 6),
            "min": round(ordered[0], 6),
            "max": round(ordered[-1], 6),
        },
        "percentile_method": "nearest-rank",
    }


def tb_transfer_batch_cmd(start_id: int, batch_size: int) -> str:
    items = [
        (
            f"id={i} debit_account_id=1 credit_account_id=2 "
            "amount=1 ledger=1 code=1"
        )
        for i in range(start_id, start_id + batch_size)
    ]
    return "create_transfers " + ", ".join(items)


def axion_ledger_transaction(transfer_id: int, initial_balance: int = TB_INITIAL_BALANCE) -> list[str]:
    return [
        "BEGIN",
        f"UPDATE accounts SET balance = {initial_balance - transfer_id} WHERE id = 1",
        f"UPDATE accounts SET balance = {transfer_id} WHERE id = 2",
        f"INSERT INTO transfers (id, debit, credit, amount) VALUES ({transfer_id}, 1, 2, 1)",
        "COMMIT",
    ]


class TigerBeetleRepl:
    """Minimal PTY driver for `tigerbeetle repl` (responds to cursor DSR queries)."""

    def __init__(self, binary: str, port: int, cluster: int = 0, timeout: float = 10.0):
        self.binary = binary
        self.port = port
        self.cluster = cluster
        self.pending = b""
        self.dsr_count = 0
        master, slave = pty.openpty()
        # Wide enough for the ~512-byte maximum REPL input line to avoid wrapping.
        fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 50, 2000, 0, 0))
        env = dict(os.environ)
        env["TERM"] = "xterm-256color"
        self.proc = subprocess.Popen(
            [
                binary,
                "repl",
                f"--cluster={cluster}",
                f"--addresses=127.0.0.1:{port}",
            ],
            stdin=slave,
            stdout=slave,
            stderr=slave,
            env=env,
            close_fds=True,
            start_new_session=True,
        )
        os.close(slave)
        self.master = master
        self._startup(timeout)

    def _read_raw(self, timeout: float) -> bytes:
        if self.proc.poll() is not None:
            raise RuntimeError(
                f"tigerbeetle repl exited early with code {self.proc.returncode}"
            )
        ready, _, _ = select.select([self.master], [], [], timeout)
        if not ready:
            return b""
        try:
            return os.read(self.master, 65536)
        except OSError:
            return b""

    def _clean(self, chunk: bytes) -> str:
        data = self.pending + chunk
        self.pending = b""
        responses = b""
        text = []
        i = 0
        while i < len(data):
            if data[i] == 27:  # ESC
                match = ANSI_RE.match(data, i)
                if match:
                    if match.group(0) == b"\x1b[6n":
                        # Fixed valid cursor position is enough for the line
                        # editor; only input framing matters for benchmarks.
                        responses += b"\x1b[1;1R"
                        self.dsr_count += 1
                    i = match.end()
                    continue
                osc = OSC_RE.match(data, i)
                if osc:
                    i = osc.end()
                    continue
                if len(data) - i < 12:
                    self.pending = data[i:]
                    break
                i += 1
                continue
            if data[i] == 13:  # drop CR
                i += 1
                continue
            text.append(chr(data[i]))
            i += 1
        if responses:
            os.write(self.master, responses)
        return "".join(text)

    def _drain_quiet(self, quiet: float, timeout: float) -> str:
        output = []
        end = time.time() + timeout
        last = time.time()
        while time.time() < end and time.time() - last < quiet:
            chunk = self._read_raw(0.002)
            if chunk:
                output.append(self._clean(chunk))
                last = time.time()
        return "".join(output)

    def _startup(self, timeout: float) -> None:
        output = []
        end = time.time() + timeout
        last = time.time()
        while time.time() < end:
            chunk = self._read_raw(0.02)
            if chunk:
                output.append(self._clean(chunk))
                last = time.time()
            text = "".join(output)
            if "Examples:" in text and "> " in text and time.time() - last > 0.15:
                break
        output.append(self._drain_quiet(0.05, 0.5))
        text = "".join(output)
        if "Examples:" not in text or "> " not in text:
            raise RuntimeError("timed out waiting for tigerbeetle repl prompt")

    def send(self, command: str, done: Callable[[str], bool], timeout: float = 10.0) -> tuple[str, float]:
        if self.proc.poll() is not None:
            raise RuntimeError(f"tigerbeetle repl exited with code {self.proc.returncode}")
        started = time.perf_counter()
        os.write(self.master, command.encode("utf-8") + b"\r")
        output = []
        deadline = time.time() + timeout
        done_at: float | None = None
        done_dsr = 0
        prompt_in_done_chunk = False
        while time.time() < deadline:
            wait = 0.002 if done_at is not None else 0.01
            chunk = self._read_raw(wait)
            if chunk:
                before_dsr = self.dsr_count
                output.append(self._clean(chunk))
                text = "".join(output)
                if done_at is None and done(text):
                    done_at = time.perf_counter()
                    done_dsr = self.dsr_count
                    prompt_in_done_chunk = self.dsr_count > before_dsr
            if done_at is not None and (
                prompt_in_done_chunk
                or self.dsr_count > done_dsr
                or time.perf_counter() - done_at > 0.012
            ):
                break
        if done_at is None:
            raise RuntimeError(
                f"timed out waiting for REPL response to {command[:80]!r}; "
                f"output tail: {''.join(output)[-400:]!r}"
            )
        self._drain_quiet(0.001 if prompt_in_done_chunk else 0.003, 0.05)
        return "".join(output), (done_at - started) * 1000.0

    def close(self) -> None:
        try:
            os.write(self.master, b"\x04")
        except OSError:
            pass
        try:
            self.proc.wait(timeout=1)
        except subprocess.TimeoutExpired:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=2)
        try:
            os.close(self.master)
        except OSError:
            pass


class TigerBeetleServer:
    def __init__(self, binary: str, tmpfs_dir: str):
        self.binary = binary
        self.tmpfs_dir = tmpfs_dir
        self.port = _free_port()
        self.data_path: str | None = None
        self.proc: subprocess.Popen[bytes] | None = None
        self.log_file: Any = None

    def start(self) -> int:
        base = os.path.join(self.tmpfs_dir, f"axion-bench-tb-{os.getpid()}-{self.port}")
        self.data_path = base + ".tigerbeetle"
        try:
            os.unlink(self.data_path)
        except FileNotFoundError:
            pass
        formatted = subprocess.run(
            [
                self.binary,
                "format",
                "--cluster=0",
                "--replica=0",
                "--replica-count=1",
                "--development",
                self.data_path,
            ],
            capture_output=True,
            text=True,
            timeout=30,
        )
        if formatted.returncode != 0:
            raise RuntimeError(
                f"tigerbeetle format failed: {formatted.stderr.strip()[:500]}"
            )
        self.log_file = tempfile.TemporaryFile()
        self.proc = subprocess.Popen(
            [
                self.binary,
                "start",
                f"--addresses=127.0.0.1:{self.port}",
                "--development",
                self.data_path,
            ],
            stdout=self.log_file,
            stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"tigerbeetle start exited with code {self.proc.returncode}"
                )
            try:
                with socket.create_connection(("127.0.0.1", self.port), timeout=0.2):
                    return self.port
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("timed out waiting for tigerbeetle listening socket")

    def stop(self) -> None:
        if self.proc is not None:
            if self.proc.poll() is None:
                self.proc.terminate()
                try:
                    self.proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    self.proc.wait(timeout=5)
            self.proc = None
        if self.log_file is not None:
            try:
                self.log_file.close()
            except OSError:
                pass
            self.log_file = None
        if self.data_path:
            try:
                os.unlink(self.data_path)
            except FileNotFoundError:
                pass
            self.data_path = None


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def run_tigerbeetle(binary: str, count: int, batch_size: int, tmpfs_dir: str) -> dict[str, Any]:
    if batch_size < 1 or batch_size > TB_MAX_SAFE_BATCH:
        raise ValueError(
            f"--tb-batch must be 1..{TB_MAX_SAFE_BATCH} (REPL ~512-byte line limit)"
        )
    batch_size = min(batch_size, count)
    server = TigerBeetleServer(binary, tmpfs_dir)
    repl: TigerBeetleRepl | None = None
    try:
        port = server.start()
        repl = TigerBeetleRepl(binary, port)
        accounts_cmd = (
            "create_accounts id=1 code=1 ledger=1, id=2 code=1 ledger=1"
        )
        out, _ = repl.send(
            accounts_cmd,
            lambda text: '"status":' in text,
        )
        statuses = STATUS_RE.findall(out)
        if statuses != [
            "tigerbeetle.CreateAccountStatus.created",
            "tigerbeetle.CreateAccountStatus.created",
        ]:
            raise RuntimeError(f"TigerBeetle account creation failed: {statuses} ({out[-400:]!r})")

        latencies: list[float] = []
        commands = 0
        timed_start = time.perf_counter()
        created_statuses = 0
        next_id = 1
        while next_id <= count:
            this_batch = min(batch_size, count - next_id + 1)
            command = tb_transfer_batch_cmd(next_id, this_batch)
            if len(command) > 512:
                raise RuntimeError(f"TigerBeetle REPL command exceeds 512 bytes: {len(command)}")
            out, latency_ms = repl.send(
                command,
                lambda text, n=this_batch: (
                    text.count('"status":') >= n
                    or "Expected" in text
                    or "Unknown key" in text
                    or "error" in text.lower()
                ),
                timeout=15.0,
            )
            statuses = STATUS_RE.findall(out)
            if len(statuses) != this_batch or any(
                status != "tigerbeetle.CreateTransferStatus.created" for status in statuses
            ):
                raise RuntimeError(
                    f"TigerBeetle batch {next_id}..{next_id + this_batch - 1} failed: "
                    f"{statuses} output tail={out[-400:]!r}"
                )
            latencies.append(latency_ms)
            created_statuses += len(statuses)
            commands += 1
            next_id += this_batch
        timed_end = time.perf_counter()

        # Verification lookups are untimed.
        lookup_cmd = "lookup_accounts id=1, id=2"
        out, _ = repl.send(
            lookup_cmd,
            lambda text: text.count('"debits_posted"') >= 2,
        )
        accounts = []
        for raw in JSON_OBJECT_RE.findall(out):
            try:
                accounts.append(json.loads(raw))
            except json.JSONDecodeError:
                continue
        by_id = {str(account.get("id")): account for account in accounts}
        if set(by_id) != {"1", "2"}:
            raise RuntimeError(f"TigerBeetle lookup_accounts failed: {out[-500:]!r}")
        a1, a2 = by_id["1"], by_id["2"]
        if (
            int(a1.get("debits_posted", -1)) != count
            or int(a1.get("credits_posted", -1)) != 0
            or int(a2.get("credits_posted", -1)) != count
            or int(a2.get("debits_posted", -1)) != 0
        ):
            raise RuntimeError(f"TigerBeetle account sum mismatch: {by_id}")

        transfer_ids = [1] if count == 1 else [1, count]
        transfer_cmd = "lookup_transfers " + ", ".join(f"id={i}" for i in transfer_ids)
        out, _ = repl.send(
            transfer_cmd,
            lambda text: text.count('"debit_account_id"') >= len(transfer_ids),
        )
        transfers = []
        for raw in JSON_OBJECT_RE.findall(out):
            try:
                transfers.append(json.loads(raw))
            except json.JSONDecodeError:
                continue
        transfer_map = {str(row.get("id")): row for row in transfers}
        if set(transfer_map) != {str(i) for i in transfer_ids}:
            raise RuntimeError(f"TigerBeetle lookup_transfers failed: {out[-500:]!r}")
        for transfer_id in transfer_ids:
            row = transfer_map[str(transfer_id)]
            if (
                int(row.get("debit_account_id", -1)) != 1
                or int(row.get("credit_account_id", -1)) != 2
                or int(row.get("amount", -1)) != 1
            ):
                raise RuntimeError(f"TigerBeetle transfer {transfer_id} mismatch: {row}")

        summary = summarize_latencies(latencies)
        wall_ms = (timed_end - timed_start) * 1000.0
        command_latency_ms = sum(latencies)
        return {
            "count": count,
            "engine": "tigerbeetle",
            "unit": f"transfer (REPL batch of up to {batch_size})",
            "batch_size": batch_size,
            "commands": commands,
            "transfers": count,
            "timed_transfer_latency_ms": summary,
            "wall_ms_including_repl_handshake": round(wall_ms, 4),
            "transfers_per_sec": round(count / (wall_ms / 1000.0), 2) if wall_ms > 0 else None,
            "transfers_per_sec_from_command_latency": round(
                count / (command_latency_ms / 1000.0), 2
            ) if command_latency_ms > 0 else None,
            "verification": {
                "ok": True,
                "accounts": {
                    "account_1_debits_posted": int(a1["debits_posted"]),
                    "account_1_credits_posted": int(a1["credits_posted"]),
                    "account_2_debits_posted": int(a2["debits_posted"]),
                    "account_2_credits_posted": int(a2["credits_posted"]),
                },
                "transfers_checked": transfer_ids,
                "transfer_statuses_created": created_statuses,
            },
            "notes": (
                "TigerBeetle timing is per create_transfers REPL command from write "
                "to JSON response (batch batch_size); p50/p95 are per-command, not "
                "per individual transfer. The line editor caps batch command lengths "
                "near 512 bytes; REPL/PTY/JSON output overhead is included. "
                "Process/PTY handshake between commands is excluded from the latency "
                "summary but included in wall_ms_including_repl_handshake."
            ),
        }
    finally:
        if repl is not None:
            repl.close()
        server.stop()


def run_axion(axion_bin: str, count: int) -> dict[str, Any]:
    server = AxionServerProcess(axion_bin)
    client = None
    try:
        host, port = server.start()
        client = connect_pg(host, port, "axion", "axion", None, timeout=30.0)
        for stmt in [
            "DROP TABLE IF EXISTS transfers",
            "DROP TABLE IF EXISTS accounts",
            (
                "CREATE TABLE accounts ("
                "id INT PRIMARY KEY, balance INT NOT NULL)"
            ),
            (
                "CREATE TABLE transfers ("
                "id INT PRIMARY KEY, debit INT NOT NULL, credit INT NOT NULL, "
                "amount INT NOT NULL)"
            ),
            (
                f"INSERT INTO accounts (id, balance) VALUES "
                f"(1, {TB_INITIAL_BALANCE}), (2, 0)"
            ),
        ]:
            client.query(stmt)

        latencies: list[float] = []
        timed_start = time.perf_counter()
        for transfer_id in range(1, count + 1):
            statements = axion_ledger_transaction(transfer_id)
            t0 = time.perf_counter()
            for statement in statements:
                client.query(statement)
            latencies.append((time.perf_counter() - t0) * 1000.0)
        timed_end = time.perf_counter()

        expected_final_1 = TB_INITIAL_BALANCE - count
        expected_final_2 = count
        balances_raw = client.query(
            "SELECT id, balance FROM accounts ORDER BY id"
        ).rows
        balances = [[int(cell) for cell in row] for row in balances_raw]
        if balances != [[1, expected_final_1], [2, expected_final_2]]:
            raise RuntimeError(
                f"Axion final balances mismatch: actual={balances} "
                f"expected=[[1, {expected_final_1}], [2, {expected_final_2}]]"
            )
        agg_columns = client.query(
            "SELECT COUNT(*), SUM(amount), MIN(id), MAX(id), SUM(debit), SUM(credit) "
            "FROM transfers"
        ).rows
        if len(agg_columns) != 1 or len(agg_columns[0]) != 6:
            raise RuntimeError(f"Axion transfers aggregate shape mismatch: {agg_columns}")
        count_actual, sum_amount, min_id, max_id, sum_debit, sum_credit = [
            int(cell) for cell in agg_columns[0]
        ]
        expected_agg = [count, count, 1, count, count, 2 * count]
        actual_agg = [count_actual, sum_amount, min_id, max_id, sum_debit, sum_credit]
        if actual_agg != expected_agg:
            raise RuntimeError(
                f"Axion transfers aggregate mismatch: actual={actual_agg} expected={expected_agg}"
            )

        summary = summarize_latencies(latencies)
        wall_ms = (timed_end - timed_start) * 1000.0
        return {
            "count": count,
            "engine": "axion",
            "unit": "transfer transaction (BEGIN, 2 UPDATEs, INSERT, COMMIT)",
            "batch_size": 1,
            "commands": count,
            "transfers": count,
            "statements_per_transfer": AXION_STATEMENTS_PER_TRANSFER,
            "txn_latency_ms": summary,
            "wall_ms": round(wall_ms, 4),
            "transfers_per_sec": round(count / (wall_ms / 1000.0), 2) if wall_ms > 0 else None,
            "transfers_per_sec_from_command_latency": round(
                count / (wall_ms / 1000.0), 2
            ) if wall_ms > 0 else None,
            "verification": {
                "ok": True,
                "final_account_balances": balances,
                "transfers_aggregate": {
                    "count": count_actual,
                    "sum_amount": sum_amount,
                    "min_id": min_id,
                    "max_id": max_id,
                    "sum_debit": sum_debit,
                    "sum_credit": sum_credit,
                },
            },
            "notes": (
                "AxionDB is a single node over TCP PGWire with a stdlib simple-query "
                "v3 client; each timed op is 5 sequential client round-trips "
                "(BEGIN, two literal UPDATEs, INSERT, COMMIT) with server-default "
                "LSM/WAL durability. UPDATE SET expressions are not supported, so "
                "the client computes literal final balances."
            ),
        }
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
        server.stop()


def render_markdown(payload: dict[str, Any]) -> str:
    params = payload["parameters"]
    lines = [
        "# AxionDB Ledger vs TigerBeetle",
        "",
        f"- Generated (UTC): {payload['generated_at_utc']}",
        f"- Parameters: `counts={params['counts']}`, `seed={params['seed']}`, "
        f"`tb_batch={params['tb_batch']}`, initial Axion balance="
        f"`{params['initial_balance']}`",
        f"- Python: {payload['environment']['python']}; platform: "
        f"{payload['environment']['platform']}",
        "",
        "| Count | Engine | Unit | Wall transfers/s | Command-latency transfers/s | p50 (ms) | p95 (ms) | p99 (ms) | Verify |",
        "| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for r in payload["results"]:
        latency = (
            r["txn_latency_ms"]
            if r["engine"] == "axion"
            else r["timed_transfer_latency_ms"]
        )
        lat = latency["latency_ms"]
        units_note = r["unit"]
        if r["engine"] == "tigerbeetle":
            units_note += " (per-command timing)"
        lines.append(
            f"| {r['count']:,} | {r['engine']} | {units_note} | "
            f"{r['transfers_per_sec']:,.2f} | "
            f"{r['transfers_per_sec_from_command_latency']:,.2f} | "
            f"{lat['p50']:.4f} | {lat['p95']:.4f} | {lat['p99']:.4f} | "
            f"{'OK' if r['verification']['ok'] else 'FAIL'} |"
        )
    skipped = payload.get("skipped", {})
    if skipped:
        lines += ["", "## Skipped", ""]
        for name, reason in skipped.items():
            lines.append(f"- **{name}**: {reason}")
    lines += ["", "## Notes", ""]
    for note in payload.get("notes", []):
        lines.append(f"- {note}")
    lines.append("")
    return "\n".join(lines)


def positive_int(value: str) -> int:
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be >= 1")
    return parsed


def parse_counts(text: str) -> list[int]:
    counts = [int(part.strip()) for part in text.split(",") if part.strip()]
    if not counts or any(count < 1 for count in counts):
        raise argparse.ArgumentTypeError("counts must be positive comma-separated ints")
    return counts


def self_check() -> int:
    assert tb_transfer_batch_cmd(1, 2) == (
        "create_transfers id=1 debit_account_id=1 credit_account_id=2 "
        "amount=1 ledger=1 code=1, id=2 debit_account_id=1 credit_account_id=2 "
        "amount=1 ledger=1 code=1"
    )
    assert len(tb_transfer_batch_cmd(1, TB_MAX_SAFE_BATCH)) <= 512
    statements = axion_ledger_transaction(7)
    assert statements == [
        "BEGIN",
        f"UPDATE accounts SET balance = {TB_INITIAL_BALANCE - 7} WHERE id = 1",
        "UPDATE accounts SET balance = 7 WHERE id = 2",
        "INSERT INTO transfers (id, debit, credit, amount) VALUES (7, 1, 2, 1)",
        "COMMIT",
    ]
    assert percentile_nearest_rank([1.0, 2.0, 3.0, 4.0], 50) == 2.0
    summary = summarize_latencies([1.0, 2.0, 3.0, 4.0])
    assert summary["ops"] == 4 and summary["latency_ms"]["p95"] == 4.0
    statuses = STATUS_RE.findall('{"status": "tigerbeetle.CreateTransferStatus.created"}')
    assert statuses == ["tigerbeetle.CreateTransferStatus.created"]
    print("self-check: OK")
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Benchmark AxionDB SQL ledger transactions vs TigerBeetle REPL."
    )
    parser.add_argument("--counts", type=parse_counts, default=parse_counts("1000,10000"))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--axion-bin", default="axion")
    parser.add_argument("--tigerbeetle-bin", default=None)
    parser.add_argument("--tb-batch", type=positive_int, default=TB_BATCH_DEFAULT)
    parser.add_argument("--tmpfs-dir", default="/dev/shm")
    parser.add_argument("--skip-axion", action="store_true")
    parser.add_argument("--skip-tigerbeetle", action="store_true")
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    parser.add_argument("--self-check", action="store_true")
    args = parser.parse_args(argv)
    if args.self_check:
        return self_check()
    if args.tb_batch > TB_MAX_SAFE_BATCH:
        print(
            f"error: --tb-batch must be <= {TB_MAX_SAFE_BATCH} "
            "(TigerBeetle REPL line-editor input limit)",
            file=sys.stderr,
        )
        return 2
    if not args.skip_tigerbeetle and not args.tigerbeetle_bin:
        print("error: --tigerbeetle-bin is required unless --skip-tigerbeetle", file=sys.stderr)
        return 2

    axion_bin = None
    skipped: dict[str, str] = {}
    if not args.skip_axion:
        resolved = shutil.which(args.axion_bin) if os.sep not in args.axion_bin else args.axion_bin
        if not resolved or not os.path.exists(resolved):
            skipped["axion"] = f"axion binary not found: {args.axion_bin}"
        else:
            axion_bin = resolved
    tb_bin = None
    if not args.skip_tigerbeetle:
        resolved_tb = (
            shutil.which(args.tigerbeetle_bin)
            if os.sep not in args.tigerbeetle_bin
            else args.tigerbeetle_bin
        )
        if not resolved_tb or not os.path.exists(resolved_tb):
            skipped["tigerbeetle"] = f"tigerbeetle binary not found: {args.tigerbeetle_bin}"
        else:
            tb_bin = resolved_tb
    if args.tmpfs_dir and not os.path.isdir(args.tmpfs_dir):
        print(f"error: tmpfs dir does not exist: {args.tmpfs_dir}", file=sys.stderr)
        return 2

    results: list[dict[str, Any]] = []
    engine_info = {
        "axion": {
            "mode": "fresh `axion serve` per count; temp data dir; TCP PGWire, stdlib client",
            "client": "scripts/bench_compare.py PgWireClient simple Query",
            "durability": "server defaults (LSM/WAL; COMMIT flush)",
        },
        "tigerbeetle": {
            "mode": "single-node --development replica per count on tmpfs data file",
            "client": "tigerbeetle repl via PTY with cursor-response emulation",
            "protocol": "create_accounts/create_transfers JSON status responses",
        },
    }
    for count in args.counts:
        if tb_bin is not None:
            print(f"[ledger] TigerBeetle count={count} ...", file=sys.stderr, flush=True)
            results.append(run_tigerbeetle(tb_bin, count, args.tb_batch, args.tmpfs_dir))
        if axion_bin is not None:
            print(f"[ledger] AxionDB count={count} ...", file=sys.stderr, flush=True)
            results.append(run_axion(axion_bin, count))

    payload: dict[str, Any] = {
        "schema_version": 1,
        "generated_at_utc": _dt.datetime.now(_dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "environment": {
            "python": sys.version.split()[0],
            "platform": __import__("platform").platform(),
            "engines": engine_info,
        },
        "parameters": {
            "counts": args.counts,
            "seed": args.seed,
            "tb_batch": args.tb_batch,
            "initial_balance": TB_INITIAL_BALANCE,
            "amount_per_transfer": 1,
            "debit_account": 1,
            "credit_account": 2,
            "axion_statements_per_transfer": AXION_STATEMENTS_PER_TRANSFER,
            "percentile_method": "nearest-rank",
        },
        "results": sorted(results, key=lambda r: (r["count"], r["engine"] == "tigerbeetle")),
        "skipped": skipped,
        "notes": [
            "Native financial ledger (TigerBeetle create_transfers) vs AxionDB relational SQL transaction over PGWire; clients, protocol, and storage engines differ.",
            "TigerBeetle REPL batches up to --tb-batch (default 5; 6 also worked) transfers per create_transfers line because the ~512-byte line editor input buffer rejects longer commands; timing is per command and includes REPL/PTY/JSON output overhead, while AxionDB timing is per 5-statement transaction over TCP.",
            "AxionDB uses a fresh server and data directory per count; TigerBeetle formats/starts a fresh single-node --development replica per count on a temporary /dev/shm data file (~1.1 GiB) and removes it afterwards.",
            "Both engines run on this host with tmpfs-backed test data (/dev/shm and /tmp); results are not physical-disk durability measurements and are non-authoritative local numbers.",
            "Verification is untimed and checks final sums/balances and first/last transfer fields; no concurrency or crash-recovery testing is included.",
        ],
    }
    markdown = render_markdown(payload)
    if args.json_out:
        path = Path(args.json_out)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    if args.markdown_out:
        path = Path(args.markdown_out)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(markdown, encoding="utf-8")
    sys.stdout.write(markdown)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (RuntimeError, ValueError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        raise SystemExit(1)
