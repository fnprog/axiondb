#!/usr/bin/env python3
"""Physical-disk durability, fsync, and SIGKILL/torn-WAL recovery validation.

Stdlib only. Runs the Rust `axion-durability-bench` matrix on a bounded real-disk
directory and on tmpfs, measures raw fsync latency/throughput on both, and drives
``axion serve`` through SIGKILL/restart plus torn/corrupt WAL tail repair for
plaintext and encrypted data directories. All temporary data is bounded and
removed on exit. See docs/durability-physical.md for methodology and limits.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import os
import platform
import shutil
import struct
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))
from bench_compare import PgWireClient  # noqa: E402

WAL_FILE_MAGIC = 0x41585746
WAL_FRAME_MAGIC = 0x4158574C
WAL_FILE_HEADER = 8
WAL_FRAME_HEADER = 20


def value_for(seed: int, row_id: int, value_bytes: int) -> str:
    prefix = f"v-{seed}-{row_id:010}-"
    if len(prefix) < value_bytes:
        return prefix + "x" * (value_bytes - len(prefix))
    return prefix[:value_bytes]


def latency_stats(samples_ns: list[int]) -> dict[str, float]:
    if not samples_ns:
        return {"count": 0, "min_ms": 0.0, "mean_ms": 0.0, "p50_ms": 0.0,
                "p95_ms": 0.0, "p99_ms": 0.0, "max_ms": 0.0}
    ordered = sorted(samples_ns)
    n = len(ordered)

    def pct(p: int) -> float:
        rank = max(1, math.ceil(n * p / 100))
        return ordered[min(rank - 1, n - 1)] / 1_000_000.0

    return {
        "count": n,
        "min_ms": ordered[0] / 1_000_000.0,
        "mean_ms": (sum(ordered) / n) / 1_000_000.0,
        "p50_ms": pct(50),
        "p95_ms": pct(95),
        "p99_ms": pct(99),
        "max_ms": ordered[-1] / 1_000_000.0,
    }


def fs_type(path: Path) -> str:
    probe = path
    while not probe.exists() and probe.parent != probe:
        probe = probe.parent
    try:
        out = subprocess.run(["stat", "-f", "-c", "%T", str(probe)],
                             capture_output=True, text=True, timeout=10)
        return out.stdout.strip() if out.returncode == 0 else "unknown"
    except Exception:
        return "unknown"


def free_bytes(path: Path) -> int | None:
    probe = path
    while not probe.exists() and probe.parent != probe:
        probe = probe.parent
    try:
        return shutil.disk_usage(probe).free
    except OSError:
        return None


def run_fsync_probe(root: Path, iterations: int, block_bytes: int) -> dict[str, Any]:
    probe_dir = root / "fsync-probe"
    probe_dir.mkdir(parents=True, exist_ok=True)
    path = probe_dir / f"fsync-{block_bytes}.bin"
    data = os.urandom(4096)
    buf = (data * ((block_bytes + len(data) - 1) // len(data)))[:block_bytes]
    samples: list[int] = []
    fd = os.open(path, os.O_CREAT | os.O_TRUNC | os.O_RDWR, 0o600)
    try:
        os.write(fd, buf)
        os.fsync(fd)
        for _ in range(iterations):
            t = time.perf_counter_ns()
            os.pwrite(fd, buf, 0)
            os.fsync(fd)
            samples.append(time.perf_counter_ns() - t)
    finally:
        os.close(fd)
        try:
            path.unlink()
        except OSError:
            pass
    stats = latency_stats(samples)
    mean_ms = stats["mean_ms"]
    mb_s = (block_bytes / (1024 * 1024)) / (mean_ms / 1000.0) if mean_ms > 0 else 0.0
    return {
        "block_bytes": block_bytes,
        "iterations": iterations,
        "fsync": stats,
        "mean_mb_per_sec": mb_s,
    }


def run_rust_bench(bench_bin: Path, root: Path, args: argparse.Namespace) -> dict[str, Any]:
    root.mkdir(parents=True, exist_ok=True)
    json_out = root / "bench.json"
    md_out = root / "bench.md"
    cmd = [
        str(bench_bin),
        "--tmp-root", str(root / "data"),
        "--rows", str(args.rows),
        "--batch-size", str(args.batch_size),
        "--txn-rows", str(args.txn_rows),
        "--checkpoint-rounds", str(args.checkpoint_rounds),
        "--checkpoint-rows", str(args.checkpoint_rows),
        "--backup-rows", str(args.backup_rows),
        "--seed", str(args.seed),
        "--json-out", str(json_out),
        "--markdown-out", str(md_out),
    ]
    t = time.perf_counter_ns()
    proc = subprocess.run(cmd, capture_output=True, text=True,
                          timeout=args.bench_timeout_secs)
    elapsed_ms = (time.perf_counter_ns() - t) / 1_000_000.0
    result: dict[str, Any] = {
        "command": cmd,
        "returncode": proc.returncode,
        "elapsed_ms": elapsed_ms,
        "stdout_tail": proc.stdout[-2000:],
        "stderr_tail": proc.stderr[-2000:],
        "ok": False,
    }
    if proc.returncode != 0:
        return result
    try:
        report = json.loads(json_out.read_text())
    except Exception as exc:
        result["error"] = f"cannot parse bench JSON: {exc}"
        return result
    result.update({
        "report": report,
        "ok": bool(report.get("ok")),
        "cases": report.get("cases", []),
        "backups": report.get("backups", []),
    })
    return result


def summarize_cases(report: dict[str, Any] | None) -> list[dict[str, Any]]:
    if not report:
        return []
    out = []
    for case in report.get("cases", []):
        single = case.get("single_row_insert", {})
        batch = case.get("batched_insert", {})
        txn = case.get("transaction", {})
        ckpt = case.get("checkpoint", {})
        out.append({
            "id": case["id"],
            "sync_policy": case["sync_policy"],
            "encrypted": case["encrypted"],
            "ok": case["ok"],
            "single_ops_s": single.get("ops_per_sec", 0.0),
            "single_p50_us": single.get("latency", {}).get("p50_us", 0.0),
            "single_p99_us": single.get("latency", {}).get("p99_us", 0.0),
            "batch_ops_s": batch.get("ops_per_sec", 0.0),
            "txn_ops_s": txn.get("ops_per_sec", 0.0),
            "checkpoint_ops_s": ckpt.get("ops_per_sec", 0.0),
            "checkpoint_p50_us": ckpt.get("latency", {}).get("p50_us", 0.0),
            "checkpoint_p99_us": ckpt.get("latency", {}).get("p99_us", 0.0),
            "reopen_open_ms": case.get("reopen", {}).get("open_ms", 0.0),
            "verify_ms": case.get("verify_repair", {}).get("clean_verify_ms", 0.0),
            "repair_ms": case.get("verify_repair", {}).get("repair_ms", 0.0),
            "disk_bytes": case.get("disk_bytes", 0),
        })
    return out


def summarize_backups(report: dict[str, Any] | None) -> list[dict[str, Any]]:
    if not report:
        return []
    out = []
    for b in report.get("backups", []):
        out.append({
            "id": b["id"],
            "encrypted_data_env": b["encrypted_data_env"],
            "ok": b["ok"],
            "rows": b["rows"],
            "full_backup_ms": b["full_backup_ms"],
            "full_backup_mb_s": b["full_backup_mb_per_sec"],
            "incremental_ms": b["incremental_backup_ms"],
            "restore_ms": b["restore_ms"],
            "restore_mb_s": b["restore_mb_per_sec"],
            "verify_ok": b["verify_backup_ok"],
        })
    return out


def free_port() -> int:
    import socket
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def wait_pg(port: int, proc: subprocess.Popen[str], timeout: float = 20.0) -> PgWireClient:
    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"axion serve exited with code {proc.returncode}")
        try:
            client = PgWireClient("127.0.0.1", port, "axion", "axion", None, timeout=10.0)
            client.query("SELECT 1;")
            return client
        except Exception as exc:
            last = exc
            time.sleep(0.05)
    raise RuntimeError(f"timed out waiting for PGWire: {last}")


def start_serve(
    axion_bin: Path, data_dir: Path, port: int, key_file: Path | None,
    log_path: Path,
) -> subprocess.Popen[str]:
    cmd = [
        str(axion_bin), "serve",
        "--data-dir", str(data_dir),
        "--addr", f"127.0.0.1:{port}",
        "--maintenance-interval-ms", "0",
        "--state-flush-interval-ms", "0",
        "--shutdown-grace-ms", "200",
    ]
    if key_file is not None:
        cmd.extend(["--data-key-file", str(key_file)])
    log = open(log_path, "w")
    proc = subprocess.Popen(cmd, stdout=log, stderr=subprocess.STDOUT, text=True)
    proc._durabench_log = log  # type: ignore[attr-defined]
    return proc


def stop_serve(proc: subprocess.Popen[str] | None, kill: bool) -> None:
    if proc is None:
        return
    try:
        if proc.poll() is None:
            if kill:
                proc.kill()
            else:
                proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=10)
    finally:
        log = getattr(proc, "_durabench_log", None)
        if log is not None:
            log.close()


def fetch_rows(client: PgWireClient) -> list[tuple[int, str]]:
    res = client.query("SELECT id, val FROM crash_items ORDER BY id;")
    return [(int(r[0]), str(r[1])) for r in res.rows]


def verify_cmd(
    axion_bin: Path, data_dir: Path, key_file: Path | None, repair: bool = False
) -> subprocess.CompletedProcess[str]:
    cmd = [str(axion_bin), "verify", "--data-dir", str(data_dir), "--prefix", "axion"]
    if repair:
        cmd.append("--repair")
    if key_file is not None:
        cmd.extend(["--data-key-file", str(key_file)])
    return subprocess.run(cmd, capture_output=True, text=True, timeout=60)


def active_wal_path(data_dir: Path, prefix: str = "axion") -> Path:
    manifest = data_dir / f"{prefix}.manifest"
    gen = 1
    if manifest.is_file():
        raw = manifest.read_bytes()
        if len(raw) >= 16 and int.from_bytes(raw[0:4], "little") == 0x41584C4D:
            gen = int.from_bytes(raw[8:16], "little")
    return data_dir / f"{prefix}.wal.{gen:016x}"


def parse_wal_frames(raw: bytes) -> list[tuple[int, int]]:
    if len(raw) < WAL_FILE_HEADER:
        return []
    if int.from_bytes(raw[0:4], "little") != WAL_FILE_MAGIC:
        return []
    frames: list[tuple[int, int]] = []
    off = WAL_FILE_HEADER
    while off + WAL_FRAME_HEADER <= len(raw):
        fmagic, _lsn, plen, _crc = struct.unpack_from("<IQII", raw, off)
        if fmagic != WAL_FRAME_MAGIC:
            break
        end = off + WAL_FRAME_HEADER + plen
        if end > len(raw):
            break
        frames.append((off, end))
        off = end
    return frames


def append_tail(path: Path, data: bytes) -> None:
    fd = os.open(path, os.O_RDWR)
    try:
        os.lseek(fd, 0, os.SEEK_END)
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)


def corrupt_last_byte(path: Path) -> None:
    fd = os.open(path, os.O_RDWR)
    try:
        size = os.fstat(fd).st_size
        pos = max(0, size - 1)
        cur = os.pread(fd, 1, pos)
        os.pwrite(fd, bytes([cur[0] ^ 0x5A]) if cur else b"\x00", pos)
        os.fsync(fd)
    finally:
        os.close(fd)


def truncate_last_frame(path: Path) -> tuple[int, int, int] | None:
    raw = path.read_bytes()
    frames = parse_wal_frames(raw)
    if not frames:
        return None
    start, end = frames[-1]
    new_len = start + max(1, (end - start) // 2)
    fd = os.open(path, os.O_RDWR)
    try:
        os.ftruncate(fd, new_len)
        os.fsync(fd)
    finally:
        os.close(fd)
    return len(raw), new_len, len(frames)


def run_crash_mode(
    axion_bin: Path, run_dir: Path, mode: str, args: argparse.Namespace
) -> dict[str, Any]:
    data_dir = run_dir / f"crash_{mode}" / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    key_file = None
    if mode == "encrypted":
        key_file = run_dir / f"{mode}.key"
        key_file.write_text("22" * 32 + "\n")
        os.chmod(key_file, 0o600)
    rounds: list[dict[str, Any]] = []
    ok = True
    seed = args.seed
    value_bytes = args.value_bytes
    rows_per_batch = args.crash_rows
    proc = None
    client = None
    next_id = 0
    try:
        port = free_port()
        proc = start_serve(axion_bin, data_dir, port, key_file,
                           run_dir / f"serve_{mode}_0.log")
        client = wait_pg(port, proc)
        client.query("CREATE TABLE crash_items (id INT PRIMARY KEY, val TEXT NOT NULL);")

        def insert_batch(count: int) -> None:
            nonlocal next_id
            for _ in range(count):
                rid = next_id
                client.query(
                    f"INSERT INTO crash_items (id, val) VALUES "
                    f"({rid}, '{value_for(seed, rid, value_bytes)}');"
                )
                next_id += 1
            pre_rows = fetch_rows(client)
            assert len(pre_rows) == next_id, f"pre-insert count {len(pre_rows)} != {next_id}"
            assert all(val == value_for(seed, rid, value_bytes) for rid, val in pre_rows)

        def restart_check(label: str, expected_rows: int, allow_one_lost: bool = False):
            nonlocal proc, client
            port2 = free_port()
            t = time.monotonic()
            proc = start_serve(axion_bin, data_dir, port2, key_file,
                               run_dir / f"serve_{mode}_{label}.log")
            client = wait_pg(port2, proc)
            restart_ms = (time.monotonic() - t) * 1000.0
            rows = fetch_rows(client)
            cnt = len(rows)
            if allow_one_lost:
                valid = cnt in (expected_rows, expected_rows - 1)
            else:
                valid = cnt == expected_rows
            values_ok = all(
                rid == idx and val == value_for(seed, rid, value_bytes)
                for idx, (rid, val) in enumerate(rows)
            )
            return {"restart_ms": restart_ms, "rows": cnt, "values_ok": values_ok,
                    "ok": valid and values_ok}

        if key_file is not None:
            # EncryptedEnv files are authenticated 4 KiB block envelopes with a logical
            # length header; raw trailing bytes beyond logical_len are ignored. Exercise
            # SIGKILL/restart durability here; plaintext covers raw WAL-tail repair.
            for rnd in range(1, 4):
                insert_batch(rows_per_batch)
                committed = next_id
                client.close()
                client = None
                stop_serve(proc, kill=True)
                proc = None
                v_clean = verify_cmd(axion_bin, data_dir, key_file)
                restart = restart_check(f"enc{rnd}", committed)
                rnd_ok = v_clean.returncode == 0 and restart["ok"]
                rounds.append({
                    "round": rnd, "fault": "sigkill_restart_clean_verify",
                    "committed_rows": committed,
                    "verify_faulty_rc": v_clean.returncode,
                    "repair_rc": 0, "restart": restart, "ok": rnd_ok,
                })
                ok = ok and rnd_ok
            return {"mode": mode, "data_key": True, "rounds": rounds, "ok": ok}

        # Round 1: kill after committed inserts; append a torn partial WAL frame tail.
        insert_batch(rows_per_batch)
        committed = next_id
        client.close()
        client = None
        stop_serve(proc, kill=True)
        proc = None
        v_clean = verify_cmd(axion_bin, data_dir, key_file)
        wal = active_wal_path(data_dir)
        append_tail(wal, b"\x4c\x57\x58\x41\x7f\x00\x00\x00\x00\x00\x00\x00")
        v_torn = verify_cmd(axion_bin, data_dir, key_file)
        r_torn = verify_cmd(axion_bin, data_dir, key_file, repair=True)
        v_after = verify_cmd(axion_bin, data_dir, key_file)
        restart = restart_check("r1", committed)
        r1_ok = (v_clean.returncode == 0 and v_torn.returncode != 0
                 and r_torn.returncode == 0 and v_after.returncode == 0
                 and restart["ok"])
        rounds.append({
            "round": 1, "fault": "append_torn_wal_tail", "committed_rows": committed,
            "verify_clean_rc": v_clean.returncode,
            "verify_faulty_rc": v_torn.returncode,
            "verify_faulty_output": (v_torn.stdout + v_torn.stderr).strip()[-500:],
            "repair_rc": r_torn.returncode,
            "repair_output": (r_torn.stdout + r_torn.stderr).strip()[-500:],
            "verify_after_rc": v_after.returncode,
            "restart": restart, "ok": r1_ok,
        })
        ok = ok and r1_ok

        # Round 2: insert more rows, kill, append + corrupt the WAL tail.
        insert_batch(rows_per_batch)
        committed = next_id
        client.close()
        client = None
        stop_serve(proc, kill=True)
        proc = None
        wal = active_wal_path(data_dir)
        append_tail(wal, b"\xde\xad\xbe\xef" * 8)
        corrupt_last_byte(wal)
        v_torn = verify_cmd(axion_bin, data_dir, key_file)
        r_torn = verify_cmd(axion_bin, data_dir, key_file, repair=True)
        v_after = verify_cmd(axion_bin, data_dir, key_file)
        restart = restart_check("r2", committed)
        r2_ok = (v_torn.returncode != 0 and r_torn.returncode == 0
                 and v_after.returncode == 0 and restart["ok"])
        rounds.append({
            "round": 2, "fault": "corrupt_wal_tail", "committed_rows": committed,
            "verify_faulty_rc": v_torn.returncode,
            "verify_faulty_output": (v_torn.stdout + v_torn.stderr).strip()[-500:],
            "repair_rc": r_torn.returncode,
            "repair_output": (r_torn.stdout + r_torn.stderr).strip()[-500:],
            "verify_after_rc": v_after.returncode,
            "restart": restart, "ok": r2_ok,
        })
        ok = ok and r2_ok

        # Round 3: kill, then tear the last committed WAL frame mid-frame.
        insert_batch(1)
        committed = next_id
        client.close()
        client = None
        stop_serve(proc, kill=True)
        proc = None
        wal = active_wal_path(data_dir)
        trunc_info = truncate_last_frame(wal)
        v_torn = verify_cmd(axion_bin, data_dir, key_file)
        r_torn = verify_cmd(axion_bin, data_dir, key_file, repair=True)
        v_after = verify_cmd(axion_bin, data_dir, key_file)
        restart = restart_check("r3", committed, allow_one_lost=True)
        recovered_rows = fetch_rows(client)
        post_id = next_id + 10
        client.query(
            f"INSERT INTO crash_items (id, val) VALUES "
            f"({post_id}, '{value_for(seed, post_id, value_bytes)}');"
        )
        client.close()
        client = None
        stop_serve(proc, kill=True)
        proc = None
        port3 = free_port()
        proc = start_serve(axion_bin, data_dir, port3, key_file,
                           run_dir / f"serve_{mode}_final.log")
        client = wait_pg(port3, proc)
        final_rows = fetch_rows(client)
        client.close()
        client = None
        stop_serve(proc, kill=True)
        proc = None
        expected_rows_final = recovered_rows + [
            (post_id, value_for(seed, post_id, value_bytes))
        ]
        final_verify = verify_cmd(axion_bin, data_dir, key_file)
        final_ok = final_rows == expected_rows_final and final_verify.returncode == 0
        r3_ok = (trunc_info is not None and v_torn.returncode != 0
                 and r_torn.returncode == 0 and v_after.returncode == 0
                 and restart["ok"] and final_ok)
        rounds.append({
            "round": 3, "fault": "truncate_last_wal_frame",
            "committed_rows": committed, "truncate": trunc_info,
            "verify_faulty_rc": v_torn.returncode,
            "verify_faulty_output": (v_torn.stdout + v_torn.stderr).strip()[-500:],
            "repair_rc": r_torn.returncode,
            "repair_output": (r_torn.stdout + r_torn.stderr).strip()[-500:],
            "verify_after_rc": v_after.returncode,
            "restart": restart, "post_repair_rows": len(recovered_rows),
            "post_repair_write_ok": final_ok,
            "final_rows_len": len(final_rows),
            "final_verify_rc": final_verify.returncode,
            "final_verify_out": (final_verify.stdout + final_verify.stderr).strip()[-500:],
            "ok": r3_ok,
        })
        ok = ok and r3_ok
        return {"mode": mode, "data_key": False, "rounds": rounds, "ok": ok}
    except Exception as exc:
        return {"mode": mode, "rounds": rounds, "error": f"{type(exc).__name__}: {exc}",
                "ok": False}
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                pass
        stop_serve(proc, kill=True)


def render_markdown(report: dict[str, Any]) -> str:
    lines: list[str] = []
    meta = report["meta"]
    lines.append("# Physical-disk durability & power-cut validation")
    lines.append("")
    lines.append(
        f"Host: {meta['platform']} | CPUs: {meta['cpu_count']} | UTC: {meta['timestamp']} | "
        f"disk root: `{meta['disk_root']}` ({meta['disk_fs']}) | tmpfs root: "
        f"`{meta['tmpfs_root']}` ({meta['tmpfs_fs']})"
    )
    lines.append("")
    lines.append(f"**Overall: {'OK' if report['ok'] else 'FAIL'}**")
    lines.append("")

    lines.append("## Raw fsync latency / throughput (real disk vs tmpfs)")
    lines.append("")
    lines.append(
        "| Block bytes | Iterations | Disk p50 ms | Disk p95 ms | Disk mean MB/s | "
        "tmpfs p50 ms | tmpfs p95 ms | tmpfs mean MB/s | Disk/tmpfs p50 |"
    )
    lines.append("| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    for key in sorted(report["fsync"].get("disk", {}).keys(), key=int):
        d = report["fsync"]["disk"][key]
        t = report["fsync"]["tmpfs"][key]
        ratio = (d["fsync"]["p50_ms"] / t["fsync"]["p50_ms"]
                 if t["fsync"]["p50_ms"] > 0 else 0.0)
        lines.append(
            f"| {int(key):,} | {d['iterations']} | {d['fsync']['p50_ms']:.4f} | "
            f"{d['fsync']['p95_ms']:.4f} | {d['mean_mb_per_sec']:.2f} | "
            f"{t['fsync']['p50_ms']:.4f} | {t['fsync']['p95_ms']:.4f} | "
            f"{t['mean_mb_per_sec']:.2f} | {ratio:.3f}x |"
        )
    lines.append("")

    for label, summary in (("Real disk", report["bench"]["disk"]),
                           ("tmpfs", report["bench"]["tmpfs"])):
        lines.append(f"## AxionDB durability matrix on {label}")
        lines.append("")
        if not summary:
            lines.append("Skipped.")
            lines.append("")
            continue
        if not summary.get("ok"):
            err = summary.get("error") or summary.get("stderr_tail", "")
            lines.append(f"Benchmark did not complete OK (rc={summary.get('returncode')}): {err}")
            lines.append("")
            continue
        lines.append(
            "| Config | Sync policy | Enc | Single ops/s | Single p50 us | Single p99 us | "
            "Checkpoint ops/s | Checkpoint p50 us | Checkpoint p99 us | Reopen ms | "
            "Verify ms | Repair ms | OK |"
        )
        lines.append("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |")
        for c in summary["cases"]:
            lines.append(
                f"| {c['id']} | {c['sync_policy']} | {'yes' if c['encrypted'] else 'no'} | "
                f"{c['single_ops_s']:.1f} | {c['single_p50_us']:.1f} | {c['single_p99_us']:.1f} | "
                f"{c['checkpoint_ops_s']:.1f} | {c['checkpoint_p50_us']:.1f} | "
                f"{c['checkpoint_p99_us']:.1f} | {c['reopen_open_ms']:.2f} | "
                f"{c['verify_ms']:.2f} | {c['repair_ms']:.2f} | "
                f"{'ok' if c['ok'] else 'FAIL'} |"
            )
        lines.append("")
        lines.append(
            "| Backup config | Encrypted | Rows | Full ms | Full MB/s | Incremental ms | "
            "Restore ms | Restore MB/s | Verify | OK |"
        )
        lines.append("| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- | --- |")
        for b in summary["backups"]:
            lines.append(
                f"| {b['id']} | {'yes' if b['encrypted_data_env'] else 'no'} | {b['rows']} | "
                f"{b['full_backup_ms']:.2f} | {b['full_backup_mb_s']:.2f} | "
                f"{b['incremental_ms']:.2f} | {b['restore_ms']:.2f} | "
                f"{b['restore_mb_s']:.2f} | {'ok' if b['verify_ok'] else 'FAIL'} | "
                f"{'ok' if b['ok'] else 'FAIL'} |"
            )
        lines.append("")

    lines.append("## `axion serve` SIGKILL + torn/corrupt WAL tail recovery")
    lines.append("")
    for mode_result in report["crash"]:
        lines.append(f"### {mode_result['mode']} data directory")
        lines.append("")
        if mode_result.get("error"):
            lines.append(f"FAILED: {mode_result['error']}")
            lines.append("")
            continue
        lines.append(
            "| Round | Fault | Committed rows | Survived rows | Verify faulty rc | Repair rc | "
            "Post-repair write ok | Restart ms | OK |"
        )
        lines.append("| ---: | --- | ---: | ---: | ---: | ---: | --- | ---: | --- |")
        for r in mode_result["rounds"]:
            lines.append(
                f"| {r['round']} | {r['fault']} | {r['committed_rows']} | "
                f"{r['restart']['rows']} | {r['verify_faulty_rc']} | {r['repair_rc']} | "
                f"{r.get('post_repair_write_ok', '-')} | "
                f"{r['restart']['restart_ms']:.1f} | {'ok' if r['ok'] else 'FAIL'} |"
            )
        lines.append("")
    lines.append("## Limitations")
    lines.append("")
    for item in [
        "fsync latency/throughput uses sequential overlapping writes on one file; it is a device/filesystem probe, not a database benchmark.",
        "`axion serve` tests use default OnFlush semantics (TableEngine flushes WAL on statement completion) and kill the process with SIGKILL; SIGKILL still leaves OS page cache intact, so real power-loss requires disk/controller or VM power cut.",
        "Encrypted data dirs are exercised through SIGKILL/restart/verify; raw WAL-tail bytes appended beyond EncryptedEnv logical_len are ignored by the authenticated block format and are not used for torn-tail mutation there.",
        "Torn/corrupt WAL tail tests mutate only bytes beyond acknowledged committed frames (rounds 1-2) or tear the last single-row frame (round 3), so committed rows before that frame must survive; the torn frame itself is expected to be discarded.",
        "No directory fsync is implemented by OsEnv; on a real power loss, rename metadata (manifest/SST commit) may be lost even after file fsync. See docs/durability-physical.md.",
    ]:
        lines.append(f"- {item}")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--disk-root", default=str(Path.home() / ".axion-physicaldur-data"))
    parser.add_argument("--tmpfs-root", default="/dev/shm/axion-physicaldur-data")
    parser.add_argument("--axion-bin", default="target/release/axion")
    parser.add_argument("--bench-bin", default="target/release/axion-durability-bench")
    parser.add_argument("--rows", type=int, default=120)
    parser.add_argument("--batch-size", type=int, default=20)
    parser.add_argument("--txn-rows", type=int, default=10)
    parser.add_argument("--value-bytes", type=int, default=64)
    parser.add_argument("--checkpoint-rounds", type=int, default=6)
    parser.add_argument("--checkpoint-rows", type=int, default=10)
    parser.add_argument("--backup-rows", type=int, default=80)
    parser.add_argument("--fsync-4k-iters", type=int, default=40)
    parser.add_argument("--fsync-1m-iters", type=int, default=8)
    parser.add_argument("--crash-rows", type=int, default=8)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--markdown-out", default=None)
    parser.add_argument("--skip-bench", action="store_true")
    parser.add_argument("--skip-fsync", action="store_true")
    parser.add_argument("--skip-crash", action="store_true")
    parser.add_argument("--allow-tmpfs-disk", action="store_true")
    parser.add_argument("--bench-timeout-secs", type=float, default=300.0)
    args = parser.parse_args()

    disk_root = Path(args.disk_root).expanduser().resolve()
    tmpfs_root = Path(args.tmpfs_root).expanduser().resolve()
    axion_bin = Path(args.axion_bin).resolve()
    bench_bin = Path(args.bench_bin).resolve()
    if not args.skip_crash and not axion_bin.is_file():
        print(f"error: axion binary not found: {axion_bin}", file=sys.stderr)
        return 2
    if not args.skip_bench and not bench_bin.is_file():
        print(f"error: durability bench binary not found: {bench_bin}", file=sys.stderr)
        return 2

    disk_fs = fs_type(disk_root)
    tmpfs_fs = fs_type(tmpfs_root)
    if disk_fs == "tmpfs" and not args.allow_tmpfs_disk:
        print(f"error: --disk-root {disk_root} is tmpfs; pass a real-disk path", file=sys.stderr)
        return 2
    free = free_bytes(disk_root)
    if free is not None and free < 24 * 1024 * 1024:
        print(f"error: less than 24 MiB free at {disk_root} ({free} bytes)", file=sys.stderr)
        return 2

    stamp = f"{os.getpid()}-{int(time.time())}"
    run_id = f"run-{stamp}"
    disk_run = disk_root / run_id
    tmpfs_run = tmpfs_root / run_id
    json_out = Path(args.json_out) if args.json_out else Path(f"/tmp/opencode/physical_durability_{stamp}.json")
    md_out = Path(args.markdown_out) if args.markdown_out else Path(f"/tmp/opencode/physical_durability_{stamp}.md")

    report: dict[str, Any] = {
        "schema_version": 1,
        "meta": {
            "timestamp": dt.datetime.now(dt.timezone.utc).isoformat(),
            "platform": platform.platform(),
            "python": platform.python_version(),
            "cpu_count": os.cpu_count(),
            "disk_root": str(disk_root),
            "tmpfs_root": str(tmpfs_root),
            "disk_fs": disk_fs,
            "tmpfs_fs": tmpfs_fs,
            "disk_free_bytes": free,
        },
        "config": {
            "rows": args.rows, "batch_size": args.batch_size,
            "txn_rows": args.txn_rows, "value_bytes": args.value_bytes,
            "checkpoint_rounds": args.checkpoint_rounds,
            "checkpoint_rows": args.checkpoint_rows,
            "backup_rows": args.backup_rows,
            "crash_rows": args.crash_rows, "seed": args.seed,
        },
        "fsync": {"disk": {}, "tmpfs": {}},
        "bench": {"disk": {}, "tmpfs": {}},
        "crash": [],
    }
    try:
        disk_run.mkdir(parents=True, exist_ok=True)
        tmpfs_run.mkdir(parents=True, exist_ok=True)

        if not args.skip_fsync:
            for root, label in ((disk_run, "disk"), (tmpfs_run, "tmpfs")):
                report["fsync"][label]["4096"] = run_fsync_probe(root, args.fsync_4k_iters, 4096)
                report["fsync"][label]["1048576"] = run_fsync_probe(root, args.fsync_1m_iters, 1 << 20)

        bench_ok = True
        if not args.skip_bench:
            for root, label in ((disk_run, "disk"), (tmpfs_run, "tmpfs")):
                raw = run_rust_bench(bench_bin, root / "bench", args)
                report["bench"][label] = {
                    "ok": raw["ok"],
                    "returncode": raw["returncode"],
                    "elapsed_ms": raw["elapsed_ms"],
                    "error": raw.get("error"),
                    "stderr_tail": raw.get("stderr_tail", ""),
                    "cases": summarize_cases(raw.get("report")),
                    "backups": summarize_backups(raw.get("report")),
                }
                bench_ok = bench_ok and raw["ok"]

        crash_ok = True
        if not args.skip_crash:
            for mode in ("plaintext", "encrypted"):
                res = run_crash_mode(axion_bin, disk_run, mode, args)
                report["crash"].append(res)
                crash_ok = crash_ok and res["ok"]

        report["ok"] = bench_ok and crash_ok and all(
            not v.get("error") for v in report["fsync"]["disk"].values()
        )
        json_out.parent.mkdir(parents=True, exist_ok=True)
        json_out.write_text(json.dumps(report, indent=2) + "\n")
        md = render_markdown(report)
        md_out.parent.mkdir(parents=True, exist_ok=True)
        md_out.write_text(md)
        print(md)
        print(f"wrote {json_out} and {md_out}")
        return 0 if report["ok"] else 1
    finally:
        shutil.rmtree(disk_run, ignore_errors=True)
        shutil.rmtree(tmpfs_run, ignore_errors=True)
        for root in (disk_root, tmpfs_root):
            try:
                if root.is_dir() and not any(root.iterdir()):
                    root.rmdir()
            except OSError:
                pass


if __name__ == "__main__":
    raise SystemExit(main())
