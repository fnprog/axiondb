#!/usr/bin/env python3
"""Bounded QEMU power-cut test for AxionDB LSM (Always sync policy).

Boots a tiny initramfs with the host kernel and a static musl powercut_probe
binary, using a raw ext4 virtio disk with QEMU cache=writeback. The host kills
QEMU with SIGKILL after acknowledged synced writes, then reboots the same image
and verifies every acknowledged key survives plus verify/repair succeeds.
All artifacts are bounded under --disk-root and removed on exit.
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import stat
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent


def cpio_newc(entries: list[tuple[str, int, bytes, int]]) -> bytes:
    def pad(n: int) -> int:
        return (4 - (n % 4)) % 4
    out = bytearray()
    for ino, (name, mode, data, rdev) in enumerate(entries, start=1):
        name_b = name.encode()
        major, minor = (rdev >> 8) & 0xFF, rdev & 0xFF
        header = (
            b"070701"
            + f"{ino:08x}".encode()
            + f"{mode:08x}".encode()
            + f"{0:08x}".encode()
            + f"{0:08x}".encode()
            + f"{1:08x}".encode()
            + f"{0:08x}".encode()
            + f"{len(data):08x}".encode()
            + f"{0:08x}".encode()
            + f"{0:08x}".encode()
            + f"{major:08x}".encode()
            + f"{minor:08x}".encode()
            + f"{len(name_b) + 1:08x}".encode()
            + f"{0:08x}".encode()
        )
        assert len(header) == 110
        out.extend(header)
        out.extend(name_b + b"\0")
        out.extend(b"\0" * pad(len(header) + len(name_b) + 1))
        out.extend(data)
        out.extend(b"\0" * pad(len(data)))
    return bytes(out)


def build_initramfs(work: Path, probe: Path) -> Path:
    init_c = SCRIPT_DIR / "qemu_powercut_init.c"
    init_bin = work / "init"
    subprocess.run(
        ["gcc", "-static", "-O2", "-march=x86-64", "-mno-avx", str(init_c), "-o", str(init_bin)],
        check=True,
    )
    entries = [
        (".", stat.S_IFDIR | 0o755, b"", 0),
        ("dev", stat.S_IFDIR | 0o755, b"", 0),
        ("mnt", stat.S_IFDIR | 0o755, b"", 0),
        ("bin", stat.S_IFDIR | 0o755, b"", 0),
        ("dev/console", stat.S_IFCHR | 0o600, b"", 0x0501),
        ("dev/null", stat.S_IFCHR | 0o666, b"", 0x0103),
        ("init", stat.S_IFREG | 0o755, init_bin.read_bytes(), 0),
        ("bin/powercut_probe", stat.S_IFREG | 0o755, probe.read_bytes(), 0),
    ]
    path = work / "initramfs.cpio"
    path.write_bytes(cpio_newc(entries))
    return path


def qemu_cmd(args: argparse.Namespace, initrd: Path, disk: Path, mode: str, arg: str) -> list[str]:
    cmdline = (
        "console=ttyS0 panic=-1 rdinit=/init "
        f"pcmode={mode} pcdir=/mnt/pc pcarg={arg}"
    )
    return [
        args.qemu,
        "-m", args.memory_mb,
        "-smp", "1",
        "-cpu", "host",
        "-kernel", str(args.kernel),
        "-initrd", str(initrd),
        "-append", cmdline,
        "-drive", f"file={disk},format=raw,if=virtio,cache=writeback",
        "-nographic", "-no-reboot",
        "-accel", args.accel,
    ]


def run_qemu(args: argparse.Namespace, initrd: Path, disk: Path, mode: str,
             arg: str) -> subprocess.Popen[str]:
    return subprocess.Popen(
        qemu_cmd(args, initrd, disk, mode, arg),
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL,
        text=True,
        bufsize=1,
    )


def kill_qemu(proc: subprocess.Popen[str], sig: int) -> None:
    try:
        if proc.poll() is None:
            proc.send_signal(sig)
            proc.wait(timeout=5)
    except Exception:
        try:
            proc.kill()
            proc.wait(timeout=5)
        except Exception:
            pass


def test_round(args: argparse.Namespace, run_dir: Path, initrd: Path,
               round_idx: int, kill_delay_ms: int) -> dict[str, Any]:
    disk = run_dir / f"disk{round_idx}.img"
    if disk.exists():
        disk.unlink()
    with open(disk, "wb") as f:
        f.truncate(args.image_mb * 1024 * 1024)
    subprocess.run(["mkfs.ext4", "-q", "-F", str(disk)], check=True)

    proc = run_qemu(args, initrd, disk, "write", str(args.total))
    acked = 0
    saw_init = False
    kill_sent = False
    error = None
    boot_lines: list[str] = []
    deadline = time.monotonic() + args.boot_timeout_secs
    try:
        assert proc.stdout is not None
        while time.monotonic() < deadline:
            line = proc.stdout.readline()
            if not line:
                if proc.poll() is not None:
                    error = f"qemu exited early rc={proc.returncode}"
                    break
                continue
            line = line.strip()
            if len(boot_lines) < 40 and any(
                t in line for t in ("INIT:", "panic", "PROBE_", "Run /init", "VFS:", "EXT4-fs", "ACK ")
            ):
                boot_lines.append(line)
            if "INIT: mode=write" in line:
                saw_init = True
            if line.startswith("ACK "):
                try:
                    idx = int(line.split()[1])
                except ValueError:
                    continue
                acked = max(acked, idx + 1)
                if acked >= args.min_ack:
                    if kill_delay_ms > 0:
                        time.sleep(kill_delay_ms / 1000.0)
                    kill_qemu(proc, 9)
                    kill_sent = True
                    break
            if "PROBE_" in line or "panic" in line:
                error = line
                break
        if not kill_sent:
            kill_qemu(proc, 9)
            if not saw_init:
                error = error or "guest did not boot"
            elif acked < args.min_ack:
                error = error or f"only {acked} ACKs before timeout"
    finally:
        kill_qemu(proc, 9)

    if error or not kill_sent:
        return {"round": round_idx, "ok": False, "error": error, "acked": acked,
                "kill_delay_ms": kill_delay_ms, "boot_lines": boot_lines[-15:]}

    vproc = run_qemu(args, initrd, disk, "verify", str(acked))
    verify_ok = False
    verify_lines: list[str] = []
    verify_result = None
    deadline = time.monotonic() + args.verify_timeout_secs
    try:
        assert vproc.stdout is not None
        while time.monotonic() < deadline:
            line = vproc.stdout.readline()
            if not line:
                if vproc.poll() is not None:
                    break
                continue
            line = line.strip()
            if any(tag in line for tag in ("PRE_VERIFY", "REPAIR", "VERIFY", "INIT:", "panic", "ERR")):
                verify_lines.append(line)
            if line == "VERIFY_OK":
                verify_ok = True
                verify_result = line
                break
            if line == "VERIFY_FAIL":
                verify_result = line
                break
            if "VERIFY_DONE" in line:
                break
        if not verify_ok and verify_result is None:
            error = "verify guest timed out"
    finally:
        kill_qemu(vproc, 15)
        kill_qemu(vproc, 9)
    try:
        disk.unlink()
    except OSError:
        pass
    return {
        "round": round_idx,
        "kill_delay_ms": kill_delay_ms,
        "acked": acked,
        "verify_ok": verify_ok,
        "verify_lines": verify_lines[-12:],
        "ok": verify_ok,
        "error": error,
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--qemu", default="qemu-system-x86_64")
    parser.add_argument("--kernel", default="/boot/vmlinuz-linux-cachyos")
    parser.add_argument("--probe", default="target/x86_64-unknown-linux-musl/release/powercut_probe")
    parser.add_argument("--disk-root", default=str(Path.home() / ".axion-qemu-powercut"))
    parser.add_argument("--image-mb", type=int, default=32)
    parser.add_argument("--memory-mb", default="256M")
    parser.add_argument("--accel", default="kvm")
    parser.add_argument("--total", type=int, default=5000)
    parser.add_argument("--min-ack", type=int, default=55)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--boot-timeout-secs", type=float, default=30.0)
    parser.add_argument("--verify-timeout-secs", type=float, default=20.0)
    parser.add_argument("--json-out", default=None)
    args = parser.parse_args()

    probe = Path(args.probe).resolve()
    kernel = Path(args.kernel)
    if shutil.which(args.qemu) is None:
        print(f"error: {args.qemu} not found", file=sys.stderr)
        return 2
    if not kernel.is_file():
        print(f"error: kernel not found: {kernel}", file=sys.stderr)
        return 2
    if not probe.is_file():
        print(f"error: probe binary not found: {probe}\n"
              "build with: cargo build --release --target x86_64-unknown-linux-musl "
              "-p axion-durability-bench --bin powercut_probe", file=sys.stderr)
        return 2
    if shutil.which("mkfs.ext4") is None or shutil.which("gcc") is None:
        print("error: mkfs.ext4 and gcc are required", file=sys.stderr)
        return 2
    disk_root = Path(args.disk_root).expanduser().resolve()
    free = shutil.disk_usage(disk_root.parent if not disk_root.exists() else disk_root).free
    need = args.image_mb * 1024 * 1024 + 16 * 1024 * 1024
    if free < need:
        print(f"error: need at least {need} bytes free at {disk_root}, have {free}", file=sys.stderr)
        return 2

    run_id = f"run-{os.getpid()}-{int(time.time())}"
    run_dir = disk_root / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    report: dict[str, Any] = {
        "qemu": args.qemu, "kernel": str(kernel), "probe": str(probe),
        "image_mb": args.image_mb, "accel": args.accel,
        "total": args.total, "min_ack": args.min_ack, "rounds": [], "ok": False,
    }
    try:
        initrd = build_initramfs(run_dir, probe)
        delays = [0, 8, 20, 3]
        for i in range(args.rounds):
            delay = delays[i % len(delays)]
            result = test_round(args, run_dir, initrd, i + 1, delay)
            report["rounds"].append(result)
            print(f"qemu round {i + 1}: {json.dumps(result)}", flush=True)
        report["ok"] = all(r["ok"] for r in report["rounds"])
        if args.json_out:
            Path(args.json_out).write_text(json.dumps(report, indent=2) + "\n")
        print(f"qemu powercut: {'OK' if report['ok'] else 'FAIL'} "
              f"({sum(1 for r in report['rounds'] if r['ok'])}/{len(report['rounds'])} rounds)")
        return 0 if report["ok"] else 1
    finally:
        shutil.rmtree(run_dir, ignore_errors=True)
        try:
            if disk_root.is_dir() and not any(disk_root.iterdir()):
                disk_root.rmdir()
        except OSError:
            pass


if __name__ == "__main__":
    raise SystemExit(main())
