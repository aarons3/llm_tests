#!/usr/bin/env python3
"""Reusable automated benchmark runner for local LLMs via Pi + pi-llama-cpp + Strata.

Features:
- Verifies Strata active model (and auto-wakes Strata if its engine stopped unexpectedly)
- Supports empty greenfield working dirs OR seeded brownfield starter repos (--seed-dir)
- Stages Pi session logs outside run_dir so workspace stays clean during execution
- Enforces wall-clock timeout (--timeout), assistant turn cap (--max-turns),
  and cross-platform descendant child-process RAM watchdog (--max-child-ram-mb)
- Lossless resumable runs (skips completed runs without discarding stored telemetry)
- Auto-grades runs via any grader supporting `--json <run_dir>`
"""

from __future__ import annotations

import argparse
import ctypes
import json
import os
import re
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

DEFAULT_ENGINE_URL = (
    os.environ.get("ENGINE_URL")
    or os.environ.get("STRATA_URL")
    or "http://127.0.0.1:9931"
)
DEFAULT_STRATA_URL = DEFAULT_ENGINE_URL
LEVELS = ["low", "medium", "high", "xhigh", "max"]


def _default_benchmark_pi_tools() -> str:
    """Return isolated built-in Pi tool allowlist for the current OS."""
    override = os.environ.get("PI_BENCHMARK_TOOLS", "").strip()
    if override:
        return override
    if sys.platform == "win32":
        return "read,powershell,edit,write"
    return "read,bash,edit,write"


def _default_pi_launcher_candidates() -> list[Path]:
    """Return ordered default Pi launcher/executable paths for the current OS."""
    home_pi_bin = Path.home() / ".pi" / "agent" / "bin"
    candidates = [home_pi_bin / "pi-launcher.js"]
    if sys.platform != "win32":
        candidates.append(home_pi_bin / "pi")
        which_pi = shutil.which("pi")
        if which_pi:
            candidates.append(Path(which_pi))
    return candidates


def resolve_pi_launcher(raw: str | None) -> Path:
    """Resolve Pi launcher/executable path across Windows and Linux.

    Preserves symlink names (e.g. Volta/asdf/nvm shims) instead of dereferencing
    them with Path.resolve() so argv[0] remains intact when executed directly.
    """
    val = (raw or "").strip()
    if not val or val.lower() == "auto":
        env_val = os.environ.get("PI_LAUNCHER", "").strip()
        if env_val:
            val = env_val
        else:
            candidates = _default_pi_launcher_candidates()
            for cand in candidates:
                if cand.is_file():
                    return Path(os.path.abspath(str(cand)))
            return Path(os.path.abspath(str(candidates[0])))

    expanded = os.path.expanduser(val)
    p = Path(expanded)
    has_sep = os.sep in expanded or (os.altsep is not None and os.altsep in expanded)
    if not p.is_file() and not has_sep:
        found = shutil.which(expanded)
        if found:
            return Path(os.path.abspath(found))
    return Path(os.path.abspath(expanded))


def build_pi_command(
    pi_launcher: Path,
    level: str,
    sess_dir: Path,
    prompt_text: str,
) -> list[str]:
    """Build direct Pi invocation command without shell wrappers."""
    js_exts = {".js", ".mjs", ".cjs"}
    if pi_launcher.suffix.lower() in js_exts:
        base_cmd = ["node", str(pi_launcher)]
    elif sys.platform != "win32":
        if os.access(pi_launcher, os.X_OK):
            base_cmd = [str(pi_launcher)]
        elif pi_launcher.resolve().suffix.lower() in js_exts:
            base_cmd = ["node", str(pi_launcher.resolve())]
        else:
            base_cmd = [str(pi_launcher)]
    else:
        if pi_launcher.suffix.lower() in {".exe", ".bat", ".cmd"}:
            base_cmd = [str(pi_launcher)]
        else:
            base_cmd = ["node", str(pi_launcher)]
    return [
        *base_cmd,
        "--tools",
        _default_benchmark_pi_tools(),
        "--no-mcp",
        "--no-skills",
        "--no-context-files",
        "--thinking",
        level,
        "--session-dir",
        str(sess_dir),
        "-p",
        prompt_text,
    ]


def _format_ctx_label(n_ctx: int | None) -> str:
    """Format an integer context length into a compact label like '512K', '256K', '200K'."""
    if not n_ctx or n_ctx <= 0:
        return ""
    if n_ctx >= 1024:
        if n_ctx % 1024 == 0:
            return f"{n_ctx // 1024}K"
        if n_ctx % 1000 == 0:
            return f"{n_ctx // 1000}K"
        return f"{round(n_ctx / 1024)}K"
    return str(n_ctx)


def _derive_auto_prefix(model_alias: str, model_path: str, n_ctx: int | None) -> str:
    """Build a filesystem-safe prefix from Strata's model alias/path + context size."""
    raw = (model_alias or "").strip()
    if not raw and model_path:
        raw = Path(model_path).name
    if not raw:
        raw = "model"
    # Take basename if alias contains slashes and drop .gguf extension
    if "/" in raw or "\\" in raw:
        raw = raw.replace("\\", "/").rsplit("/", 1)[-1]
    if raw.lower().endswith(".gguf"):
        raw = raw[:-5]
    safe = re.sub(r"[^A-Za-z0-9._-]+", "-", raw)
    safe = re.sub(r"-{2,}", "-", safe).strip("._-") or "model"

    ctx_label = _format_ctx_label(n_ctx)
    if ctx_label:
        ctx_lower = ctx_label.lower()
        if not re.search(rf"(?:^|[_-]){re.escape(ctx_lower)}$", safe.lower()):
            safe = f"{safe}_{ctx_lower}"
    return safe


# ---------------------------------------------------------------------------
# Strata HTTP helpers
# ---------------------------------------------------------------------------

def fetch_strata_props(engine_url: str) -> dict[str, Any]:
    url = engine_url.rstrip("/") + "/props"
    with urllib.request.urlopen(url, timeout=10) as resp:
        return json.loads(resp.read().decode("utf-8"))


def _wait_for_server_health(engine_url: str, max_wait_sec: float = 180.0) -> bool:
    """Poll /health while a server (e.g. llama-server) reports HTTP 503 loading."""
    health_url = engine_url.rstrip("/") + "/health"
    deadline = time.perf_counter() + max_wait_sec
    last_log = 0.0
    while time.perf_counter() < deadline:
        try:
            with urllib.request.urlopen(health_url, timeout=5) as resp:
                if resp.status == 200:
                    return True
        except urllib.error.HTTPError as e:
            if e.code == 503:
                now = time.perf_counter()
                if now - last_log >= 10.0:
                    print("[SERVER] Still loading model (HTTP 503 on /health); waiting...", flush=True)
                    last_log = now
                time.sleep(2.0)
                continue
            return False
        except Exception:
            return False
        time.sleep(1.0)
    return False


def ensure_strata_running(engine_url: str, expected_alias: str = "") -> dict[str, Any]:
    """Verify Strata / llama-server is ready; wait on 503 loading or send 1-token wake-up."""
    try:
        return fetch_strata_props(engine_url)
    except urllib.error.HTTPError as e:
        if e.code == 503:
            print("[SERVER] /props returned HTTP 503 (loading model); polling /health...", flush=True)
            if _wait_for_server_health(engine_url):
                return fetch_strata_props(engine_url)
        first_err: Exception = e
    except Exception as e:
        first_err = e

    print(f"[STRATA] /props failed ({first_err}); sending 1-token wake-up request...", flush=True)
    payload = json.dumps(
        {
            "model": expected_alias or "default",
            "messages": [{"role": "user", "content": "hi"}],
            "max_tokens": 1,
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        engine_url.rstrip("/") + "/v1/chat/completions",
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=240) as resp:
        resp.read()
    time.sleep(2.0)
    props = fetch_strata_props(engine_url)
    print(
        f"[STRATA] Engine restarted cleanly: alias={props.get('model_alias')!r}",
        flush=True,
    )
    return props


# ---------------------------------------------------------------------------
# Cross-platform process-tree & child RAM watchdog (stdlib only)
# ---------------------------------------------------------------------------

def _send_signal_safe(pid: int, sig: int) -> None:
    try:
        os.kill(pid, sig)
    except (ProcessLookupError, PermissionError, OSError):
        pass


def _parse_linux_proc_stat(data: str) -> tuple[str, str, int, int, int, int] | None:
    """Parse /proc/<pid>/stat into (comm, state, ppid, pgrp, sid, rss_pages)."""
    lparen = data.find("(")
    rparen = data.rfind(")")
    if lparen < 0 or rparen <= lparen:
        return None
    comm = data[lparen + 1 : rparen]
    fields = data[rparen + 2 :].split()
    if len(fields) < 22:
        return None
    try:
        state = fields[0]
        ppid = int(fields[1])
        pgrp = int(fields[2])
        sid = int(fields[3])
        rss_pages = int(fields[21])
    except ValueError:
        return None
    return comm, state, ppid, pgrp, sid, rss_pages


def _linux_read_proc_table() -> dict[int, tuple[str, str, int, int, int, int]]:
    """Return {pid: (comm, state, ppid, pgrp, sid, rss_pages)} from /proc."""
    table: dict[int, tuple[str, str, int, int, int, int]] = {}
    try:
        entries = os.listdir("/proc")
    except OSError:
        return table
    for name in entries:
        if not name.isdigit():
            continue
        pid = int(name)
        try:
            data = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
        except OSError:
            continue
        parsed = _parse_linux_proc_stat(data)
        if parsed is not None:
            table[pid] = parsed
    return table


def _linux_descendants(
    root_pid: int,
    include_session: bool = False,
) -> list[tuple[int, str, str, int]]:
    """Return [(pid, comm, state, rss_pages)] for descendants of root_pid (BFS order)."""
    table = _linux_read_proc_table()
    children_by_parent: dict[int, list[int]] = {}
    for pid, (_, _, ppid, _, _, _) in table.items():
        children_by_parent.setdefault(ppid, []).append(pid)

    descendants: list[tuple[int, str, str, int]] = []
    seen = {root_pid}
    queue = list(children_by_parent.get(root_pid, []))
    if include_session:
        for pid, (_, _, _, pgrp, sid, _) in table.items():
            if pid not in seen and (pgrp == root_pid or sid == root_pid):
                queue.append(pid)

    while queue:
        pid = queue.pop(0)
        if pid in seen:
            continue
        seen.add(pid)
        info = table.get(pid)
        if info is None:
            continue
        comm, state, _, _, _, rss_pages = info
        descendants.append((pid, comm, state, rss_pages))
        queue.extend(children_by_parent.get(pid, []))
    return descendants


def _linux_rss_mb(pid: int, rss_pages: int) -> float:
    """Return resident memory (MiB) from /proc/<pid>/status VmRSS or stat rss_pages."""
    try:
        with open(f"/proc/{pid}/status", "r", encoding="utf-8", errors="replace") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    parts = line.split()
                    if len(parts) >= 2:
                        return int(parts[1]) / 1024.0
    except (OSError, ValueError):
        pass
    try:
        page_size = os.sysconf("SC_PAGE_SIZE")
    except (AttributeError, ValueError, OSError):
        page_size = 4096
    return (rss_pages * page_size) / (1024.0 * 1024.0)


def _find_linux_descendants_with_ram(
    root_pid: int,
    include_session: bool = False,
) -> list[tuple[int, str, float]]:
    results: list[tuple[int, str, float]] = []
    for pid, comm, state, rss_pages in _linux_descendants(
        root_pid, include_session=include_session
    ):
        if state in {"Z", "X"}:
            continue
        results.append((pid, comm, _linux_rss_mb(pid, rss_pages)))
    return results


def _find_posix_ps_descendants_with_ram(root_pid: int) -> list[tuple[int, str, float]]:
    """Fallback POSIX descendant + RSS lookup via `ps` when /proc is unavailable."""
    try:
        proc = subprocess.run(
            ["ps", "-eo", "pid=,ppid=,rss=,comm="],
            capture_output=True,
            text=True,
            timeout=10,
        )
        if proc.returncode != 0:
            return []
    except Exception:
        return []

    children_by_parent: dict[int, list[int]] = {}
    info_by_pid: dict[int, tuple[str, float]] = {}
    for line in proc.stdout.splitlines():
        parts = line.strip().split(None, 3)
        if len(parts) < 4:
            continue
        try:
            pid = int(parts[0])
            ppid = int(parts[1])
            rss_kb = int(parts[2])
        except ValueError:
            continue
        comm = Path(parts[3]).name
        children_by_parent.setdefault(ppid, []).append(pid)
        info_by_pid[pid] = (comm, rss_kb / 1024.0)

    results: list[tuple[int, str, float]] = []
    seen = {root_pid}
    queue = list(children_by_parent.get(root_pid, []))
    while queue:
        pid = queue.pop(0)
        if pid in seen:
            continue
        seen.add(pid)
        if pid in info_by_pid:
            comm, mb = info_by_pid[pid]
            results.append((pid, comm, mb))
        queue.extend(children_by_parent.get(pid, []))
    return results


def _posix_descendant_pids(root_pid: int, include_session: bool = False) -> list[int]:
    if Path("/proc").is_dir():
        return [
            pid
            for pid, _, state, _ in _linux_descendants(
                root_pid, include_session=include_session
            )
            if state not in {"Z", "X"}
        ]
    return [pid for pid, _, _ in _find_posix_ps_descendants_with_ram(root_pid)]


def _kill_pid_tree(pid: int, include_session: bool = False) -> None:
    if sys.platform == "win32":
        try:
            subprocess.run(
                ["taskkill", "/F", "/T", "/PID", str(pid)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=15,
            )
        except Exception:
            pass
        return

    # POSIX: pause tree briefly to prevent fork races, re-scan, then SIGKILL all.
    sigstop = getattr(signal, "SIGSTOP", None)
    sigkill = getattr(signal, "SIGKILL", signal.SIGTERM)
    targets = [pid, *_posix_descendant_pids(pid, include_session=include_session)]
    if sigstop is not None:
        for tpid in targets:
            _send_signal_safe(tpid, sigstop)
        more = _posix_descendant_pids(pid, include_session=include_session)
        for tpid in more:
            if tpid not in targets:
                targets.append(tpid)

    if include_session and hasattr(os, "killpg"):
        try:
            os.killpg(pid, sigkill)
        except (ProcessLookupError, PermissionError, OSError):
            pass

    for tpid in reversed(targets):
        _send_signal_safe(tpid, sigkill)


def _kill_process_tree(proc: subprocess.Popen[Any]) -> None:
    if sys.platform == "win32":
        if proc.poll() is not None:
            return
        _kill_pid_tree(proc.pid)
        try:
            proc.kill()
        except Exception:
            pass
        try:
            proc.wait(timeout=10)
        except Exception:
            pass
        return

    # POSIX: proc was started with start_new_session=True (pgid == sid == proc.pid).
    # Give the process group a brief SIGTERM grace window, then force-kill the
    # process group and any descendants (including ones that called setsid()).
    sigkill = getattr(signal, "SIGKILL", signal.SIGTERM)
    extra_pids = _posix_descendant_pids(proc.pid, include_session=True)

    if proc.poll() is None:
        if hasattr(os, "killpg"):
            try:
                os.killpg(proc.pid, signal.SIGTERM)
            except (ProcessLookupError, PermissionError, OSError):
                pass
        for tpid in extra_pids:
            _send_signal_safe(tpid, signal.SIGTERM)
        try:
            proc.wait(timeout=1.0)
        except subprocess.TimeoutExpired:
            pass

    if hasattr(os, "killpg"):
        try:
            os.killpg(proc.pid, sigkill)
        except (ProcessLookupError, PermissionError, OSError):
            pass

    survivors = _posix_descendant_pids(proc.pid, include_session=True)
    for tpid in reversed(list(dict.fromkeys([*extra_pids, *survivors]))):
        _send_signal_safe(tpid, sigkill)

    if proc.poll() is None:
        try:
            proc.kill()
        except Exception:
            pass
    try:
        proc.wait(timeout=10)
    except Exception:
        pass


def _find_windows_descendants_with_ram(root_pid: int) -> list[tuple[int, str, float]]:
    """Return list of (pid, exe_name, working_set_mb) for all descendants of root_pid."""
    if sys.platform != "win32":
        return []
    try:
        from ctypes import wintypes

        TH32CS_SNAPPROCESS = 0x00000002
        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        PROCESS_VM_READ = 0x0010

        class PROCESSENTRY32W(ctypes.Structure):
            _fields_ = [
                ("dwSize", wintypes.DWORD),
                ("cntUsage", wintypes.DWORD),
                ("th32ProcessID", wintypes.DWORD),
                ("th32DefaultHeapID", ctypes.c_size_t),
                ("th32ModuleID", wintypes.DWORD),
                ("cntThreads", wintypes.DWORD),
                ("th32ParentProcessID", wintypes.DWORD),
                ("pcPriClassBase", wintypes.LONG),
                ("dwFlags", wintypes.DWORD),
                ("szExeFile", wintypes.WCHAR * 260),
            ]

        class PROCESS_MEMORY_COUNTERS(ctypes.Structure):
            _fields_ = [
                ("cb", wintypes.DWORD),
                ("PageFaultCount", wintypes.DWORD),
                ("PeakWorkingSetSize", ctypes.c_size_t),
                ("WorkingSetSize", ctypes.c_size_t),
                ("QuotaPeakPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPagedPoolUsage", ctypes.c_size_t),
                ("QuotaPeakNonPagedPoolUsage", ctypes.c_size_t),
                ("QuotaNonPagedPoolUsage", ctypes.c_size_t),
                ("PagefileUsage", ctypes.c_size_t),
                ("PeakPagefileUsage", ctypes.c_size_t),
            ]

        k32 = ctypes.windll.kernel32
        psapi = ctypes.windll.psapi

        snap = k32.CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0)
        if snap == wintypes.HANDLE(-1).value:
            return []

        children_by_parent: dict[int, list[tuple[int, str]]] = {}
        try:
            entry = PROCESSENTRY32W()
            entry.dwSize = ctypes.sizeof(PROCESSENTRY32W)
            ok = k32.Process32FirstW(snap, ctypes.byref(entry))
            while ok:
                children_by_parent.setdefault(entry.th32ParentProcessID, []).append(
                    (entry.th32ProcessID, entry.szExeFile)
                )
                ok = k32.Process32NextW(snap, ctypes.byref(entry))
        finally:
            k32.CloseHandle(snap)

        # BFS descendants (excluding root_pid itself)
        descendants: list[tuple[int, str]] = []
        queue = list(children_by_parent.get(root_pid, []))
        seen = {root_pid}
        while queue:
            pid, exe = queue.pop(0)
            if pid in seen:
                continue
            seen.add(pid)
            descendants.append((pid, exe))
            queue.extend(children_by_parent.get(pid, []))

        results: list[tuple[int, str, float]] = []
        for pid, exe in descendants:
            hproc = k32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_VM_READ, False, pid)
            if not hproc:
                continue
            try:
                pmc = PROCESS_MEMORY_COUNTERS()
                pmc.cb = ctypes.sizeof(PROCESS_MEMORY_COUNTERS)
                if psapi.GetProcessMemoryInfo(hproc, ctypes.byref(pmc), pmc.cb):
                    mb = pmc.WorkingSetSize / (1024.0 * 1024.0)
                    results.append((pid, exe, mb))
            finally:
                k32.CloseHandle(hproc)
        return results
    except Exception:
        return []


def _find_descendants_with_ram(
    root_pid: int,
    include_session: bool = False,
) -> list[tuple[int, str, float]]:
    """Return list of (pid, exe_name, rss_or_working_set_mb) for descendants of root_pid."""
    if sys.platform == "win32":
        return _find_windows_descendants_with_ram(root_pid)
    if Path("/proc").is_dir():
        return _find_linux_descendants_with_ram(root_pid, include_session=include_session)
    return _find_posix_ps_descendants_with_ram(root_pid)


# ---------------------------------------------------------------------------
# Pi JSONL telemetry & grading helpers
# ---------------------------------------------------------------------------

_THINK_TAG_RE = re.compile(r"<think>(.*?)</think>", re.DOTALL | re.IGNORECASE)


def _extract_provider_reasoning_tokens(usage: dict[str, Any]) -> int:
    """Return provider-reported reasoning tokens from a Pi/OpenAI-style usage dict."""
    for key in ("reasoning", "reasoning_tokens", "reasoningTokens"):
        val = usage.get(key)
        if val:
            try:
                iv = int(val)
                if iv > 0:
                    return iv
            except (TypeError, ValueError):
                pass
    for detail_key in ("completion_tokens_details", "output_tokens_details"):
        details = usage.get(detail_key)
        if isinstance(details, dict):
            val = details.get("reasoning_tokens") or details.get("reasoningTokens")
            if val:
                try:
                    iv = int(val)
                    if iv > 0:
                        return iv
                except (TypeError, ValueError):
                    pass
    return 0


def _count_message_thinking_and_output_chars(msg: dict[str, Any]) -> tuple[int, int]:
    """Return (thinking_chars, non_thinking_output_chars) for one assistant message."""
    think_chars = 0
    nonthink_chars = 0
    content = msg.get("content")
    if isinstance(content, list):
        for item in content:
            if not isinstance(item, dict):
                continue
            itype = item.get("type")
            if itype in ("thinking", "reasoning", "thought"):
                txt = item.get("thinking") or item.get("text") or item.get("content") or ""
                think_chars += len(str(txt))
            elif itype == "text":
                txt = str(item.get("text") or "")
                if "<think>" in txt.lower():
                    matches = _THINK_TAG_RE.findall(txt)
                    if matches:
                        think_chars += sum(len(m) for m in matches)
                        cleaned = _THINK_TAG_RE.sub("", txt)
                        nonthink_chars += len(cleaned)
                        continue
                nonthink_chars += len(txt)
            elif itype in ("toolCall", "tool_use", "function_call"):
                nonthink_chars += len(str(item.get("name") or ""))
                args_val = item.get("arguments")
                if args_val is None:
                    args_val = item.get("input")
                if isinstance(args_val, str):
                    nonthink_chars += len(args_val)
                elif args_val is not None:
                    try:
                        nonthink_chars += len(json.dumps(args_val, ensure_ascii=False))
                    except (TypeError, ValueError):
                        nonthink_chars += len(str(args_val))
    elif isinstance(content, str):
        if "<think>" in content.lower():
            matches = _THINK_TAG_RE.findall(content)
            if matches:
                think_chars += sum(len(m) for m in matches)
                nonthink_chars += len(_THINK_TAG_RE.sub("", content))
            else:
                nonthink_chars += len(content)
        else:
            nonthink_chars += len(content)

    if think_chars == 0:
        for top_key in ("reasoning_content", "reasoning"):
            top_val = msg.get(top_key)
            if isinstance(top_val, str) and top_val:
                think_chars += len(top_val)
                break
    return think_chars, nonthink_chars


def extract_assistant_reasoning_tokens(
    assistant_messages: list[dict[str, Any]],
) -> tuple[list[int], str, int]:
    """Auto-detect provider-reported vs estimated per-turn reasoning tokens.

    Returns (per_turn_reasoning_tokens, source, raw_provider_sum) where `source` is:
    - "provider": backend populated reasoning token counts in usage (e.g. Strata)
    - "estimated": backend omitted usage.reasoning (e.g. llama-server), so counts
      are proportionally split from exact usage.output using thinking/non-thinking
      content character ratios (with chars/4 fallback if output tokens exclude thinking)
    - "none": neither provider reasoning counts nor thinking content blocks exist
    """
    reported = [
        _extract_provider_reasoning_tokens(m.get("usage") or {})
        for m in assistant_messages
    ]
    reported_sum = sum(reported)
    if reported_sum > 0:
        return reported, "provider", reported_sum

    char_pairs = [_count_message_thinking_and_output_chars(m) for m in assistant_messages]
    if not any(tc > 0 for tc, _ in char_pairs):
        return [0] * len(assistant_messages), "none", 0

    estimated: list[int] = []
    for m, (tc, nc) in zip(assistant_messages, char_pairs):
        if tc <= 0:
            estimated.append(0)
            continue
        usage = m.get("usage") or {}
        out = int(
            usage.get("output")
            or usage.get("completion_tokens")
            or usage.get("output_tokens")
            or 0
        )
        # If provider reported total output tokens (including thinking), split
        # proportionally; if output is missing or clearly excludes thinking, fall back.
        if out > 0 and not (tc > 200 and out < tc / 12.0):
            if nc <= 0:
                est = out
            else:
                est = round(out * tc / (tc + nc))
        else:
            est = max(1, round(tc / 4.0))
        estimated.append(est)
    return estimated, "estimated", 0


def parse_jsonl_metrics(jsonl_path: Path) -> dict[str, Any]:
    metrics: dict[str, Any] = {
        "session_file": jsonl_path.name,
        "provider": None,
        "model_id": None,
        "thinking_level_recorded": None,
        "assistant_turns": 0,
        "tool_calls": 0,
        "tool_call_counts": {},
        "compactions": 0,
        "input_tokens": 0,
        "output_tokens": 0,
        "reasoning_tokens": 0,
        "reasoning_tokens_reported": 0,
        "reasoning_tokens_source": "none",
        "t1_reasoning_tokens": 0,
        "cache_read_tokens": 0,
        "cache_write_tokens": 0,
        "total_tokens": 0,
        "peak_context_tokens": 0,
        "max_turn_reasoning_tokens": 0,
        "sum_llm_duration_ms": 0,
        "stop_reasons": [],
        "errors": [],
    }
    assistant_msgs: list[dict[str, Any]] = []
    with jsonl_path.open("r", encoding="utf-8", errors="replace") as f:
        for line in f:
            line = line.strip()
            if not line:
                continue
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            rtype = rec.get("type")
            if rtype == "model_change":
                metrics["provider"] = rec.get("provider")
                metrics["model_id"] = rec.get("modelId")
            elif rtype == "thinking_level_change":
                metrics["thinking_level_recorded"] = rec.get("thinkingLevel")
            elif rtype == "compaction":
                metrics["compactions"] += 1
            elif rtype == "message":
                msg = rec.get("message", {})
                if msg.get("role") == "assistant":
                    assistant_msgs.append(msg)
                    metrics["assistant_turns"] += 1
                    usage = msg.get("usage") or {}
                    inp = int(usage.get("input", 0) or 0)
                    out = int(usage.get("output", 0) or 0)
                    cr = int(usage.get("cacheRead", 0) or 0)
                    cw = int(usage.get("cacheWrite", 0) or 0)
                    metrics["input_tokens"] += inp
                    metrics["output_tokens"] += out
                    metrics["cache_read_tokens"] += cr
                    metrics["cache_write_tokens"] += cw
                    metrics["total_tokens"] += int(usage.get("totalTokens", 0) or 0)
                    ctx = inp + cr
                    if ctx > metrics["peak_context_tokens"]:
                        metrics["peak_context_tokens"] = ctx
                    if msg.get("durationMs"):
                        metrics["sum_llm_duration_ms"] += int(msg["durationMs"])
                    if msg.get("stopReason"):
                        metrics["stop_reasons"].append(msg["stopReason"])
                    if msg.get("errorMessage"):
                        metrics["errors"].append(msg["errorMessage"])
                    for item in msg.get("content") or []:
                        if isinstance(item, dict) and item.get("type") == "toolCall":
                            metrics["tool_calls"] += 1
                            tname = item.get("name", "unknown")
                            metrics["tool_call_counts"][tname] = (
                                metrics["tool_call_counts"].get(tname, 0) + 1
                            )

    if assistant_msgs:
        reas_list, reas_source, reported_sum = extract_assistant_reasoning_tokens(assistant_msgs)
        metrics["reasoning_tokens"] = sum(reas_list)
        metrics["reasoning_tokens_reported"] = reported_sum
        metrics["reasoning_tokens_source"] = reas_source
        metrics["t1_reasoning_tokens"] = reas_list[0]
        metrics["max_turn_reasoning_tokens"] = max(reas_list)
    return metrics


def _live_jsonl_progress(sess_dir: Path) -> tuple[int, int, str | None, bool]:
    """Return (jsonl_bytes, assistant_turns, last_stop_reason, last_turn_tools_done)."""
    jsonl_files = sorted(sess_dir.glob("*.jsonl"), key=lambda p: p.stat().st_mtime)
    if not jsonl_files:
        return 0, 0, None, True
    latest = jsonl_files[-1]
    try:
        size = latest.stat().st_size
    except OSError:
        return 0, 0, None, True
    turns = 0
    last_stop: str | None = None
    pending_tool_ids: set[str] = set()
    try:
        with latest.open("r", encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if rec.get("type") != "message":
                    continue
                msg = rec.get("message") or {}
                role = msg.get("role")
                if role == "assistant":
                    turns += 1
                    last_stop = msg.get("stopReason")
                    pending_tool_ids = set()
                    for item in msg.get("content") or []:
                        if isinstance(item, dict) and item.get("type") == "toolCall":
                            cid = item.get("id")
                            if cid:
                                pending_tool_ids.add(str(cid))
                elif role == "toolResult":
                    cid = msg.get("toolCallId")
                    if cid:
                        pending_tool_ids.discard(str(cid))
    except OSError:
        return size, 0, None, True
    return size, turns, last_stop, len(pending_tool_ids) == 0


def _local_tmp_root() -> Path:
    override = os.environ.get("BENCH_TMP_DIR", "").strip()
    if override:
        root = Path(override)
    elif sys.platform != "win32":
        root = Path(tempfile.gettempdir()) / "llm_tests_tmp"
    else:
        root = Path(__file__).resolve().parents[1] / ".tmp"
    root.mkdir(parents=True, exist_ok=True)
    return root


def _atomic_write_text(path: Path, text: str) -> None:
    """Atomically write UTF-8 text via temp file + fsync + os.replace."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        prefix=f".{path.name}.",
        suffix=".tmp",
        dir=str(path.parent),
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def grade_run(grader_path: Path, run_dir: Path) -> dict[str, Any]:
    grade_tmp = Path(tempfile.mkdtemp(prefix="grade_tmp_", dir=str(_local_tmp_root())))
    grade_env = os.environ.copy()
    grade_env["TMP"] = str(grade_tmp)
    grade_env["TEMP"] = str(grade_tmp)
    grade_env["TMPDIR"] = str(grade_tmp)
    grade_env["BENCH_TMP_DIR"] = str(grade_tmp)
    popen_kwargs: dict[str, Any] = {
        "env": grade_env,
        "stdin": subprocess.DEVNULL,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "text": True,
    }
    if sys.platform != "win32":
        popen_kwargs["start_new_session"] = True

    proc: subprocess.Popen[str] | None = None
    try:
        proc = subprocess.Popen(
            [sys.executable, str(grader_path), "--json", str(run_dir)],
            **popen_kwargs,
        )
        try:
            stdout, stderr = proc.communicate(timeout=450)
        except subprocess.TimeoutExpired:
            _kill_process_tree(proc)
            try:
                proc.communicate(timeout=5)
            except Exception:
                pass
            return {
                "target": str(run_dir),
                "label": run_dir.name,
                "load_error": "Grader timed out after 450s (possible infinite loop or message storm in candidate code)",
                "total": 0,
                "passed": 0,
                "failed": 0,
                "errors": 1,
                "duration_sec": 450.0,
                "categories": {},
                "failures": [],
            }
        rc = proc.returncode
    finally:
        if proc is not None:
            _kill_process_tree(proc)
        _rmtree_safe(grade_tmp)

    try:
        return json.loads(stdout)
    except json.JSONDecodeError:
        return {
            "target": str(run_dir),
            "label": run_dir.name,
            "load_error": f"Grader failed (rc={rc}): {stderr.strip() or stdout.strip()}",
            "total": 0,
            "passed": 0,
            "failed": 0,
            "errors": 1,
            "duration_sec": 0.0,
            "categories": {},
            "failures": [],
        }


def _make_writable_and_retry(func: Any, p: str, _exc: Any) -> None:
    try:
        os.chmod(p, stat.S_IRUSR | stat.S_IWUSR | stat.S_IXUSR)
    except OSError:
        pass
    try:
        func(p)
    except OSError:
        pass


def _rmtree_safe(path: Path) -> None:
    for attempt in range(6):
        if not path.exists():
            return
        try:
            if sys.version_info >= (3, 12):
                shutil.rmtree(path, onexc=_make_writable_and_retry)
            else:
                shutil.rmtree(path, onerror=_make_writable_and_retry)
            return
        except PermissionError:
            time.sleep(0.25 * (attempt + 1))
    # Fallback: clear inner files/dirs individually so directory can be reused cleanly
    if path.exists():
        for child in list(path.iterdir()):
            try:
                if child.is_dir():
                    shutil.rmtree(child, ignore_errors=True)
                else:
                    child.unlink()
            except OSError:
                pass


def _copy_seed_dir(seed_dir: Path, run_dir: Path) -> None:
    shutil.copytree(
        seed_dir,
        run_dir,
        dirs_exist_ok=True,
        ignore=shutil.ignore_patterns("__pycache__", "*.pyc", ".pytest_cache"),
    )


def run_single(
    runs_dir: Path,
    model_prefix: str,
    level: str,
    run_idx: int,
    prompt_text: str,
    pi_launcher: Path,
    grader_path: Path | None,
    timeout_sec: int,
    max_turns: int = 0,
    seed_dir: Path | None = None,
    max_child_ram_mb: int = 8192,
    max_ram_kills: int = 2,
    stall_timeout_sec: int = 1200,
    force: bool = False,
    existing_record: dict[str, Any] | None = None,
) -> dict[str, Any]:
    level_dir = runs_dir / f"{model_prefix}-{level}"
    run_dir = level_dir / f"run-{run_idx}"
    tag = f"{model_prefix}-{level}/run-{run_idx}"

    existing_jsonl = list(run_dir.glob("*.jsonl")) if run_dir.exists() else []
    if existing_jsonl and not force:
        print(f"[SKIP] {tag} already has {existing_jsonl[0].name}", flush=True)
        if existing_record:
            # Lossless resume: preserve original wall_sec, returncode, timed_out, etc.
            return existing_record
        grade = grade_run(grader_path, run_dir) if grader_path else None
        metrics = parse_jsonl_metrics(existing_jsonl[0])
        return {
            "tag": tag,
            "model_prefix": model_prefix,
            "thinking_level": level,
            "run_idx": run_idx,
            "run_dir": str(run_dir),
            "skipped": True,
            "metrics": metrics,
            "grade": grade,
        }

    # Start clean (empty dir for greenfield, or fresh copy of seed_dir for brownfield).
    if run_dir.exists():
        _rmtree_safe(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    if seed_dir is not None:
        _copy_seed_dir(seed_dir, run_dir)

    # Stage Pi's session .jsonl, stdio logs, and child temp files under tmpfs (/tmp on Linux)
    # so run_dir stays clean and temp I/O stays off disk.
    sess_dir = Path(
        tempfile.mkdtemp(
            prefix=f"pi_sess_{model_prefix}_{level}_r{run_idx}_",
            dir=str(_local_tmp_root()),
        )
    )
    child_tmp = sess_dir / "_tmp"
    child_tmp.mkdir(parents=True, exist_ok=True)
    child_env = os.environ.copy()
    child_env["TMP"] = str(child_tmp)
    child_env["TEMP"] = str(child_tmp)
    child_env["TMPDIR"] = str(child_tmp)
    pi_bin_dir = Path.home() / ".pi" / "agent" / "bin"
    if pi_bin_dir.is_dir():
        cur_path = child_env.get("PATH", "")
        path_parts = cur_path.split(os.pathsep) if cur_path else []
        if str(pi_bin_dir) not in path_parts:
            child_env["PATH"] = f"{cur_path}{os.pathsep}{pi_bin_dir}" if cur_path else str(pi_bin_dir)
    stdout_log = sess_dir / "_stdout.log"
    stderr_log = sess_dir / "_stderr.log"

    cmd = build_pi_command(pi_launcher, level, sess_dir, prompt_text)

    max_turns_label = str(max_turns) if max_turns > 0 else "inf"
    ram_label = f"{max_child_ram_mb}MB" if max_child_ram_mb > 0 else "off"
    stall_label = f"{stall_timeout_sec}s" if stall_timeout_sec > 0 else "off"
    print(
        f"[START] {tag} | thinking={level} | max_turns={max_turns_label} "
        f"| timeout={timeout_sec}s | stall={stall_label} | ram_cap={ram_label} "
        f"| started={datetime.now().strftime('%H:%M:%S')}",
        flush=True,
    )
    t0 = time.perf_counter()
    timed_out = False
    hit_max_turns = False
    stalled = False
    stall_idle_sec = 0.0
    aborted_reason: str | None = None
    ram_watchdog_kills: list[dict[str, Any]] = []
    ram_killed_pids: set[int] = set()
    rc = -1

    with stdout_log.open("wb") as out_fh, stderr_log.open("wb") as err_fh:
        popen_kwargs: dict[str, Any] = {
            "cwd": str(run_dir),
            "env": child_env,
            "stdin": subprocess.DEVNULL,
            "stdout": out_fh,
            "stderr": err_fh,
        }
        if sys.platform != "win32":
            popen_kwargs["start_new_session"] = True
        proc = subprocess.Popen(cmd, **popen_kwargs)
        max_turns_grace_start: float | None = None
        last_ram_check = t0
        last_activity = t0
        last_jsonl_bytes = 0
        last_turns_seen = 0
        try:
            while proc.poll() is None:
                now = time.perf_counter()
                if now - t0 >= timeout_sec:
                    timed_out = True
                    _kill_process_tree(proc)
                    break

                # Child-process RAM watchdog (checks every 5s: per-PID + aggregate descendant tree)
                if max_child_ram_mb > 0 and (now - last_ram_check) >= 5.0:
                    last_ram_check = now
                    descendants = _find_descendants_with_ram(proc.pid, include_session=True)
                    live_pids = {cpid for cpid, _, _ in descendants}
                    ram_killed_pids.intersection_update(live_pids)
                    killed_this_tick = False
                    for cpid, cexe, cmb in descendants:
                        if cpid in ram_killed_pids:
                            continue
                        if cmb >= max_child_ram_mb:
                            ram_killed_pids.add(cpid)
                            killed_this_tick = True
                            evt = {
                                "pid": cpid,
                                "exe": cexe,
                                "ram_mb": round(cmb, 1),
                                "elapsed_sec": round(now - t0, 1),
                                "reason": "single_pid",
                            }
                            ram_watchdog_kills.append(evt)
                            print(
                                f"[WATCHDOG] {tag} killed runaway child {cexe} (PID {cpid}, {cmb:.0f} MB >= {max_child_ram_mb} MB)",
                                flush=True,
                            )
                            _kill_pid_tree(cpid)
                    if not killed_this_tick:
                        active = [
                            (cpid, cexe, cmb)
                            for cpid, cexe, cmb in descendants
                            if cpid not in ram_killed_pids
                        ]
                        total_mb = sum(cmb for _, _, cmb in active)
                        if active and total_mb >= max_child_ram_mb:
                            top_pid, top_exe, top_mb = max(active, key=lambda x: x[2])
                            for cpid, _, _ in active:
                                ram_killed_pids.add(cpid)
                            evt = {
                                "pid": top_pid,
                                "exe": top_exe,
                                "ram_mb": round(top_mb, 1),
                                "total_tree_ram_mb": round(total_mb, 1),
                                "child_count": len(active),
                                "elapsed_sec": round(now - t0, 1),
                                "reason": "aggregate_tree",
                            }
                            ram_watchdog_kills.append(evt)
                            print(
                                f"[WATCHDOG] {tag} killed runaway child tree (top={top_exe} PID {top_pid} {top_mb:.0f} MB; "
                                f"total={total_mb:.0f} MB across {len(active)} procs >= {max_child_ram_mb} MB)",
                                flush=True,
                            )
                            for cpid, _, _ in reversed(active):
                                _kill_pid_tree(cpid)
                    if max_ram_kills > 0 and len(ram_watchdog_kills) >= max_ram_kills:
                        aborted_reason = (
                            f"Aborted after {len(ram_watchdog_kills)} runaway child RAM kills "
                            f"(limit {max_child_ram_mb} MB)"
                        )
                        print(f"[WATCHDOG] {tag} {aborted_reason}", flush=True)
                        _kill_process_tree(proc)
                        break

                jsonl_bytes, live_turns, last_stop, tools_done = _live_jsonl_progress(sess_dir)
                if jsonl_bytes > last_jsonl_bytes or live_turns > last_turns_seen:
                    last_jsonl_bytes = jsonl_bytes
                    last_turns_seen = live_turns
                    last_activity = now

                # Stall watchdog: catches runaway single-turn loops, hung sockets, or wedged subprocesses
                if stall_timeout_sec > 0 and (now - last_activity) >= stall_timeout_sec:
                    stalled = True
                    stall_idle_sec = round(now - last_activity, 1)
                    aborted_reason = (
                        f"Stall watchdog triggered after {stall_idle_sec:.0f}s with no session progress "
                        f"(turn={live_turns}, limit={stall_timeout_sec}s)"
                    )
                    print(f"[WATCHDOG] {tag} {aborted_reason}", flush=True)
                    _kill_process_tree(proc)
                    break

                if max_turns > 0:
                    if live_turns >= max_turns:
                        if last_stop == "stop":
                            if max_turns_grace_start is None:
                                max_turns_grace_start = now
                            elif now - max_turns_grace_start >= 15.0:
                                hit_max_turns = True
                                _kill_process_tree(proc)
                                break
                        elif tools_done:
                            hit_max_turns = True
                            _kill_process_tree(proc)
                            break
                        else:
                            if max_turns_grace_start is None:
                                max_turns_grace_start = now
                            elif now - max_turns_grace_start >= 15.0:
                                hit_max_turns = True
                                _kill_process_tree(proc)
                                break
                time.sleep(1.0)
            if not timed_out and not hit_max_turns and not stalled and aborted_reason is None:
                rc = proc.returncode
        finally:
            # Always reap any orphaned background children left in Pi's session/process group.
            _kill_process_tree(proc)

    elapsed = round(time.perf_counter() - t0, 2)
    stdout_text = stdout_log.read_text(encoding="utf-8", errors="replace") if stdout_log.exists() else ""
    stderr_text = stderr_log.read_text(encoding="utf-8", errors="replace") if stderr_log.exists() else ""

    # Copy Pi session .jsonl into run_dir after completion, then clean up staging dir.
    copied_jsonl: Path | None = None
    jsonl_files = sorted(sess_dir.glob("*.jsonl"), key=lambda p: p.stat().st_mtime)
    if jsonl_files:
        src = jsonl_files[-1]
        dst = run_dir / src.name
        shutil.copy2(src, dst)
        copied_jsonl = dst
    shutil.rmtree(sess_dir, ignore_errors=True)

    metrics = parse_jsonl_metrics(copied_jsonl) if copied_jsonl else {}
    grade = grade_run(grader_path, run_dir) if grader_path else None

    if grade is None:
        score_str = "UNGRADED"
    elif grade.get("load_error"):
        score_str = f"LOAD_ERR({grade['load_error']})"
    else:
        score_str = f"{grade['passed']}/{grade['total']}"

    reas_prefix = "~" if metrics.get("reasoning_tokens_source") == "estimated" else ""
    print(
        f"[DONE]  {tag} | rc={rc} timeout={timed_out} stalled={stalled} max_turns_hit={hit_max_turns} "
        f"ram_kills={len(ram_watchdog_kills)} wall={elapsed}s | score={score_str} "
        f"| turns={metrics.get('assistant_turns', '?')} tools={metrics.get('tool_calls', '?')} "
        f"out={metrics.get('output_tokens', '?')} reas={reas_prefix}{metrics.get('reasoning_tokens', '?')}",
        flush=True,
    )
    if stderr_text.strip():
        print(f"        stderr: {stderr_text.strip()[:300]}", flush=True)

    files_created = sorted(
        str(p.relative_to(run_dir)).replace("\\", "/")
        for p in run_dir.rglob("*")
        if p.is_file() and "__pycache__" not in p.parts
    )

    result: dict[str, Any] = {
        "tag": tag,
        "model_prefix": model_prefix,
        "thinking_level": level,
        "run_idx": run_idx,
        "run_dir": str(run_dir),
        "skipped": False,
        "returncode": rc,
        "timed_out": timed_out,
        "stalled": stalled,
        "stall_idle_sec": stall_idle_sec,
        "stall_timeout_sec": stall_timeout_sec,
        "hit_max_turns": hit_max_turns,
        "timeout_limit_sec": timeout_sec,
        "max_turns_limit": max_turns,
        "max_child_ram_mb": max_child_ram_mb,
        "ram_watchdog_kills": ram_watchdog_kills,
        "wall_sec": elapsed,
        "stdout_tail": stdout_text[-1000:],
        "stderr_tail": stderr_text[-1000:],
        "files_created": files_created,
        "metrics": metrics,
        "grade": grade,
    }
    if aborted_reason:
        result["aborted_reason"] = aborted_reason
    return result


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Automated local LLM benchmark runner via Pi + pi-llama-cpp + Strata."
    )
    parser.add_argument("--prompt", required=True, help="Path to benchmark prompt .md file.")
    parser.add_argument(
        "--grader",
        default="",
        help="Optional path to grading script supporting `--json <run_dir>`.",
    )
    parser.add_argument(
        "--seed-dir",
        default="",
        help="Optional starter repo/files directory copied into each fresh run-N/ before Pi starts.",
    )
    parser.add_argument("--runs-dir", default="runs", help="Base directory for run outputs.")
    parser.add_argument(
        "--prefix",
        default="auto",
        help=(
            "Model folder prefix (default: 'auto', derived from Strata model_alias + n_ctx, "
            "e.g. qwen4-35b-a3b-ud-q4_k_xl_512k). Creates <runs-dir>/<prefix>-<level>/run-<N>/."
        ),
    )
    parser.add_argument("--levels", nargs="+", default=["medium", "high", "xhigh"], choices=LEVELS)
    parser.add_argument("--runs", nargs="+", type=int, default=[1, 2, 3])
    parser.add_argument("--timeout", type=int, default=5400, help="Per-run timeout in seconds.")
    parser.add_argument(
        "--max-turns",
        type=int,
        default=150,
        help="Cap on assistant turns per run (0 = unlimited).",
    )
    parser.add_argument(
        "--stall-timeout-sec",
        type=int,
        default=1200,
        help="Abort a run if Pi's session JSONL shows no progress for this many seconds (0 = disabled).",
    )
    parser.add_argument(
        "--max-child-ram-mb",
        type=int,
        default=8192,
        help="Kill any descendant child process exceeding this RSS/WorkingSet MB (0 = disabled).",
    )
    parser.add_argument(
        "--max-ram-kills",
        type=int,
        default=2,
        help="Abort the run if the child RAM watchdog triggers this many times.",
    )
    parser.add_argument("--force", action="store_true", help="Re-run even if .jsonl already exists.")
    parser.add_argument(
        "--expect-model-substr",
        default="",
        help="Abort if Strata's active model alias/path does not contain this substring.",
    )
    parser.add_argument(
        "--summary-out",
        default="",
        help="JSON file path where incremental run metrics and grading results are saved (default: <runs-dir>/results_<prefix>.json).",
    )
    parser.add_argument(
        "--engine-url",
        "--url",
        "--strata-url",
        dest="engine_url",
        default=DEFAULT_ENGINE_URL,
        help=f"Inference server base URL (default: ENGINE_URL env var or {DEFAULT_ENGINE_URL}).",
    )
    parser.add_argument(
        "--pi-launcher",
        default="auto",
        help=(
            "Path to Pi launcher/executable or command name (default: 'auto' -> "
            "PI_LAUNCHER env var, ~/.pi/agent/bin/pi-launcher.js, or on Linux ~/.pi/agent/bin/pi / `pi` on PATH)."
        ),
    )
    args = parser.parse_args()

    if hasattr(signal, "SIGTERM"):
        def _handle_sigterm(signum: int, _frame: Any) -> None:
            raise KeyboardInterrupt(f"Received signal {signum}")

        signal.signal(signal.SIGTERM, _handle_sigterm)

    prompt_path = Path(args.prompt).resolve()
    grader_path = Path(args.grader).resolve() if args.grader else None
    seed_dir = Path(args.seed_dir).resolve() if args.seed_dir else None
    runs_dir = Path(args.runs_dir).resolve()
    pi_launcher = resolve_pi_launcher(args.pi_launcher)

    if not prompt_path.is_file():
        print(f"ERROR: Prompt file not found: {prompt_path}", file=sys.stderr)
        return 2
    if grader_path and not grader_path.is_file():
        print(f"ERROR: Grader script not found: {grader_path}", file=sys.stderr)
        return 2
    if seed_dir and not seed_dir.is_dir():
        print(f"ERROR: Seed directory not found: {seed_dir}", file=sys.stderr)
        return 2
    if not pi_launcher.is_file():
        print(
            f"ERROR: Pi launcher not found: {pi_launcher}\n"
            "Pass --pi-launcher <path-or-cmd> or set PI_LAUNCHER.",
            file=sys.stderr,
        )
        return 2
    sample_cmd = build_pi_command(pi_launcher, "high", runs_dir, "")
    if sample_cmd[0] == "node" and not shutil.which("node"):
        print("ERROR: 'node' executable not found in PATH.", file=sys.stderr)
        return 2
    if sys.platform != "win32" and sample_cmd[0] == str(pi_launcher) and not os.access(pi_launcher, os.X_OK):
        print(
            f"ERROR: Pi executable is not executable: {pi_launcher} (run `chmod +x` or pass a .js launcher).",
            file=sys.stderr,
        )
        return 2
    print(f"Pi launcher: {pi_launcher} (invoked via {sample_cmd[0]!r})", flush=True)

    props = ensure_strata_running(args.engine_url)
    model_alias = props.get("model_alias", "")
    model_path = props.get("model_path", "")
    total_slots = props.get("total_slots")
    n_ctx = (props.get("default_generation_settings") or {}).get("n_ctx")
    ctx_label = _format_ctx_label(n_ctx)
    resolved_prefix = (
        _derive_auto_prefix(model_alias, model_path, n_ctx)
        if not args.prefix or args.prefix.lower() == "auto"
        else args.prefix
    )
    print(
        f"Strata active model: alias={model_alias!r} path={model_path!r} "
        f"build={props.get('build_info')!r} slots={total_slots} n_ctx={n_ctx} "
        f"-> prefix={resolved_prefix!r}",
        flush=True,
    )
    if args.expect_model_substr:
        haystack = f"{model_alias} {model_path}".lower()
        if args.expect_model_substr.lower() not in haystack:
            print(
                f"ERROR: Expected model containing {args.expect_model_substr!r}, got {haystack!r}",
                file=sys.stderr,
            )
            return 2

    prompt_text = prompt_path.read_text(encoding="utf-8")
    summary_path = (
        Path(args.summary_out).resolve()
        if args.summary_out
        else (runs_dir / f"results_{resolved_prefix}.json")
    )
    summary_path.parent.mkdir(parents=True, exist_ok=True)

    if summary_path.exists():
        summary = json.loads(summary_path.read_text(encoding="utf-8"))
    else:
        summary = {
            "prefix": resolved_prefix,
            "model_alias": model_alias,
            "n_ctx": n_ctx,
            "ctx_label": ctx_label,
            "prompt": str(prompt_path),
            "grader": str(grader_path) if grader_path else None,
            "seed_dir": str(seed_dir) if seed_dir else None,
            "strata_props": {
                "model_alias": model_alias,
                "model_path": model_path,
                "build_info": props.get("build_info"),
                "total_slots": total_slots,
                "default_generation_settings": props.get("default_generation_settings"),
                "chat_template_caps": props.get("chat_template_caps"),
            },
            "runs": {},
        }

    for level in args.levels:
        for run_idx in args.runs:
            tag = f"{resolved_prefix}-{level}/run-{run_idx}"
            existing_rec = summary.get("runs", {}).get(tag)
            ensure_strata_running(args.engine_url, model_alias)
            res = run_single(
                runs_dir=runs_dir,
                model_prefix=resolved_prefix,
                level=level,
                run_idx=run_idx,
                prompt_text=prompt_text,
                pi_launcher=pi_launcher,
                grader_path=grader_path,
                timeout_sec=args.timeout,
                max_turns=args.max_turns,
                seed_dir=seed_dir,
                max_child_ram_mb=args.max_child_ram_mb,
                max_ram_kills=args.max_ram_kills,
                stall_timeout_sec=args.stall_timeout_sec,
                force=args.force,
                existing_record=existing_rec,
            )
            err_tail = res.get("stderr_tail", "")
            if (
                not res.get("skipped")
                and res.get("returncode") != 0
                and not res.get("timed_out")
                and not res.get("hit_max_turns")
                and not res.get("aborted_reason")
                and (
                    "the engine stopped unexpectedly" in err_tail
                    or "No models available" in err_tail
                )
            ):
                print(
                    f"[RETRY] {res['tag']} hit Strata engine stop; waking Strata and retrying once...",
                    flush=True,
                )
                ensure_strata_running(args.engine_url, model_alias)
                res = run_single(
                    runs_dir=runs_dir,
                    model_prefix=resolved_prefix,
                    level=level,
                    run_idx=run_idx,
                    prompt_text=prompt_text,
                    pi_launcher=pi_launcher,
                    grader_path=grader_path,
                    timeout_sec=args.timeout,
                    max_turns=args.max_turns,
                    seed_dir=seed_dir,
                    max_child_ram_mb=args.max_child_ram_mb,
                    max_ram_kills=args.max_ram_kills,
                    stall_timeout_sec=args.stall_timeout_sec,
                    force=True,
                )
            summary["runs"][res["tag"]] = res
            summary["updated_at"] = datetime.now(timezone.utc).isoformat()
            _atomic_write_text(summary_path, json.dumps(summary, indent=2) + "\n")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
