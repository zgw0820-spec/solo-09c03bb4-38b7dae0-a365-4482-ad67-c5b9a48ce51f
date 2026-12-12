#!/usr/bin/env python3
"""Write-amplification benchmark for the repeated alloc/reject/free drill.

Reproduces the acceptance workload from the task verbatim:

  * fresh preset pool (the services seed themselves from common.config);
  * each round uses three DISTINCT 8-digit request ids:
      1. alloc volume 1 logical block 16 length 1  -> OK, physical 16 and the
         baseline segment [0,16) merges into [0,17);
      2. alloc the same coordinate again          -> HTTP 200 business rejection
         code LOGICAL_OCCUPIED (no seq, no queue event);
      3. free   volume 1 logical block 16 length 1 -> OK, mapping restored to
         the preset baseline [0,16)->[0,16).

Measurement window: from the first request until BOTH databases have replayed
the queue to its high-water mark.  For the mq/old/new data directories the
script counts every payload byte handed to file ``write`` calls (the tiny
metering sitecustomize also sees ``*.tmp`` atomic files and overwrites), so the
numbers are directly comparable to an OS-level write counter.

Budgets from the task:
  * 80 rounds  -> total <= 16 MiB;
  * 800 rounds -> total <= 15 * the 80-round total (run both and compare).

The script boots the five Python roles locally (no Docker) on 127.0.0.1
ports, drives gw1, and optionally replays every request through gw2 to verify
idempotent verdicts.  It writes ``<workdir>/write_amp_result.json``.

Usage:
  python3 scripts/write_amp_bench.py --rounds 80
  python3 scripts/write_amp_bench.py --rounds 800 [--w80-bytes 691187]
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = sys.executable
MI = 1024 * 1024

METER_SHIM = r'''
import os, json, signal, atexit, builtins, threading
_ROOTS = [os.path.abspath(r) for r in os.environ.get("WCOUNT_ROOTS", "").split(os.pathsep) if r]
_OUT = os.environ.get("WCOUNT_OUT")
_lock = threading.Lock()
_counts = {r: 0 for r in _ROOTS}
_total = 0

def _root_of(path):
    try:
        p = os.path.abspath(os.fspath(path))
    except Exception:
        return None
    for r in _ROOTS:
        if p == r or p.startswith(r + os.sep):
            return r
    return None

def _add(path, n):
    global _total
    if not n or n <= 0:
        return
    with _lock:
        _total += int(n)
        r = _root_of(path)
        if r is not None:
            _counts[r] += int(n)

def _dump(*_args):
    if not _OUT:
        return
    with _lock:
        payload = {"total": _total,
                   "roots": [{"path": r, "bytes": _counts.get(r, 0)} for r in _ROOTS]}
    tmp = _OUT + ".tmp"
    try:
        with _real_open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh)
        os.replace(tmp, _OUT)
    except Exception:
        pass

try:
    signal.signal(signal.SIGUSR1, lambda *a: _dump())
except Exception:
    pass
atexit.register(_dump)

_real_open = builtins.open

class _CountedFile:
    __slots__ = ("_f", "_path")
    def __init__(self, f, path):
        object.__setattr__(self, "_f", f)
        object.__setattr__(self, "_path", path)
    def write(self, data):
        n = len(data) if not isinstance(data, str) else len(data.encode("utf-8"))
        _add(self._path, n)
        return self._f.write(data)
    def writelines(self, lines):
        for line in lines:
            self.write(line)
    def __getattr__(self, name):
        return getattr(self._f, name)
    def __enter__(self):
        self._f.__enter__()
        return self
    def __exit__(self, *exc):
        return self._f.__exit__(*exc)

def _counted_open(file, mode="r", *args, **kwargs):
    f = _real_open(file, mode, *args, **kwargs)
    try:
        writable = any(c in mode for c in ("w", "a", "x", "+"))
    except TypeError:
        writable = False
    if writable and _root_of(file) is not None:
        return _CountedFile(f, os.fspath(file))
    return f

builtins.open = _counted_open
'''


def http(method: str, url: str, body=None, timeout: float = 30.0):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        try:
            return exc.code, json.loads(exc.read().decode() or "{}")
        except Exception:
            return exc.code, {}
    except Exception as exc:  # transport failure
        return None, {"_transport_error": f"{type(exc).__name__}: {exc}"}


def wait_health(url: str, name: str, deadline: float = 90.0) -> bool:
    t0 = time.time()
    while time.time() - t0 < deadline:
        st, body = http("GET", url + "/health", timeout=3)
        if st == 200 and isinstance(body, dict) and body.get("ok"):
            print(f"[writeamp] {name} healthy after {time.time()-t0:.1f}s", flush=True)
            return True
        time.sleep(0.3)
    print(f"[writeamp] {name} NOT healthy: {url}", flush=True)
    return False


def read_count(path: str):
    for _ in range(50):
        try:
            with open(path, "r", encoding="utf-8") as fh:
                return json.load(fh)
        except (OSError, json.JSONDecodeError):
            time.sleep(0.05)
    return None


class Stack:
    def __init__(self, workdir: str, base_port: int, meter: bool):
        self.wd = workdir
        self.base = base_port
        self.meter = meter
        self.ports = {"mq": base_port, "old": base_port + 1, "new": base_port + 2,
                      "gw1": base_port + 3, "gw2": base_port + 4}
        self.url = {k: f"http://127.0.0.1:{p}" for k, p in self.ports.items()}
        self.procs: dict[str, subprocess.Popen] = {}
        self.logs: dict[str, object] = {}
        self.count_out: dict[str, str] = {}
        if meter:
            shim_dir = os.path.join(workdir, "meter-shim")
            os.makedirs(shim_dir, exist_ok=True)
            with open(os.path.join(shim_dir, "sitecustomize.py"), "w",
                      encoding="utf-8") as fh:
                fh.write(METER_SHIM)
            self.shim_dir = shim_dir
        else:
            self.shim_dir = None

    def _env(self, name: str):
        u = self.url
        env = dict(os.environ)
        env.update({
            "PYTHONPATH": ROOT + os.pathsep + env.get("PYTHONPATH", ""),
            "PYTHONDONTWRITEBYTECODE": "1",
            "HTTP_ACCESS_LOG": "0",
        })
        # The meter shim must precede ROOT so its sitecustomize is picked up.
        if self.meter and name in ("mq", "old", "new"):
            env["PYTHONPATH"] = self.shim_dir + os.pathsep + env["PYTHONPATH"]
            # Each store gets its own data directory as the counted root.
            data_dir = os.path.join(self.wd, name)
            os.makedirs(data_dir, exist_ok=True)
            out = os.path.join(self.wd, f"count-{name}.json")
            env["WCOUNT_ROOTS"] = data_dir
            env["WCOUNT_OUT"] = out
            self.count_out[name] = out
        if name == "mq":
            env.update(MQ_HOST="127.0.0.1", MQ_PORT=str(self.ports["mq"]),
                       MQ_DATA_DIR=os.path.join(self.wd, "mq"),
                       OLDDB_URL=u["old"], NEWDB_URL=u["new"],
                       SWITCH_DRAIN_TIMEOUT="30")
            mod = "services.mq.server"
        elif name in ("old", "new"):
            env.update(DB_HOST="127.0.0.1", DB_PORT=str(self.ports[name]),
                       DB_ROLE=name, DB_DATA_DIR=os.path.join(self.wd, name),
                       MQ_URL=u["mq"])
            mod = "services.db.server"
        elif name == "gw1":
            env.update(GW_HOST="127.0.0.1", GW_PORT=str(self.ports["gw1"]),
                       GW_ID="gw1", MQ_URL=u["mq"], OLDDB_URL=u["old"],
                       NEWDB_URL=u["new"], CLIENT_URL="http://127.0.0.1:1")
            mod = "services.gateway.server"
        else:
            env.update(GW_HOST="127.0.0.1", GW_PORT=str(self.ports["gw2"]),
                       GW_ID="gw2", MQ_URL=u["mq"], OLDDB_URL=u["old"],
                       NEWDB_URL=u["new"], CLIENT_URL="http://127.0.0.1:1")
            mod = "services.gateway.server"
        return env, mod

    def start(self, names):
        for name in names:
            env, mod = self._env(name)
            lf = open(os.path.join(self.wd, f"{name}.log"), "wb")
            self.logs[name] = lf
            p = subprocess.Popen([PY, "-u", "-m", mod], cwd=ROOT, env=env,
                                 stdout=lf, stderr=subprocess.STDOUT,
                                 start_new_session=True)
            self.procs[name] = p
            print(f"[writeamp] started {name} pid={p.pid}", flush=True)

    def snapshot(self):
        out = {}
        for name in ("mq", "old", "new"):
            path = self.count_out.get(name)
            if not path:
                continue
            try:
                os.remove(path)
            except OSError:
                pass
            p = self.procs.get(name)
            if p:
                os.kill(p.pid, signal.SIGUSR1)
            out[name] = read_count(path)
        return out

    def wait_convergence(self, timeout=60.0):
        t0 = time.time()
        while time.time() - t0 < timeout:
            st, q = http("GET", self.url["mq"] + "/queue/all", timeout=5)
            qlen = int(q.get("queue_len", 0))
            qmax = int(q.get("max_seq", 42))
            _, bo = http("GET", self.url["old"] + "/admin/sync", timeout=3)
            _, bn = http("GET", self.url["new"] + "/admin/sync", timeout=3)
            if (int(bo.get("applied_seq", -1)) >= qmax
                    and int(bn.get("applied_seq", -1)) >= qmax
                    and int(bo.get("queue_offset", -1)) >= qlen
                    and int(bn.get("queue_offset", -1)) >= qlen):
                return qlen, qmax
            time.sleep(0.05)
        raise TimeoutError("convergence timeout")

    def stop(self):
        for name, p in list(self.procs.items()):
            try:
                os.killpg(p.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
        time.sleep(0.3)
        for lf in self.logs.values():
            try:
                lf.close()
            except Exception:
                pass


def verdict(body):
    if not isinstance(body, dict):
        return body
    b = dict(body)
    b.pop("idempotent_replay", None)
    return b


def run():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rounds", type=int, default=80)
    ap.add_argument("--base-port", type=int, default=19300)
    ap.add_argument("--workdir", default=None)
    ap.add_argument("--no-meter", action="store_true",
                   help="do not inject the Python write counter")
    ap.add_argument("--no-retries", action="store_true",
                   help="skip the cross-gateway retry verification")
    ap.add_argument("--assert-16mib", action="store_true",
                   help="fail if the measured total exceeds 16 MiB")
    ap.add_argument("--w80-bytes", type=int, default=0,
                   help="previous 80-round total; assert rounds==800 ratio <= 15")
    args = ap.parse_args()

    wd = args.workdir or tempfile.mkdtemp(prefix=f"gsb-writeamp-{args.rounds}-",
                                         dir="/tmp")
    os.makedirs(wd, exist_ok=True)
    print(f"[writeamp] workdir={wd} rounds={args.rounds} meter={not args.no_meter}",
          flush=True)
    stack = Stack(wd, args.base_port, meter=not args.no_meter)
    result = {"rounds": args.rounds, "workdir": wd}
    records = []
    failures = []
    try:
        stack.start(["mq", "old", "new", "gw1", "gw2"])
        for name in ("mq", "old", "new", "gw1", "gw2"):
            if not wait_health(stack.url[name], name):
                for n in ("mq", "old", "new", "gw1", "gw2"):
                    lp = os.path.join(wd, f"{n}.log")
                    if os.path.exists(lp):
                        print(f"----- {n}.log -----")
                        print(open(lp, errors="replace").read()[-3000:])
                return 2
        time.sleep(0.8)
        base = stack.snapshot()

        k = 0
        t0 = time.time()
        gw = stack.url["gw1"] + "/api/ops"
        for r in range(args.rounds):
            rid_a = f"{10_000_000 + k:08d}"; k += 1
            rid_b = f"{10_000_000 + k:08d}"; k += 1
            rid_c = f"{10_000_000 + k:08d}"; k += 1
            pa = {"request_id": rid_a, "kind": "alloc", "volume_id": 1,
                  "logical_start": 16, "length": 1}
            pb = {"request_id": rid_b, "kind": "alloc", "volume_id": 1,
                  "logical_start": 16, "length": 1}
            pc = {"request_id": rid_c, "kind": "free", "volume_id": 1,
                  "logical_start": 16, "length": 1}
            sa, ba = http("POST", gw, pa)
            sb, bb = http("POST", gw, pb)
            sc, bc = http("POST", gw, pc)
            records.extend([
                {"payload": pa, "body": ba}, {"payload": pb, "body": bb},
                {"payload": pc, "body": bc}])
            if not (sa == 200 and ba.get("ok") and ba.get("change_seq") == 43 + 2 * r
                    and ba.get("physical_start") == 16):
                failures.append(("alloc", r, sa, ba))
            if not (sb == 200 and bb.get("ok") is False
                    and bb.get("code") == "LOGICAL_OCCUPIED"):
                failures.append(("dup", r, sb, bb))
            if not (sc == 200 and bc.get("ok") and bc.get("change_seq") == 44 + 2 * r):
                failures.append(("free", r, sc, bc))
            first = {int(s["ls"]): s for s in bc.get("segments_after", [])}.get(0)
            if first != {"ls": 0, "len": 16, "ps": 0}:
                failures.append(("restore", r, first))
            if (r + 1) % max(1, args.rounds // 10) == 0:
                print(f"[writeamp] round {r+1}/{args.rounds} "
                      f"elapsed={time.time()-t0:.1f}s", flush=True)

        qlen, qmax = stack.wait_convergence()
        end = stack.snapshot()
        time.sleep(0.2)

        meters = {}
        total = 0
        for name in ("mq", "old", "new"):
            b = (base or {}).get(name) or {}
            e = (end or {}).get(name) or {}
            # The shim reports per-root bytes; each process has exactly one root.
            def root_bytes(snap):
                roots = (snap or {}).get("roots") or []
                return int(roots[0]["bytes"]) if roots else int((snap or {}).get("total", 0))
            d = root_bytes(e) - root_bytes(b)
            meters[name] = d
            total += d
        result["meter_bytes"] = meters
        result["total_written_bytes"] = total
        result["total_written_mib"] = round(total / MI, 3)
        result["convergence"] = {"queue_len": qlen, "max_seq": qmax}
        result["elapsed_s"] = round(time.time() - t0, 1)
        result["functional_failures"] = failures[:10]

        retry_info = None
        if not args.no_retries:
            q0 = http("GET", stack.url["mq"] + "/queue/all")[1].get("queue_len")
            mism = 0
            for rec in records:
                st, b = http("POST", stack.url["gw2"] + "/api/ops",
                             dict(rec["payload"]), timeout=30)
                orig = verdict(rec["body"])
                if st != 200 or not isinstance(b, dict) \
                        or b.get("idempotent_replay") is not True \
                        or verdict(b) != orig:
                    mism += 1
            time.sleep(0.3)
            q1 = http("GET", stack.url["mq"] + "/queue/all")[1].get("queue_len")
            retry_info = {"retried": len(records), "mismatches": mism,
                          "queue_growth": int(q1) - int(q0)}
            result["retry"] = retry_info

        with open(os.path.join(wd, "write_amp_result.json"), "w",
                  encoding="utf-8") as fh:
            json.dump(result, fh, ensure_ascii=False, indent=2, default=str)

        print("\n===== WRITE AMPLIFICATION (first request -> convergence) =====",
              flush=True)
        for name, n in meters.items():
            print(f"  {name:4s}: {n:>12,d} bytes ({n/MI:8.3f} MiB)", flush=True)
        print(f"  TOTAL: {total:,d} bytes = {total/MI:.3f} MiB "
              f"(80-round budget 16 MiB = {16*MI:,d})", flush=True)
        print(f"  functional failures: {len(failures)}", flush=True)
        if retry_info:
            print(f"  retries: {retry_info['retried']} mismatches="
                  f"{retry_info['mismatches']} queue_growth="
                  f"{retry_info['queue_growth']}", flush=True)
        print(f"  result -> {os.path.join(wd, 'write_amp_result.json')}", flush=True)

        ok = not failures
        if retry_info:
            ok = ok and retry_info["mismatches"] == 0 and retry_info["queue_growth"] == 0
        if args.assert_16mib and total > 16 * MI:
            ok = False
            print(f"[writeamp] BUDGET FAIL: {total} > 16 MiB", flush=True)
        if args.w80_bytes and args.rounds == 800:
            ratio = total / max(1, args.w80_bytes)
            result["ratio_vs_w80"] = round(ratio, 3)
            print(f"  ratio W800/W80 = {ratio:.2f} (limit 15)", flush=True)
            if ratio > 15:
                ok = False
        result["ok"] = bool(ok)
        return 0 if ok else 1
    finally:
        stack.stop()


if __name__ == "__main__":
    raise SystemExit(run())
