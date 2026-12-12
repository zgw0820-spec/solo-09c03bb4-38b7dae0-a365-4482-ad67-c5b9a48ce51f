"""MQ + coordination container.

One process hosts five tightly-coupled roles:

1. Durable change queue (append-only JSONL, offset reads, seq dedup).
2. Global monotonic change-sequence allocator (cross-DB unique numbers that
   are always greater than the preset history high-water mark).
3. Shared request idempotency registry (``request_id`` + params key -> original
   response), so a retry after a cutover still returns the original result even
   when it lands on the other gateway / the other primary.
4. Cutover / rollback coordinator implementing
   fence -> drain barrier -> unfence standby -> atomic mode flip.
5. Cluster-wide counters for the web dashboard.

Stdlib only.
"""

from __future__ import annotations

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler
from urllib.parse import parse_qs, urlparse

from common.config import SEQ_START, resolve_data_dir
from common.durable import (append_jsonl, atomic_json_write, load_jsonl)
from common.http_util import JsonHandler, http_json, start_server

MQ_HOST = os.environ.get("MQ_HOST", "0.0.0.0")
MQ_PORT = int(os.environ.get("MQ_PORT", "9000"))
DATA_DIR = resolve_data_dir("MQ_DATA_DIR", "mq")
OLDDB_URL = os.environ.get("OLDDB_URL", "http://olddb:8101").rstrip("/")
NEWDB_URL = os.environ.get("NEWDB_URL", "http://newdb:8102").rstrip("/")

SWITCH_DRAIN_TIMEOUT = float(os.environ.get("SWITCH_DRAIN_TIMEOUT", "30"))
# Coalesced flush interval for the in-memory cluster counters (control-plane
# state such as the routing mode and seq allocator is always persisted inline).
STATS_FLUSH_INTERVAL = float(os.environ.get("MQ_STATS_FLUSH_INTERVAL", "2.0"))


class MqStore:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.state_path = os.path.join(data_dir, "state.json")
        self.queue_path = os.path.join(data_dir, "queue.jsonl")
        # Append-only shared request-idempotency registry (one record per
        # accepted request).  The legacy state.json embedded the same table;
        # it is still loaded for backward compatibility with old data dirs.
        self.idem_path = os.path.join(data_dir, "idem.jsonl")
        self.lock = threading.RLock()
        self.switch_lock = threading.Lock()
        self._state_dirty = False
        self._flusher_started = False

        self.queue: list[dict] = []
        self._seq_index: dict[int, int] = {}
        self.seq_next = SEQ_START
        self.control = {"primary": "old", "epoch": 1, "phase": "serving",
                        "switching_to": None}
        self.idem: dict[str, dict] = {}
        self._legacy_idem: dict[str, dict] = {}
        self._jsonl_idem_ids: set[str] = set()
        self.stats = {
            "requests_total": 0,
            "ok_total": 0,
            "rejected_total": 0,
            "error_total": 0,
            "idem_replays": 0,
            "cutovers": 0,
            "rollbacks": 0,
            "switches": [],
        }
        self._load()
        self._load_queue()
        self._load_idem()
        self._migrate_legacy_idem()

    # -- persistence ---------------------------------------------------------

    def _load(self) -> None:
        if not os.path.exists(self.state_path):
            self._persist_state()
            return
        try:
            with open(self.state_path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            self.seq_next = int(data.get("seq_next", SEQ_START))
            ctrl = data.get("control")
            if isinstance(ctrl, dict):
                self.control.update(ctrl)
            # Legacy data directories keep the idempotency table inside
            # state.json; import it once and migrate it into idem.jsonl so it
            # survives later restarts even after state.json is compacted.
            legacy_idem = data.get("idem")
            if isinstance(legacy_idem, dict):
                self._legacy_idem = legacy_idem
                self.idem.update(legacy_idem)
            stats = data.get("stats", {}) or {}
            for k, v in stats.items():
                self.stats[k] = v
        except (json.JSONDecodeError, OSError) as exc:
            print(f"[mq] state load failed, starting fresh: {exc}", flush=True)
            self._persist_state()

    def _load_queue(self) -> None:
        for ev in load_jsonl(self.queue_path, heal_tail=True):
            try:
                seq = int(ev["seq"])
            except (KeyError, TypeError, ValueError):
                continue
            if seq not in self._seq_index:
                self._seq_index[seq] = len(self.queue)
                self.queue.append(ev)

    def _load_idem(self) -> None:
        """Replay the append-only idempotency registry (new format)."""
        for rec in load_jsonl(self.idem_path, heal_tail=True):
            req_id = rec.get("req_id")
            if not req_id:
                continue
            req_id = str(req_id)
            self._jsonl_idem_ids.add(req_id)
            self.idem[req_id] = {
                "params_key": rec.get("params_key", ""),
                "response": rec.get("response"),
                "ts": rec.get("ts", 0.0),
            }
        if self.idem:
            print(f"[mq] restored idempotency registry records={len(self.idem)}",
                  flush=True)

    def _migrate_legacy_idem(self) -> None:
        """Copy idem records embedded in an old-format state.json into the
        append-only idem.jsonl (idempotent: keys already present are skipped)."""
        migrated = 0
        for req_id, rec in self._legacy_idem.items():
            req_id = str(req_id)
            if req_id in self._jsonl_idem_ids:
                continue
            if not isinstance(rec, dict):
                continue
            record = {
                "req_id": req_id,
                "params_key": rec.get("params_key", ""),
                "response": rec.get("response"),
                "ts": rec.get("ts", time.time()),
            }
            try:
                append_jsonl(self.idem_path, record, fsync=True)
            except OSError as exc:
                print(f"[mq] legacy idem migration failed for {req_id}: {exc}",
                      flush=True)
                continue
            self._jsonl_idem_ids.add(req_id)
            self.idem[req_id] = {
                "params_key": record["params_key"],
                "response": record["response"],
                "ts": record["ts"],
            }
            migrated += 1
        if migrated:
            print(f"[mq] migrated {migrated} legacy idem records -> idem.jsonl",
                  flush=True)

    def _persist_state(self) -> None:
        """Atomically write the *small* control/counter file.

        The growing idempotency table is deliberately excluded: it is an
        append-only JSONL log now, so this file stays O(control state) and
        never causes write amplification.
        """
        atomic_json_write(self.state_path, {
            "seq_next": self.seq_next,
            "control": self.control,
            "stats": self.stats,
        })
        self._state_dirty = False

    def flush_stats(self) -> None:
        with self.lock:
            if self._state_dirty:
                try:
                    self._persist_state()
                except OSError as exc:
                    print(f"[mq] stats flush failed: {exc}", flush=True)

    def start_stats_flusher(self) -> None:
        if self._flusher_started:
            return
        self._flusher_started = True

        def _loop() -> None:
            while True:
                time.sleep(STATS_FLUSH_INTERVAL)
                self.flush_stats()

        threading.Thread(target=_loop, name="mq-stats-flush", daemon=True).start()

    # -- sequencer -----------------------------------------------------------

    def next_seq(self) -> int:
        with self.lock:
            seq = self.seq_next
            self.seq_next += 1
            # The allocator high-water must be durable before the change is
            # acknowledged; the file is small so an inline rewrite is cheap.
            self._persist_state()
            return seq

    # -- queue ---------------------------------------------------------------

    def publish(self, event: dict) -> dict:
        with self.lock:
            seq = int(event["seq"])
            if seq in self._seq_index:
                return {"ok": True, "duplicate": True,
                        "offset": self._seq_index[seq], "seq": seq}
            append_jsonl(self.queue_path, event, fsync=True)
            offset = len(self.queue)
            self.queue.append(event)
            self._seq_index[seq] = offset
            return {"ok": True, "duplicate": False, "offset": offset, "seq": seq}

    def messages_since(self, since: int) -> dict:
        with self.lock:
            since = max(0, int(since))
            return {"messages": self.queue[since:], "next_offset": len(self.queue),
                    "queue_len": len(self.queue)}

    def all_messages(self) -> list[dict]:
        with self.lock:
            return list(self.queue)

    def max_seq(self) -> int:
        with self.lock:
            return max(self._seq_index.keys(), default=42)

    # -- idempotency registry ----------------------------------------------

    def idem_check(self, req_id: str, params_key: str) -> dict:
        with self.lock:
            rec = self.idem.get(req_id)
            if rec is None:
                return {"state": "new"}
            if rec.get("params_key") == params_key:
                return {"state": "done", "response": rec.get("response")}
            return {"state": "conflict", "existing_key": rec.get("params_key")}

    def idem_save(self, req_id: str, params_key: str, response: dict) -> dict:
        with self.lock:
            rec = self.idem.get(req_id)
            if rec is not None:
                if rec.get("params_key") == params_key:
                    return {"state": "exists", "response": rec.get("response")}
                return {"state": "conflict", "existing_key": rec.get("params_key")}
            record = {
                "req_id": req_id,
                "params_key": params_key,
                "response": response,
                "ts": time.time(),
            }
            # Durable append BEFORE the in-memory table is updated: an
            # acknowledged retry verdict must survive a kill -9 + restart.
            append_jsonl(self.idem_path, record, fsync=True)
            self.idem[req_id] = {
                "params_key": params_key,
                "response": response,
                "ts": record["ts"],
            }
            return {"state": "saved"}

    # -- stats ---------------------------------------------------------------

    def inc(self, metric: str, n: int = 1) -> dict:
        with self.lock:
            self.stats.setdefault(metric, 0)
            self.stats[metric] = int(self.stats[metric]) + int(n)
            # Counters are observability only: coalesce their persistence so
            # high request rates do not rewrite state.json per request.
            self._state_dirty = True
            return dict(self.stats)

    def add_switch(self, record: dict) -> None:
        with self.lock:
            self.stats["switches"].append(record)
            self.stats["switches"] = self.stats["switches"][-50:]
            self._persist_state()

    # -- control / cutover ----------------------------------------------------

    def mode(self) -> dict:
        with self.lock:
            return dict(self.control)

    def _db(self, base: str, path: str, method: str = "POST",
            body: dict | None = None, timeout: float = 10.0):
        status, obj = http_json(method, base.rstrip("/") + path, body=body,
                                timeout=timeout)
        return status, obj

    def _wait_sync(self, base: str, through_seq: int, timeout: float) -> dict:
        deadline = time.monotonic() + timeout
        last = None
        while time.monotonic() < deadline:
            try:
                status, obj = self._db(base, "/admin/sync", "GET", timeout=3)
                if status == 200 and int(obj.get("applied_seq", 0)) >= through_seq:
                    return obj
                last = obj
            except Exception as exc:  # noqa: BLE001
                last = {"error": str(exc)}
            time.sleep(0.05)
        raise TimeoutError(
            f"standby {base} did not reach seq {through_seq} in {timeout}s "
            f"(last={last})"
        )

    def _switch(self, target: str) -> dict:
        """Switch primary to ``target`` ('old' or 'new') with the fence protocol."""
        with self.switch_lock:
            ctrl = self.mode()
            if ctrl["primary"] == target and ctrl["phase"] == "serving":
                return {"ok": True, "already": True, "mode": ctrl}

            source = ctrl["primary"]
            src_url = OLDDB_URL if source == "old" else NEWDB_URL
            dst_url = OLDDB_URL if target == "old" else NEWDB_URL
            t0 = time.monotonic()
            record = {"name": f"switch-{source}-to-{target}",
                      "started_at": time.time(), "source": source, "target": target}

            # 1) Mark switching; gateways keep routing to source until flip.
            with self.lock:
                self.control.update(phase="switching", switching_to=target)
                self._persist_state()

            try:
                # 2) Fence the current primary: finish in-flight applies, then
                #    no new direct writes are accepted.
                st, fence = self._db(src_url, "/admin/fence", "POST", {}, timeout=15)
                if st != 200 or not fence.get("ok"):
                    raise RuntimeError(f"fence {source} failed: {st} {fence}")
                fence_seq = int(fence["applied_seq"])

                # 3) Drain barrier: standby must have replayed every committed
                #    change (the queue is the replication log).
                sync = self._wait_sync(dst_url, fence_seq, SWITCH_DRAIN_TIMEOUT)

                # 4) Unfence the standby so it can accept writes after flip.
                st, unf = self._db(dst_url, "/admin/unfence", "POST", {}, timeout=10)
                if st != 200 or not unf.get("ok"):
                    raise RuntimeError(f"unfence {target} failed: {st} {unf}")

                # 5) Atomic routing flip.
                with self.lock:
                    self.control.update(
                        primary=target, epoch=int(self.control["epoch"]) + 1,
                        phase="serving", switching_to=None,
                    )
                    mode = dict(self.control)
                    if target == "new":
                        self.stats["cutovers"] += 1
                    else:
                        self.stats["rollbacks"] += 1
                    self._persist_state()

                duration_ms = int((time.monotonic() - t0) * 1000)
                record.update({"ok": True, "duration_ms": duration_ms,
                               "fence_seq": fence_seq,
                               "standby_applied_seq": int(sync.get("applied_seq", -1)),
                               "epoch": mode["epoch"]})
                self.add_switch(record)
                return {"ok": True, "mode": mode, "duration_ms": duration_ms,
                        "fence_seq": fence_seq,
                        "standby_applied_seq": sync.get("applied_seq"),
                        "record": record}
            except Exception as exc:  # noqa: BLE001 - recover routing to source
                try:
                    self._db(src_url, "/admin/unfence", "POST", {}, timeout=5)
                except Exception:
                    pass
                with self.lock:
                    self.control.update(primary=source, phase="serving",
                                        switching_to=None)
                    self._persist_state()
                record.update({"ok": False, "error": str(exc),
                               "duration_ms": int((time.monotonic() - t0) * 1000)})
                self.add_switch(record)
                return {"ok": False, "error": str(exc), "mode": self.mode(),
                        "record": record}


STORE = MqStore(DATA_DIR)


class MqHandler(JsonHandler):
    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        qs = parse_qs(parsed.query)
        try:
            if path == "/health":
                self.send_json({"ok": True, "role": "mq", "service": "mq-coordinator",
                                "seq_next": STORE.seq_next, "queue_len": len(STORE.queue),
                                "mode": STORE.mode()})
            elif path == "/queue/messages":
                since = int(qs.get("since", ["0"])[0])
                self.send_json(STORE.messages_since(since))
            elif path == "/queue/all":
                self.send_json({"messages": STORE.all_messages(),
                                "queue_len": len(STORE.queue),
                                "max_seq": STORE.max_seq()})
            elif path == "/control/mode":
                self.send_json({"ok": True, "mode": STORE.mode()})
            elif path == "/stats":
                with STORE.lock:
                    self.send_json({"ok": True, "stats": dict(STORE.stats)})
            elif path.startswith("/idem/"):
                req_id = path[len("/idem/"):]
                with STORE.lock:
                    rec = STORE.idem.get(req_id)
                if rec is None:
                    self.send_json({"ok": True, "req_id": req_id, "record": None})
                else:
                    self.send_json({"ok": True, "req_id": req_id, "record": rec})
            elif path == "/" or path == "/api":
                self.send_json({
                    "service": "gsb-mq-coordinator",
                    "endpoints": [
                        "GET /health", "POST /seq/next",
                        "POST /queue/publish", "GET /queue/messages?since=N",
                        "GET /queue/all", "GET /control/mode",
                        "POST /control/cutover", "POST /control/rollback",
                        "POST /idem/check", "POST /idem/save",
                        "GET /idem/<req_id>", "POST /stats/inc", "GET /stats",
                    ],
                })
            else:
                self.send_json({"ok": False, "code": "NOT_FOUND", "path": path}, 404)
        except Exception as exc:  # noqa: BLE001
            self.send_json({"ok": False, "code": "INTERNAL_ERROR",
                            "message": str(exc)}, 500)

    def do_POST(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/")
        try:
            body = self.read_json()
            if path == "/seq/next":
                self.send_json({"ok": True, "seq": STORE.next_seq()})
            elif path == "/queue/publish":
                event = body.get("event", body) if isinstance(body, dict) else None
                if not isinstance(event, dict) or "seq" not in event:
                    self.send_json({"ok": False, "code": "BAD_EVENT"}, 400)
                    return
                self.send_json(STORE.publish(event))
            elif path == "/control/cutover":
                result = STORE._switch("new")
                self.send_json(result, 200 if result.get("ok") else 500)
            elif path == "/control/rollback":
                result = STORE._switch("old")
                self.send_json(result, 200 if result.get("ok") else 500)
            elif path == "/idem/check":
                self.send_json(STORE.idem_check(
                    str(body.get("req_id", "")), str(body.get("params_key", ""))))
            elif path == "/idem/save":
                self.send_json(STORE.idem_save(
                    str(body.get("req_id", "")), str(body.get("params_key", "")),
                    body.get("response", {})))
            elif path == "/stats/inc":
                metric = str(body.get("metric", ""))
                if not metric:
                    self.send_json({"ok": False, "code": "BAD_METRIC"}, 400)
                else:
                    self.send_json({"ok": True, "stats": STORE.inc(
                        metric, int(body.get("n", 1)))})
            else:
                self.send_json({"ok": False, "code": "NOT_FOUND", "path": path}, 404)
        except json.JSONDecodeError:
            self.send_json({"ok": False, "code": "BAD_JSON"}, 400)
        except Exception as exc:  # noqa: BLE001
            self.send_json({"ok": False, "code": "INTERNAL_ERROR",
                            "message": str(exc)}, 500)


def main() -> None:
    STORE.start_stats_flusher()
    server = start_server(MqHandler, MQ_HOST, MQ_PORT)
    print(f"[mq] coordinator listening on http://{MQ_HOST}:{MQ_PORT} "
          f"data={DATA_DIR} seq_start={SEQ_START}", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        STORE.flush_stats()
        server.shutdown()


if __name__ == "__main__":
    main()
