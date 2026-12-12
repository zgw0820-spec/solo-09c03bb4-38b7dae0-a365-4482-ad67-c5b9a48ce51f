"""Database container service (runs as role ``old`` or ``new``).

Each database owns a real, durable copy of the storage metadata:

* ``db_state.json``  - engine snapshot, applied change high-water mark,
                        seq dedup set, idempotency records, queue offset;
* ``changes.jsonl``  - every effective change directly committed by this DB.

The service exposes:
* ``POST /db/apply``      - gateway entry: validate + execute + sequence +
                            commit + publish to the queue (idempotent by
                            ``request_id``);
* ``GET  /state``         - full mapping / pool / history snapshot;
* ``GET  /health``;
* ``GET  /admin/sync``    - replication progress;
* ``POST /admin/fence``   - stop accepting new direct writes after in-flight
                            work drains (cutover protocol);
* ``POST /admin/unfence``;
* ``GET  /changes``       - local change log.

A background consumer continuously replays queue events (dedup by seq), so the
standby database converges through the queue exactly as the reconciliation
contract requires.
"""

from __future__ import annotations

import json
import os
import threading
import time
from http.server import BaseHTTPRequestHandler
from urllib.parse import urlparse

from common.config import HISTORY_MAX_SEQ, MQ_URL, build_baseline_state, resolve_data_dir
from common.durable import append_jsonl, atomic_json_write, load_jsonl
from common.engine import StorageEngine
from common.http_util import JsonHandler, http_json, start_server

DB_ROLE = os.environ.get("DB_ROLE", "old")
DB_HOST = os.environ.get("DB_HOST", "0.0.0.0")
DB_PORT = int(os.environ.get("DB_PORT", "8101"))
DATA_DIR = resolve_data_dir("DB_DATA_DIR", "db")
CONSUME_INTERVAL = float(os.environ.get("DB_CONSUME_INTERVAL", "0.05"))
# Coalesced compact-snapshot interval for replicated progress / offline tools.
# The hot write path itself only appends small WAL records, so this never
# causes per-request full-state rewrites.
SNAPSHOT_INTERVAL = float(os.environ.get("DB_SNAPSHOT_INTERVAL", "2.0"))


class DbStore:
    def __init__(self, role: str, data_dir: str):
        self.role = role
        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)
        self.state_path = os.path.join(data_dir, "db_state.json")
        self.changes_path = os.path.join(data_dir, "changes.jsonl")
        # Append-only log of business rejections keyed by request id (the
        # effective-change WAL is changes.jsonl).  Together they rebuild the
        # in-memory request-id backstop after a kill -9 + restart.
        self.reject_path = os.path.join(data_dir, "db_reject.jsonl")

        self.lock = threading.RLock()
        self.fenced = False
        self.engine = StorageEngine()
        self.applied_seq = HISTORY_MAX_SEQ
        self.seen_seqs: set[int] = set()
        self.idem: dict[str, dict] = {}
        self.queue_offset = 0
        self.changes_count = 0
        self._state_dirty = False
        self._snapshot_started = False
        self._legacy_idem: dict[str, dict] = {}
        self._load()
        self._count_changes()

    # -- persistence ---------------------------------------------------------

    def _load(self) -> None:
        baseline = build_baseline_state()
        if not os.path.exists(self.state_path):
            self.engine = StorageEngine(baseline["capacity"], baseline["volumes"])
            self.applied_seq = int(baseline["history_max_seq"])
            self._persist()
            print(f"[db:{self.role}] initialized preset baseline "
                  f"capacity={self.engine.capacity} history_max={self.applied_seq}",
                  flush=True)
        else:
            try:
                with open(self.state_path, "r", encoding="utf-8") as fh:
                    data = json.load(fh)
                self.engine = StorageEngine(
                    int(data.get("capacity", baseline["capacity"])),
                    data.get("volumes", baseline["volumes"]),
                )
                self.applied_seq = int(data.get("applied_seq", HISTORY_MAX_SEQ))
                self.seen_seqs = set(int(s) for s in data.get("seen_seqs", []))
                # Legacy snapshots embedded the whole idempotency table; keep
                # it as an immediate in-memory backstop.  The WAL replay below
                # rebuilds/extends it for the new append-only format.
                legacy_idem = data.get("idem", {}) or {}
                if isinstance(legacy_idem, dict):
                    self.idem.update(legacy_idem)
                self._legacy_idem = legacy_idem if isinstance(legacy_idem, dict) else {}
                self.queue_offset = int(data.get("queue_offset", 0))
                self.fenced = bool(data.get("fenced", False))
                print(f"[db:{self.role}] restored snapshot applied_seq={self.applied_seq} "
                      f"seen={len(self.seen_seqs)} idem={len(self.idem)} "
                      f"offset={self.queue_offset} fenced={self.fenced}", flush=True)
            except (json.JSONDecodeError, OSError) as exc:
                print(f"[db:{self.role}] state load failed ({exc}); reseeding baseline",
                      flush=True)
                self.engine = StorageEngine(baseline["capacity"], baseline["volumes"])
                self.applied_seq = HISTORY_MAX_SEQ
                self._legacy_idem = {}
                self._persist()

        # Replay the local direct-write WAL.  Each event carries the
        # authoritative volume_after snapshot; applying in file (== seq) order
        # is idempotent and brings the engine / high-water / idempotency
        # records up to the last fsynced commit even if the snapshot is stale
        # or absent (e.g. after kill -9 before a periodic snapshot).
        wal_count = 0
        for ev in load_jsonl(self.changes_path, heal_tail=True):
            try:
                seq = int(ev["seq"])
                vid = int(ev["volume_id"])
            except (KeyError, TypeError, ValueError):
                continue
            after = ev.get("volume_after")
            if isinstance(after, list):
                self.engine.volumes[vid] = [dict(s) for s in after]
                self.engine._normalize(vid)
            self.seen_seqs.add(seq)
            if seq > self.applied_seq:
                self.applied_seq = seq
            req_id = ev.get("req_id")
            if req_id and str(req_id) not in self.idem:
                self.idem[str(req_id)] = {
                    "params_key": ev.get("params_key", ""),
                    "response": ev.get("response"),
                    "event": ev,
                }
            wal_count += 1

        # Replay durable business-rejection records.
        rej_count = 0
        durable_rej_ids: set[str] = set()
        for rec in load_jsonl(self.reject_path, heal_tail=True):
            req_id = rec.get("req_id")
            if not req_id:
                continue
            req_id = str(req_id)
            durable_rej_ids.add(req_id)
            self.idem[req_id] = {
                "params_key": rec.get("params_key", ""),
                "response": rec.get("response"),
            }
            rej_count += 1

        # Migrate rejection verdicts embedded in an old-format db_state.json
        # into the append-only reject log so the DB backstop survives restarts
        # after the snapshot is rewritten in compact form.
        migrated_rej = 0
        for req_id, rec in self._legacy_idem.items():
            req_id = str(req_id)
            if not isinstance(rec, dict) or rec.get("event") is not None:
                continue  # effective records are rebuilt from changes.jsonl
            if req_id in durable_rej_ids:
                continue
            resp = rec.get("response")
            if resp is None:
                continue
            try:
                self.append_rejection(req_id, rec.get("params_key", ""), resp)
            except OSError as exc:
                print(f"[db:{self.role}] legacy rejection migration failed for "
                      f"{req_id}: {exc}", flush=True)
                continue
            durable_rej_ids.add(req_id)
            self.idem[req_id] = {"params_key": rec.get("params_key", ""),
                                "response": resp}
            migrated_rej += 1
        if migrated_rej:
            print(f"[db:{self.role}] migrated {migrated_rej} legacy rejection "
                  f"records -> db_reject.jsonl", flush=True)

        if wal_count or rej_count or migrated_rej:
            print(f"[db:{self.role}] WAL recovery changes={wal_count} "
                  f"rejections={rej_count} migrated_rej={migrated_rej} "
                  f"-> applied_seq={self.applied_seq} "
                  f"seen={len(self.seen_seqs)} idem={len(self.idem)}", flush=True)

    def _count_changes(self) -> None:
        if os.path.exists(self.changes_path):
            with open(self.changes_path, "rb") as fh:
                self.changes_count = sum(1 for line in fh if line.strip())

    def _persist(self) -> None:
        """Write a COMPACT snapshot (mapping + watermarks + fence flag).

        The request idempotency table is not embedded: effective requests are
        reconstructed from changes.jsonl and rejections from db_reject.jsonl.
        Keeping the snapshot small means fence/shutdown/periodic writes never
        amplify with the number of requests.
        """
        snap = self.engine.snapshot()
        atomic_json_write(self.state_path, {
            "role": self.role,
            "format": 2,
            "capacity": self.engine.capacity,
            "volumes": snap["volumes"],
            "applied_seq": self.applied_seq,
            "seen_seqs": sorted(self.seen_seqs),
            "queue_offset": self.queue_offset,
            "fenced": self.fenced,
        })
        self._state_dirty = False

    def flush_snapshot(self) -> None:
        with self.lock:
            if self._state_dirty:
                try:
                    self._persist()
                except OSError as exc:
                    print(f"[db:{self.role}] snapshot flush failed: {exc}", flush=True)

    def start_snapshot_flusher(self) -> None:
        if self._snapshot_started:
            return
        self._snapshot_started = True

        def _loop() -> None:
            while True:
                time.sleep(SNAPSHOT_INTERVAL)
                self.flush_snapshot()

        threading.Thread(target=_loop, name=f"db-snapshot-{self.role}",
                         daemon=True).start()

    def append_change_log(self, event: dict) -> None:
        append_jsonl(self.changes_path, event, fsync=True)
        self.changes_count += 1

    def append_rejection(self, req_id: str, params_key: str, resp: dict) -> None:
        append_jsonl(self.reject_path, {
            "req_id": req_id,
            "params_key": params_key,
            "response": resp,
            "ts": time.time(),
        }, fsync=True)

    # -- snapshots -----------------------------------------------------------

    def state_snapshot(self) -> dict:
        with self.lock:
            snap = self.engine.snapshot()
            pool = self.engine.pool_summary()
            baseline = build_baseline_state()
            return {
                "ok": True,
                "role": self.role,
                "fenced": self.fenced,
                "capacity": self.engine.capacity,
                "block_size_bytes": baseline["block_size_bytes"],
                "history_max_seq": HISTORY_MAX_SEQ,
                "history_changes": baseline["history_changes"],
                "applied_seq": self.applied_seq,
                "queue_offset": self.queue_offset,
                "changes_count": self.changes_count,
                "idem_count": len(self.idem),
                "volumes": snap["volumes"],
                "pool": pool,
                "used_blocks": pool["used_blocks"],
                "free_blocks": pool["free_blocks"],
                "free_extents": pool["free_extents"],
                "overlap_count": pool["overlap_count"],
            }

    def sync_info(self) -> dict:
        with self.lock:
            return {"ok": True, "role": self.role, "fenced": self.fenced,
                    "applied_seq": self.applied_seq,
                    "queue_offset": self.queue_offset,
                    "seen_count": len(self.seen_seqs),
                    "changes_count": self.changes_count}

    # -- write path ----------------------------------------------------------

    def apply(self, payload: dict) -> tuple[int, dict]:
        req_id = str(payload.get("req_id", ""))
        params_key = str(payload.get("params_key", ""))
        cmd = payload.get("cmd") or {}
        if not req_id or not isinstance(cmd, dict):
            return 400, {"ok": False, "code": "BAD_REQUEST",
                         "message": "req_id and cmd are required"}

        with self.lock:
            if self.fenced:
                return 409, {"ok": False, "code": "FENCED_PRIMARY",
                             "message": f"数据库 {self.role} 已被切流栅栏冻结",
                             "role": self.role, "applied_seq": self.applied_seq}

            # Idempotency backstop (also protects concurrent duplicate calls that
            # both passed the gateway-level registry).
            prior = self.idem.get(req_id)
            if prior is not None:
                if prior.get("params_key") == params_key:
                    resp = dict(prior.get("response", {}))
                    resp["idempotent"] = True
                    # Best-effort repair of a queue publish that may have failed.
                    ev = prior.get("event")
                    if ev is not None:
                        self._publish_event(ev, retries=2)
                    return 200, resp
                return 409, {"ok": False, "code": "REQUEST_ID_CONFLICT",
                             "message": "同一请求号携带了不同参数",
                             "req_id": req_id}

            outcome = self.engine.execute(cmd)
            if not outcome.get("ok"):
                resp = {"ok": False, "code": outcome["code"],
                        "message": outcome["message"],
                        "request_id": req_id, "role": self.role,
                        "idempotent": False}
                for k in ("conflict_segment", "requested", "free_extents",
                          "logical_coverage", "available_volumes",
                          "requested_length"):
                    if k in outcome:
                        resp[k] = outcome[k]
                self.idem[req_id] = {"params_key": params_key, "response": resp}
                # Append-only durability for the rejection verdict; no growing
                # full-state rewrite on the hot path.
                self.append_rejection(req_id, params_key, resp)
                self._state_dirty = True
                return 200, resp

            # Effective change: allocate the global sequence number.
            try:
                status, seq_body = http_json("POST", f"{MQ_URL}/seq/next",
                                             body={}, timeout=5)
            except Exception as exc:  # noqa: BLE001
                return 502, {"ok": False, "code": "SEQUENCER_UNAVAILABLE",
                             "message": str(exc)}
            if status != 200 or not seq_body.get("ok"):
                return 502, {"ok": False, "code": "SEQUENCER_BAD_RESPONSE",
                             "message": str(seq_body)}
            seq = int(seq_body["seq"])
            if seq <= HISTORY_MAX_SEQ or seq <= self.applied_seq:
                # Defensive: the central allocator must never hand out a
                # non-monotonic / history-colliding number.
                return 500, {"ok": False, "code": "SEQ_REGRESSION",
                             "message": f"seq={seq} applied={self.applied_seq} "
                                       f"history_max={HISTORY_MAX_SEQ}"}

            vid = int(outcome["volume_id"])
            resp = dict(outcome)
            resp.update({
                "ok": True,
                "change_seq": seq,
                "request_id": req_id,
                "role": self.role,
                "idempotent": False,
            })
            event = {
                "seq": seq,
                "req_id": req_id,
                "params_key": params_key,
                "ts": time.time(),
                "origin_role": self.role,
                "kind": cmd.get("kind") or cmd.get("action"),
                "volume_id": vid,
                "params": {
                    "kind": cmd.get("kind") or cmd.get("action"),
                    "volume_id": vid,
                    "logical_start": int(cmd["logical_start"]),
                    "length": int(cmd["length"]),
                },
                "response": resp,
                "volume_after": outcome["segments_after"],
            }

            self.seen_seqs.add(seq)
            self.applied_seq = seq
            self.idem[req_id] = {"params_key": params_key,
                                 "response": resp, "event": event}
            # The change log IS the durable WAL: append + fsync before the
            # response is acknowledged.  A compact snapshot is only coalesced
            # by the background flusher / fence / shutdown.
            self.append_change_log(event)
            self._state_dirty = True

            pub_ok = self._publish_event(event, retries=5)
            if not pub_ok:
                # Committed locally; the idempotent retry path republishes.
                print(f"[db:{self.role}] WARNING publish seq={seq} failed; "
                      f"will repair on retry", flush=True)
            return 200, resp

    def _publish_event(self, event: dict, retries: int = 5) -> bool:
        for attempt in range(max(1, retries)):
            try:
                status, obj = http_json("POST", f"{MQ_URL}/queue/publish",
                                        body=event, timeout=5)
                if status == 200 and isinstance(obj, dict) and obj.get("ok"):
                    return True
            except Exception:  # noqa: BLE001
                pass
            time.sleep(0.03 * (attempt + 1))
        return False

    # -- queue replication consumer -----------------------------------------

    def consume_loop(self) -> None:
        print(f"[db:{self.role}] queue consumer started offset={self.queue_offset}",
              flush=True)
        while True:
            try:
                status, obj = http_json(
                    "GET",
                    f"{MQ_URL}/queue/messages?since={self.queue_offset}",
                    timeout=10,
                )
                if status == 200 and obj.get("ok", True) is not None:
                    messages = obj.get("messages", [])
                    if messages:
                        self._apply_replayed(messages, int(obj.get("next_offset",
                                                                   self.queue_offset)))
                else:
                    time.sleep(0.2)
            except Exception as exc:  # noqa: BLE001
                print(f"[db:{self.role}] consumer poll error: {exc}", flush=True)
                time.sleep(0.2)
            time.sleep(CONSUME_INTERVAL)

    def _apply_replayed(self, messages: list[dict], next_offset: int) -> None:
        persisted = False
        with self.lock:
            for ev in messages:
                seq = int(ev["seq"])
                if seq in self.seen_seqs:
                    continue
                vid = int(ev["volume_id"])
                after = ev.get("volume_after")
                if isinstance(after, list):
                    self.engine.volumes[vid] = [dict(s) for s in after]
                    self.engine._normalize(vid)
                else:
                    # Fallback: re-execute the recorded command.
                    outcome = self.engine.execute(ev.get("params", {}))
                    if not outcome.get("ok"):
                        print(f"[db:{self.role}] replay seq={seq} rejected: "
                              f"{outcome.get('code')}", flush=True)
                self.seen_seqs.add(seq)
                if seq > self.applied_seq:
                    self.applied_seq = seq
                req_id = ev.get("req_id")
                if req_id and req_id not in self.idem:
                    self.idem[req_id] = {
                        "params_key": ev.get("params_key", ""),
                        "response": ev.get("response",
                                           {"ok": True, "change_seq": seq}),
                    }
                persisted = True
            self.queue_offset = next_offset
            if persisted or messages:
                # Progress is in memory; the compact snapshot flusher persists
                # it coalesced.  The queue itself is the durable replication
                # log and replay is idempotent by seq, so no per-batch rewrite
                # of the growing state file is needed.
                self._state_dirty = True


STORE = DbStore(DB_ROLE, DATA_DIR)


class DbHandler(JsonHandler):
    def do_GET(self) -> None:  # noqa: N802
        parsed = urlparse(self.path)
        path = parsed.path.rstrip("/") or "/"
        try:
            if path == "/health":
                info = STORE.sync_info()
                info.update({"ok": True, "service": f"db-{DB_ROLE}"})
                self.send_json(info)
            elif path == "/state":
                self.send_json(STORE.state_snapshot())
            elif path == "/admin/sync":
                self.send_json(STORE.sync_info())
            elif path == "/changes":
                limit = int(self.headers.get("X-Limit") or "200")
                events = []
                if os.path.exists(STORE.changes_path):
                    with open(STORE.changes_path, "r", encoding="utf-8") as fh:
                        lines = fh.readlines()[-limit:]
                    for line in lines:
                        try:
                            events.append(json.loads(line))
                        except json.JSONDecodeError:
                            pass
                self.send_json({"ok": True, "role": DB_ROLE, "events": events,
                                "count": STORE.changes_count})
            elif path == "/" or path == "/api":
                self.send_json({
                    "service": f"gsb-db-{DB_ROLE}",
                    "endpoints": ["GET /health", "GET /state", "GET /changes",
                                  "GET /admin/sync", "POST /db/apply",
                                  "POST /admin/fence", "POST /admin/unfence"],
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
            if path == "/db/apply":
                payload = self.read_json()
                status, body = STORE.apply(payload)
                self.send_json(body, status)
            elif path == "/admin/fence":
                with STORE.lock:
                    STORE.fenced = True
                    STORE._persist()
                    info = STORE.sync_info()
                self.send_json({"ok": True, "fenced": True, **info})
            elif path == "/admin/unfence":
                with STORE.lock:
                    STORE.fenced = False
                    STORE._persist()
                    info = STORE.sync_info()
                self.send_json({"ok": True, "fenced": False, **info})
            else:
                self.send_json({"ok": False, "code": "NOT_FOUND", "path": path}, 404)
        except json.JSONDecodeError:
            self.send_json({"ok": False, "code": "BAD_JSON"}, 400)
        except Exception as exc:  # noqa: BLE001
            self.send_json({"ok": False, "code": "INTERNAL_ERROR",
                            "message": str(exc)}, 500)


def main() -> None:
    consumer = threading.Thread(target=STORE.consume_loop,
                               name=f"consumer-{DB_ROLE}", daemon=True)
    consumer.start()
    STORE.start_snapshot_flusher()
    server = start_server(DbHandler, DB_HOST, DB_PORT)
    print(f"[db:{DB_ROLE}] listening on http://{DB_HOST}:{DB_PORT} "
          f"mq={MQ_URL} data={DATA_DIR}", flush=True)
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        STORE.flush_snapshot()
        server.shutdown()


if __name__ == "__main__":
    main()
