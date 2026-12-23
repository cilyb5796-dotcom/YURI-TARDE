#!/usr/bin/env python3
"""
Portable Zero-Dependency Trading Journal Sync Server (Python 3)
- Binds to 0.0.0.0 by default (localhost, LAN 192.168.x.x, Cloudflare/ngrok tunnels)
- Auto-creates ./data, ./data/backups, and ./data/journal-data.json on first run
- Full CORS + Chrome Private Network Access preflight support
- Atomic writes, rolling backups, corruption auto-recovery, and live SSE sync

Usage:
    python server.py
    python server.py 9000
    HOST=0.0.0.0 PORT=8787 python server.py
"""

from __future__ import annotations

import datetime as dt
import json
import mimetypes
import os
import posixpath
import queue
import re
import socket
import sys
import threading
import time
import urllib.parse
import webbrowser
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent
DATA_DIR = ROOT_DIR / "data"
BACKUP_DIR = DATA_DIR / "backups"
DATA_FILE = ROOT_DIR / "data.json"
LEGACY_DATA_FILE = DATA_DIR / "journal-data.json"
BLOCKED_STATIC_FILES = {"data.json", "server.js", "server.py", "package.json", "start.bat", "start.sh"}
MAX_BODY_BYTES = 25 * 1024 * 1024  # 25 MB
MAX_BACKUPS = 25
BACKUP_COOLDOWN_SEC = 30.0
UNSAFE_KEYS = {"__proto__", "constructor", "prototype"}
ISO_DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
BACKUP_NAME_RE = re.compile(r"^journal-\d{8}-\d{6}.*\.json$")

ARGS = sys.argv[1:]
OPEN_BROWSER = "--open" in ARGS
HOST = os.environ.get("HOST", "0.0.0.0")
_cli_port = next((int(a) for a in ARGS if a.isdigit()), None)
PREFERRED_PORT = _cli_port if (_cli_port and 0 < _cli_port < 65536) else int(os.environ.get("PORT", "8787") or 8787)

mimetypes.add_type("text/javascript; charset=utf-8", ".js")
mimetypes.add_type("text/css; charset=utf-8", ".css")
mimetypes.add_type("text/html; charset=utf-8", ".html")
mimetypes.add_type("image/svg+xml", ".svg")
mimetypes.add_type("application/json; charset=utf-8", ".json")


def make_initial_state() -> dict:
    return {
        "version": 7,
        "revision": 1,
        "updatedAt": 0,
        "hasUserEdits": False,
        "lastClientId": "server-init",
        "settings": {
            "traderName": "YURI TRADER",
            "pairName": "XAUUSDc",
            "title": "XAUUSDc Trading Summary",
            "accountType": "CENT ACCOUNT",
            "currencySymbol": "$",
            "startBalanceUsd": 1000.00,
            "dateRangeOverride": "",
            "winRateOverride": "",
            "slTpSubtitle": "SL: 8-15 pts · TP: 1:1.5",
            "beSubtitleOverride": "",
            "autoSignOutcomes": True,
            "countOffsets": {"tp": 0, "sl": 0, "be": 0, "wrWins": 0, "wrTotal": 0},
        },
        "entries": [
            {"id": "seed-1", "date": "2026-12-08", "pnl": -63.91, "outcome": "SL", "detail": "SL Hit (8-15 pts) - Trade 1", "lot": "", "entry": "", "sl": "", "tp": "", "note": ""},
            {"id": "seed-2", "date": "2026-12-09", "pnl": 295.06, "outcome": "TP", "detail": "TP Hit (1:1.5) - Trade 2", "lot": "", "entry": "", "sl": "", "tp": "", "note": ""},
            {"id": "seed-3", "date": "2026-12-11", "pnl": -163.33, "outcome": "SL", "detail": "SL Hit (8-15 pts) - Trade 3", "lot": "", "entry": "", "sl": "", "tp": "", "note": ""},
            {"id": "seed-4", "date": "2026-12-14", "pnl": 152.52, "outcome": "TP", "detail": "TP Hit (1:1.5) - Trade 4", "lot": "", "entry": "", "sl": "", "tp": "", "note": ""},
            {"id": "seed-5", "date": "2026-12-15", "pnl": 3.07, "outcome": "BE", "detail": "BE (+5.00 pts) - Trade 5", "pts": 5.00, "lot": "", "entry": "", "sl": "", "tp": "", "note": ""},
            {"id": "seed-6", "date": "2026-12-17", "pnl": -145.98, "outcome": "SL", "detail": "SL Hit (8-15 pts) - Trade 6", "lot": "", "entry": "", "sl": "", "tp": "", "note": ""},
            {"id": "seed-7", "date": "2026-12-18", "pnl": 196.17, "outcome": "TP", "detail": "TP Hit (1:1.5) - Trade 7", "lot": "", "entry": "", "sl": "", "tp": "", "note": ""},
            {"id": "seed-8", "date": "2026-12-22", "pnl": 224.24, "outcome": "TP", "detail": "TP Hit (1:1.5) - Trade 8", "lot": "", "entry": "", "sl": "", "tp": "", "note": ""},
            {"id": "seed-9", "date": "2026-12-23", "pnl": 142.15, "outcome": "TP", "detail": "TP Hit (+$8.40 & +$133.75) - Today", "legs": [8.40, 133.75], "lot": "", "entry": "", "sl": "", "tp": "", "note": ""},
        ],
        "dailyNotes": {},
        "journal": {
            "tabs": [
                {"id": "tradingPlan", "title": "Trading Plan", "body": "", "updatedAt": ""},
                {"id": "marketObservations", "title": "Market Observations", "body": "", "updatedAt": ""},
                {"id": "dailyReflections", "title": "Daily Reflections", "body": "", "updatedAt": ""},
            ],
            "tradingPlan": "",
            "marketObservations": "",
            "dailyReflections": "",
            "customNotes": [],
        },
    }


def ensure_dirs() -> None:
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)


def atomic_write_json(target: Path, payload: dict) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.parent / f".tmp-{os.getpid()}-{time.time_ns()}.json"
    text = json.dumps(payload, indent=2, ensure_ascii=False)
    with open(tmp, "w", encoding="utf-8") as fh:
        fh.write(text)
        fh.flush()
        os.fsync(fh.fileno())
    last_err: OSError | None = None
    for attempt in range(4):
        try:
            os.replace(tmp, target)
            return
        except PermissionError as exc:
            last_err = exc
            time.sleep(0.04 * (attempt + 1))
    try:
        target.write_bytes(tmp.read_bytes())
        tmp.unlink(missing_ok=True)
        return
    except OSError:
        pass
    tmp.unlink(missing_ok=True)
    if last_err:
        raise last_err


def list_backup_files() -> list[str]:
    try:
        return sorted(
            [p.name for p in BACKUP_DIR.iterdir() if p.is_file() and BACKUP_NAME_RE.match(p.name)],
            reverse=True,
        )
    except OSError:
        return []


def round2(value: float) -> float:
    return round(float(value), 2)


def sanitize_daily_notes(raw) -> dict:
    out: dict[str, str] = {}
    if not isinstance(raw, dict):
        return out
    for k, v in raw.items():
        if k in UNSAFE_KEYS or not isinstance(k, str) or not ISO_DATE_RE.match(k):
            continue
        if isinstance(v, str) and v.strip():
            out[k] = v
    return out


def sanitize_journal(raw) -> dict:
    if not isinstance(raw, dict):
        return make_initial_state()["journal"]
    if isinstance(raw.get("tabs"), list):
        tabs = []
        for idx, t in enumerate(raw["tabs"]):
            if not isinstance(t, dict):
                continue
            tabs.append({
                "id": str(t.get("id") or f"tab-{int(time.time() * 1000)}-{idx}"),
                "title": str(t.get("title") if t.get("title") is not None else "Untitled Note"),
                "body": str(t.get("body") if t.get("body") is not None else ""),
                "updatedAt": str(t.get("updatedAt") or ""),
            })
    else:
        tabs = [
            {"id": "tradingPlan", "title": "Trading Plan", "body": str(raw.get("tradingPlan") or ""), "updatedAt": ""},
            {"id": "marketObservations", "title": "Market Observations", "body": str(raw.get("marketObservations") or ""), "updatedAt": ""},
            {"id": "dailyReflections", "title": "Daily Reflections", "body": str(raw.get("dailyReflections") or ""), "updatedAt": ""},
        ]
        if isinstance(raw.get("customNotes"), list):
            for idx, n in enumerate(raw["customNotes"]):
                if not isinstance(n, dict):
                    continue
                tabs.append({
                    "id": str(n.get("id") or f"note-{int(time.time() * 1000)}-{idx}"),
                    "title": str(n.get("title") if n.get("title") is not None else "Untitled Note"),
                    "body": str(n.get("body") if n.get("body") is not None else ""),
                    "updatedAt": str(n.get("updatedAt") or ""),
                })

    def by_id(tab_id: str) -> str:
        for t in tabs:
            if t["id"] == tab_id:
                return t["body"]
        return ""

    custom = [
        {"id": t["id"], "title": t["title"], "body": t["body"], "updatedAt": t["updatedAt"]}
        for t in tabs
        if t["id"] not in {"tradingPlan", "marketObservations", "dailyReflections"}
    ]
    return {
        "tabs": tabs,
        "tradingPlan": by_id("tradingPlan"),
        "marketObservations": by_id("marketObservations"),
        "dailyReflections": by_id("dailyReflections"),
        "customNotes": custom,
    }


def sanitize_settings(raw, fallback: dict | None = None) -> dict:
    base = fallback or make_initial_state()["settings"]
    if not isinstance(raw, dict):
        return dict(base)

    def to_int(val) -> int:
        try:
            return int(float(val))
        except (TypeError, ValueError):
            return 0

    off_raw = raw.get("countOffsets") if isinstance(raw.get("countOffsets"), dict) else {}
    try:
        sb = round2(float(raw["startBalanceUsd"])) if raw.get("startBalanceUsd") not in (None, "") else base["startBalanceUsd"]
    except (TypeError, ValueError):
        sb = base["startBalanceUsd"]

    acct = str(raw["accountType"]) if raw.get("accountType") is not None and str(raw["accountType"]).strip() else base["accountType"]
    return {
        "traderName": str(raw["traderName"]) if "traderName" in raw and raw["traderName"] is not None else base["traderName"],
        "pairName": str(raw["pairName"]) if "pairName" in raw and raw["pairName"] is not None else base["pairName"],
        "title": str(raw["title"]) if "title" in raw and raw["title"] is not None else base["title"],
        "accountType": acct,
        "currencySymbol": str(raw["currencySymbol"]) if "currencySymbol" in raw and raw["currencySymbol"] is not None else "$",
        "startBalanceUsd": sb,
        "dateRangeOverride": str(raw.get("dateRangeOverride") or ""),
        "winRateOverride": str(raw.get("winRateOverride") or ""),
        "slTpSubtitle": str(raw["slTpSubtitle"]) if "slTpSubtitle" in raw and raw["slTpSubtitle"] is not None else base["slTpSubtitle"],
        "beSubtitleOverride": str(raw.get("beSubtitleOverride") or ""),
        "autoSignOutcomes": raw["autoSignOutcomes"] if isinstance(raw.get("autoSignOutcomes"), bool) else True,
        "countOffsets": {
            "tp": to_int(off_raw.get("tp", 0)),
            "sl": to_int(off_raw.get("sl", 0)),
            "be": to_int(off_raw.get("be", 0)),
            "wrWins": to_int(off_raw.get("wrWins", 0)),
            "wrTotal": to_int(off_raw.get("wrTotal", 0)),
        },
    }


def sanitize_entries(raw_list) -> list[dict]:
    if not isinstance(raw_list, list):
        return []
    out = []
    for idx, e in enumerate(raw_list):
        if not isinstance(e, dict):
            continue
        date = e.get("date")
        if not isinstance(date, str) or not ISO_DATE_RE.match(date):
            continue
        try:
            pnl = round2(float(e.get("pnl")))
        except (TypeError, ValueError):
            continue
        raw_out = str(e.get("outcome") or "").strip().upper()
        outcome = raw_out if raw_out in {"TP", "SL", "BE"} else ("SL" if pnl < 0 else ("BE" if pnl == 0 else "TP"))
        item: dict = {
            "id": str(e.get("id") or f"entry-{int(time.time() * 1000)}-{idx}"),
            "date": date,
            "pnl": pnl,
            "outcome": outcome,
            "detail": str(e.get("detail") if e.get("detail") is not None else ""),
            "lot": str(e.get("lot") if e.get("lot") is not None else ""),
            "entry": str(e.get("entry") if e.get("entry") is not None else ""),
            "sl": str(e.get("sl") if e.get("sl") is not None else ""),
            "tp": str(e.get("tp") if e.get("tp") is not None else ""),
            "note": str(e.get("note") if e.get("note") is not None else ""),
        }
        if e.get("pts") not in (None, ""):
            try:
                item["pts"] = round2(float(e["pts"]))
            except (TypeError, ValueError):
                pass
        if isinstance(e.get("legs"), list):
            legs = []
            for v in e["legs"]:
                try:
                    legs.append(round2(float(v)))
                except (TypeError, ValueError):
                    pass
            if legs:
                item["legs"] = legs
        out.append(item)
    return out


class JournalStore:
    def __init__(self) -> None:
        self.lock = threading.Lock()
        self.last_backup_at = 0.0
        self.clients: dict[str, queue.Queue] = {}
        self.clients_lock = threading.Lock()
        self.data = self._load_or_init()

    def _create_backup_unlocked(self, payload: dict, force: bool = False) -> None:
        now = time.time()
        if not force and (now - self.last_backup_at) < BACKUP_COOLDOWN_SEC:
            return
        self.last_backup_at = now
        stamp = dt.datetime.now().strftime("%Y%m%d-%H%M%S")
        name = f"journal-{stamp}-rev{payload.get('revision', 1)}.json"
        try:
            atomic_write_json(BACKUP_DIR / name, payload)
            for old in list_backup_files()[MAX_BACKUPS:]:
                try:
                    (BACKUP_DIR / old).unlink()
                except OSError:
                    pass
        except OSError as exc:
            print(f"[WARN] Backup skipped: {exc}", flush=True)

    def _load_or_init(self) -> dict:
        ensure_dirs()
        if DATA_FILE.exists():
            try:
                parsed = json.loads(DATA_FILE.read_text(encoding="utf-8"))
                if isinstance(parsed, dict):
                    return {
                        "version": 7,
                        "revision": max(1, int(parsed.get("revision") or 1)),
                        "updatedAt": int(parsed.get("updatedAt") or 0),
                        "hasUserEdits": bool(parsed.get("hasUserEdits")),
                        "lastClientId": str(parsed.get("lastClientId") or "server"),
                        "settings": sanitize_settings(parsed.get("settings")),
                        "entries": sanitize_entries(parsed.get("entries")),
                        "dailyNotes": sanitize_daily_notes(parsed.get("dailyNotes")),
                        "journal": sanitize_journal(parsed.get("journal")),
                    }
            except Exception:
                bad_name = f"journal-data.corrupted-{int(time.time())}.json"
                try:
                    os.replace(DATA_FILE, DATA_DIR / bad_name)
                except OSError:
                    pass
                print(f"[WARN] Corrupted journal-data.json moved to data/{bad_name}. Checking backups...", flush=True)
                for bf in list_backup_files():
                    try:
                        rec = json.loads((BACKUP_DIR / bf).read_text(encoding="utf-8"))
                        if isinstance(rec, dict):
                            atomic_write_json(DATA_FILE, rec)
                            print(f"[OK] Recovered workspace from data/backups/{bf}", flush=True)
                            return rec
                    except Exception:
                        continue
        if not DATA_FILE.exists() and LEGACY_DATA_FILE.exists():
            try:
                legacy = json.loads(LEGACY_DATA_FILE.read_text(encoding="utf-8"))
                if isinstance(legacy, dict):
                    imported = {
                        "version": 7,
                        "revision": max(1, int(legacy.get("revision") or 1)),
                        "updatedAt": int(legacy.get("updatedAt") or int(time.time() * 1000)),
                        "hasUserEdits": bool(legacy.get("hasUserEdits")),
                        "lastClientId": str(legacy.get("lastClientId") or "migrated"),
                        "settings": sanitize_settings(legacy.get("settings")),
                        "entries": sanitize_entries(legacy.get("entries") if isinstance(legacy.get("entries"), list) else []),
                        "dailyNotes": sanitize_daily_notes(legacy.get("dailyNotes")),
                        "journal": sanitize_journal(legacy.get("journal")),
                    }
                    atomic_write_json(DATA_FILE, imported)
                    self._create_backup_unlocked(imported, force=True)
                    print("[OK] Migrated data/journal-data.json -> ./data.json", flush=True)
                    return imported
            except Exception:
                pass
        fresh = make_initial_state()
        atomic_write_json(DATA_FILE, fresh)
        self._create_backup_unlocked(fresh, force=True)
        print("[OK] Auto-created ./data.json", flush=True)
        return fresh

    def snapshot(self) -> dict:
        with self.lock:
            return json.loads(json.dumps(self.data))

    def save(self, body: dict, fallback_client_id: str) -> tuple[int, dict]:
        with self.lock:
            force = bool(body.get("force"))
            exp = body.get("expectedRevision")
            if not force and exp is not None:
                try:
                    if int(exp) != int(self.data["revision"]):
                        return 409, {"ok": False, "error": "conflict", "data": self.data}
                except (TypeError, ValueError):
                    pass

            prev_count = len(self.data.get("entries", []))
            inc_entries = body.get("entries")
            is_shrink = isinstance(inc_entries, list) and len(inc_entries) < prev_count
            self._create_backup_unlocked(self.data, force=(force or is_shrink))

            client_id = str(body.get("lastClientId") or fallback_client_id or "unknown")
            next_data = {
                "version": 7,
                "revision": int(self.data["revision"]) + 1,
                "updatedAt": int(body.get("updatedAt") or int(time.time() * 1000)),
                "hasUserEdits": bool(body.get("hasUserEdits", True)),
                "lastClientId": client_id,
                "settings": sanitize_settings(body.get("settings"), self.data["settings"]) if "settings" in body else self.data["settings"],
                "entries": sanitize_entries(inc_entries) if isinstance(inc_entries, list) else self.data["entries"],
                "dailyNotes": sanitize_daily_notes(body.get("dailyNotes")) if isinstance(body.get("dailyNotes"), dict) else self.data["dailyNotes"],
                "journal": sanitize_journal(body.get("journal")) if isinstance(body.get("journal"), dict) else self.data["journal"],
            }
            atomic_write_json(DATA_FILE, next_data)
            self.data = next_data
            rev = next_data["revision"]
            ts = next_data["updatedAt"]

        self.broadcast({"type": "update", "revision": rev, "updatedAt": ts, "lastClientId": client_id, "clients": self.client_count()})
        return 200, {"ok": True, "revision": rev, "updatedAt": ts, "backups": len(list_backup_files())}

    def patch(self, body: dict, fallback_client_id: str) -> tuple[int, dict]:
        with self.lock:
            self._create_backup_unlocked(self.data, force=False)
            client_id = str(body.get("lastClientId") or fallback_client_id or "patch")
            merged_settings = (
                sanitize_settings({**self.data["settings"], **body["settings"]}, self.data["settings"])
                if isinstance(body.get("settings"), dict)
                else self.data["settings"]
            )
            merged_notes = (
                {**self.data["dailyNotes"], **sanitize_daily_notes(body["dailyNotes"])}
                if isinstance(body.get("dailyNotes"), dict)
                else self.data["dailyNotes"]
            )
            next_data = {
                "version": 7,
                "revision": int(self.data["revision"]) + 1,
                "updatedAt": int(body.get("updatedAt") or int(time.time() * 1000)),
                "hasUserEdits": True,
                "lastClientId": client_id,
                "settings": merged_settings,
                "entries": sanitize_entries(body["entries"]) if isinstance(body.get("entries"), list) else self.data["entries"],
                "dailyNotes": merged_notes,
                "journal": sanitize_journal(body["journal"]) if isinstance(body.get("journal"), dict) else self.data["journal"],
            }
            atomic_write_json(DATA_FILE, next_data)
            self.data = next_data
            rev, ts = next_data["revision"], next_data["updatedAt"]
            snap = json.loads(json.dumps(self.data))
        self.broadcast({"type": "update", "revision": rev, "updatedAt": ts, "lastClientId": client_id, "clients": self.client_count()})
        return 200, {"ok": True, "revision": rev, "updatedAt": ts, "data": snap}

    def reset(self, fallback_client_id: str) -> tuple[int, dict]:
        with self.lock:
            self._create_backup_unlocked(self.data, force=True)
            base = make_initial_state()
            client_id = str(fallback_client_id or "reset")
            next_data = {
                "version": 7,
                "revision": int(self.data["revision"]) + 1,
                "updatedAt": int(time.time() * 1000),
                "hasUserEdits": True,
                "lastClientId": client_id,
                "settings": {
                    **base["settings"],
                    "startBalanceUsd": 0,
                    "slTpSubtitle": "SL: 0 pts · TP: 0",
                    "winRateOverride": "",
                    "dateRangeOverride": "",
                    "beSubtitleOverride": "",
                },
                "entries": [],
                "dailyNotes": {},
                "journal": sanitize_journal({"tabs": base["journal"]["tabs"]}),
            }
            atomic_write_json(DATA_FILE, next_data)
            self.data = next_data
            rev, ts = next_data["revision"], next_data["updatedAt"]
            snap = json.loads(json.dumps(self.data))
        self.broadcast({"type": "update", "revision": rev, "updatedAt": ts, "lastClientId": client_id, "clients": self.client_count()})
        return 200, {"ok": True, "revision": rev, "updatedAt": ts, "data": snap}

    def merge(self, body: dict, fallback_client_id: str) -> tuple[int, dict]:
        def fp(e: dict) -> str:
            return "|".join([
                str(e.get("date", "")),
                str(e.get("outcome", "")),
                f"{round2(float(e.get('pnl', 0))):.2f}",
                str(e.get("detail") or "").strip().lower(),
                str(e.get("lot") or "").strip().lower(),
                str(e.get("entry") or "").strip().lower(),
                str(e.get("sl") or "").strip().lower(),
                str(e.get("tp") or "").strip().lower(),
                str(e.get("note") or "").strip().lower(),
            ])

        with self.lock:
            self._create_backup_unlocked(self.data, force=True)
            skip_dupes = body.get("skipExactDupes", True) is not False
            apply_settings = bool(body.get("applyIncomingSettings"))
            prefer_inc = bool(body.get("preferIncomingIds"))
            client_id = str(body.get("lastClientId") or fallback_client_id or "merge")

            entry_map: dict[str, dict] = {}
            fp_set: set[str] = set()
            for cur in self.data.get("entries", []):
                entry_map[cur["id"]] = cur
                fp_set.add(fp(cur))

            added_entries = 0
            skipped_dupes = 0
            for clean in sanitize_entries(body.get("entries") or []):
                if clean["id"] in entry_map:
                    if prefer_inc:
                        entry_map[clean["id"]] = clean
                    skipped_dupes += 1
                    continue
                sig = fp(clean)
                if skip_dupes and sig in fp_set:
                    skipped_dupes += 1
                    continue
                entry_map[clean["id"]] = clean
                fp_set.add(sig)
                added_entries += 1

            daily_notes = dict(self.data.get("dailyNotes", {}))
            added_notes = 0
            for date, text in sanitize_daily_notes(body.get("dailyNotes") or {}).items():
                cur_text = (daily_notes.get(date) or "").strip()
                if not cur_text:
                    daily_notes[date] = text
                    added_notes += 1
                elif cur_text != text.strip() and text.strip() not in cur_text:
                    daily_notes[date] = f"{cur_text}\n\n--- Merged ---\n{text.strip()}"
                    added_notes += 1

            cur_j = sanitize_journal(self.data.get("journal"))
            inc_j = sanitize_journal(body.get("journal")) if isinstance(body.get("journal"), dict) else {"tabs": []}
            tabs = [dict(t) for t in cur_j["tabs"]]
            tab_map = {t["id"]: t for t in tabs}
            merged_tabs = 0
            for rt in inc_j["tabs"]:
                ex = tab_map.get(rt["id"])
                if not ex:
                    if rt["id"] in {"tradingPlan", "marketObservations", "dailyReflections"} and not rt["body"].strip():
                        continue
                    copy = dict(rt)
                    tabs.append(copy)
                    tab_map[copy["id"]] = copy
                    merged_tabs += 1
                elif rt["body"].strip():
                    if not ex["body"].strip():
                        ex["body"] = rt["body"]
                        ex["updatedAt"] = rt["updatedAt"] or dt.datetime.now(dt.timezone.utc).isoformat()
                        merged_tabs += 1
                    elif ex["body"].strip() != rt["body"].strip() and rt["body"].strip() not in ex["body"]:
                        ex["body"] = f"{ex['body'].strip()}\n\n--- Merged ---\n{rt['body'].strip()}"
                        ex["updatedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
                        merged_tabs += 1

            next_settings = (
                sanitize_settings(body["settings"], self.data["settings"])
                if apply_settings and isinstance(body.get("settings"), dict)
                else self.data["settings"]
            )
            next_data = {
                "version": 7,
                "revision": int(self.data["revision"]) + 1,
                "updatedAt": int(time.time() * 1000),
                "hasUserEdits": True,
                "lastClientId": client_id,
                "settings": next_settings,
                "entries": list(entry_map.values()),
                "dailyNotes": daily_notes,
                "journal": sanitize_journal({"tabs": tabs}),
            }
            atomic_write_json(DATA_FILE, next_data)
            self.data = next_data
            rev, ts = next_data["revision"], next_data["updatedAt"]
            snap = json.loads(json.dumps(self.data))

        self.broadcast({"type": "update", "revision": rev, "updatedAt": ts, "lastClientId": client_id, "clients": self.client_count()})
        return 200, {
            "ok": True,
            "revision": rev,
            "updatedAt": ts,
            "stats": {"addedEntries": added_entries, "skippedDupes": skipped_dupes, "addedNotes": added_notes, "mergedTabs": merged_tabs},
            "data": snap,
        }

    def add_entry(self, body: dict, fallback_client_id: str) -> tuple[int, dict]:
        cleaned = sanitize_entries([body])
        if not cleaned:
            return 400, {"ok": False, "error": "Entry requires valid YYYY-MM-DD date and numeric pnl"}
        entry = cleaned[0]
        with self.lock:
            self._create_backup_unlocked(self.data, force=False)
            client_id = str(fallback_client_id or "api-create")
            next_data = {**self.data, "revision": int(self.data["revision"]) + 1, "updatedAt": int(time.time() * 1000), "hasUserEdits": True, "lastClientId": client_id, "entries": [*self.data["entries"], entry]}
            atomic_write_json(DATA_FILE, next_data)
            self.data = next_data
            rev, ts = next_data["revision"], next_data["updatedAt"]
        self.broadcast({"type": "update", "revision": rev, "updatedAt": ts, "lastClientId": client_id, "clients": self.client_count()})
        return 201, {"ok": True, "revision": rev, "entry": entry}

    def update_entry(self, entry_id: str, body: dict, fallback_client_id: str) -> tuple[int, dict]:
        with self.lock:
            idx = next((i for i, e in enumerate(self.data["entries"]) if e["id"] == entry_id), -1)
            if idx < 0:
                return 404, {"ok": False, "error": "Entry not found"}
            merged_raw = {**self.data["entries"][idx], **body, "id": entry_id}
            cleaned = sanitize_entries([merged_raw])
            if not cleaned:
                return 400, {"ok": False, "error": "Invalid entry fields"}
            entry = cleaned[0]
            entries = list(self.data["entries"])
            entries[idx] = entry
            self._create_backup_unlocked(self.data, force=False)
            client_id = str(fallback_client_id or "api-update")
            next_data = {**self.data, "revision": int(self.data["revision"]) + 1, "updatedAt": int(time.time() * 1000), "hasUserEdits": True, "lastClientId": client_id, "entries": entries}
            atomic_write_json(DATA_FILE, next_data)
            self.data = next_data
            rev, ts = next_data["revision"], next_data["updatedAt"]
        self.broadcast({"type": "update", "revision": rev, "updatedAt": ts, "lastClientId": client_id, "clients": self.client_count()})
        return 200, {"ok": True, "revision": rev, "entry": entry}

    def delete_entry(self, entry_id: str, fallback_client_id: str) -> tuple[int, dict]:
        with self.lock:
            if not any(e["id"] == entry_id for e in self.data["entries"]):
                return 404, {"ok": False, "error": "Entry not found"}
            entries = [e for e in self.data["entries"] if e["id"] != entry_id]
            self._create_backup_unlocked(self.data, force=True)
            client_id = str(fallback_client_id or "api-delete")
            next_data = {**self.data, "revision": int(self.data["revision"]) + 1, "updatedAt": int(time.time() * 1000), "hasUserEdits": True, "lastClientId": client_id, "entries": entries}
            atomic_write_json(DATA_FILE, next_data)
            self.data = next_data
            rev, ts = next_data["revision"], next_data["updatedAt"]
        self.broadcast({"type": "update", "revision": rev, "updatedAt": ts, "lastClientId": client_id, "clients": self.client_count()})
        return 200, {"ok": True, "revision": rev, "deletedId": entry_id}

    def set_daily_note(self, date: str, text: str | None, fallback_client_id: str) -> tuple[int, dict]:
        with self.lock:
            daily_notes = dict(self.data.get("dailyNotes", {}))
            if text and text.strip():
                daily_notes[date] = text
            else:
                daily_notes.pop(date, None)
            self._create_backup_unlocked(self.data, force=False)
            client_id = str(fallback_client_id or "api-note")
            next_data = {**self.data, "revision": int(self.data["revision"]) + 1, "updatedAt": int(time.time() * 1000), "hasUserEdits": True, "lastClientId": client_id, "dailyNotes": daily_notes}
            atomic_write_json(DATA_FILE, next_data)
            self.data = next_data
            rev, ts = next_data["revision"], next_data["updatedAt"]
        self.broadcast({"type": "update", "revision": rev, "updatedAt": ts, "lastClientId": client_id, "clients": self.client_count()})
        return 200, {"ok": True, "revision": rev, "date": date, "note": daily_notes.get(date, "")}

    def client_count(self) -> int:
        with self.clients_lock:
            return max(1, len(self.clients))

    def add_client(self, cid: str) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=64)
        with self.clients_lock:
            self.clients[cid] = q
        self.broadcast({"type": "clients", "clients": self.client_count()})
        return q

    def remove_client(self, cid: str) -> None:
        with self.clients_lock:
            self.clients.pop(cid, None)
        self.broadcast({"type": "clients", "clients": self.client_count()})

    def broadcast(self, payload: dict) -> None:
        msg = f"data: {json.dumps(payload)}\n\n".encode("utf-8")
        with self.clients_lock:
            items = list(self.clients.items())
        for cid, q in items:
            try:
                q.put_nowait(msg)
            except queue.Full:
                self.remove_client(cid)


def build_csv_export(data: dict) -> bytes:
    def esc(val) -> str:
        return '"' + str("" if val is None else val).replace('"', '""') + '"'

    lines = ["Date,Outcome,Result,BE_Points,Lot,Entry,SL,TP,Legs,Label,Notes"]
    sorted_entries = sorted(data.get("entries", []), key=lambda e: (e["date"], e["id"]))
    daily_notes = data.get("dailyNotes", {})
    for e in sorted_entries:
        legs_str = "; ".join(str(x) for x in e.get("legs", [])) if isinstance(e.get("legs"), list) else ""
        pts_str = f"{float(e['pts']):.2f}" if e.get("pts") is not None else ""
        lines.append(",".join([
            e["date"],
            e["outcome"],
            f"{float(e['pnl']):.2f}",
            pts_str,
            esc(e.get("lot", "")),
            esc(e.get("entry", "")),
            esc(e.get("sl", "")),
            esc(e.get("tp", "")),
            esc(legs_str),
            esc(e.get("detail", "")),
            esc(e.get("note") or daily_notes.get(e["date"], "")),
        ]))
    return ("\ufeff" + "\n".join(lines)).encode("utf-8")


def get_lan_urls(port: int) -> list[str]:
    ips: set[str] = set()
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.settimeout(0.2)
        sock.connect(("10.255.255.255", 1))
        ip = sock.getsockname()[0]
        sock.close()
        if ip and not ip.startswith("127.") and not ip.startswith("169.254."):
            ips.add(ip)
    except OSError:
        pass
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ip = info[4][0]
            if ip and not ip.startswith("127.") and not ip.startswith("169.254."):
                ips.add(ip)
    except OSError:
        pass
    rank = lambda ip: 0 if ip.startswith("192.168.") else (1 if ip.startswith("10.") else (2 if ip.startswith("172.") else 3))
    return [f"http://{ip}:{port}" for ip in sorted(ips, key=lambda ip: (rank(ip), ip))]


STORE = JournalStore()
ACTIVE_PORT = PREFERRED_PORT


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt: str, *args) -> None:
        # Quiet normal polling noise; errors still print cleanly
        pass

    def _set_cors(self) -> None:
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS, HEAD")
        req_hdrs = self.headers.get("Access-Control-Request-Headers")
        self.send_header("Access-Control-Allow-Headers", req_hdrs or "Content-Type, X-Client-Id, ngrok-skip-browser-warning, Cache-Control")
        self.send_header("Access-Control-Max-Age", "86400")
        if (self.headers.get("Access-Control-Request-Private-Network") or "").lower() == "true":
            self.send_header("Access-Control-Allow-Private-Network", "true")

    def _send_json(self, status: int, obj: dict, head_only: bool = False) -> None:
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self._set_cors()
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if not head_only:
            self.wfile.write(body)

    def _read_json_body(self) -> dict | None:
        try:
            length = int(self.headers.get("Content-Length") or "0")
        except ValueError:
            self._send_json(400, {"ok": False, "error": "Invalid Content-Length"})
            return None
        if length > MAX_BODY_BYTES:
            self._send_json(413, {"ok": False, "error": "Payload too large"})
            return None
        raw = self.rfile.read(length) if length > 0 else b"{}"
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except Exception:
            self._send_json(400, {"ok": False, "error": "Invalid JSON body"})
            return None
        if not isinstance(parsed, dict):
            self._send_json(400, {"ok": False, "error": "Expected JSON object"})
            return None
        return parsed

    def _serve_static(self, pathname: str, head_only: bool = False) -> None:
        rel = "/index.html" if pathname == "/" else urllib.parse.unquote(pathname)
        rel = rel.replace("\\", "/")
        parts = [p for p in rel.split("/") if p]
        if (
            any(p == ".." or p.startswith(".") for p in parts)
            or (parts and parts[0].lower() == "data")
            or (len(parts) == 1 and parts[0].lower() in BLOCKED_STATIC_FILES)
        ):
            self.send_response(403)
            self._set_cors()
            self.end_headers()
            if not head_only:
                self.wfile.write(b"Forbidden")
            return
        safe_rel = posixpath.normpath(rel).lstrip("/")
        target = (ROOT_DIR / safe_rel).resolve()
        if not str(target).startswith(str(ROOT_DIR.resolve())):
            self.send_response(403)
            self.end_headers()
            return
        if target.is_dir():
            target = target / "index.html"
        if not target.is_file():
            self.send_response(404)
            self._set_cors()
            self.end_headers()
            if not head_only:
                self.wfile.write(b"Not found")
            return
        data = target.read_bytes()
        ctype, _ = mimetypes.guess_type(str(target))
        if not ctype:
            ctype = "application/octet-stream"
        self.send_response(200)
        self._set_cors()
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-cache" if target.suffix.lower() == ".html" else "public, max-age=300")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if not head_only:
            self.wfile.write(data)

    def do_OPTIONS(self) -> None:
        self.send_response(HTTPStatus.NO_CONTENT)
        self._set_cors()
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_HEAD(self) -> None:
        self._handle_get_or_head(head_only=True)

    def do_GET(self) -> None:
        self._handle_get_or_head(head_only=False)

    def _handle_get_or_head(self, head_only: bool) -> None:
        parsed = urllib.parse.urlparse(self.path)
        pathname = re.sub(r"/{2,}", "/", parsed.path)

        if pathname == "/api/health":
            snap = STORE.snapshot()
            self._send_json(200, {
                "ok": True,
                "app": "yuri-trader-journal",
                "engine": "python",
                "storage": "data.json",
                "revision": snap["revision"],
                "clients": STORE.client_count(),
                "backups": len(list_backup_files()),
                "lanUrls": get_lan_urls(ACTIVE_PORT),
                "host": HOST,
                "port": ACTIVE_PORT,
                "time": dt.datetime.now(dt.timezone.utc).isoformat(),
            }, head_only=head_only)
            return

        if pathname == "/api/data":
            self._send_json(200, STORE.snapshot(), head_only=head_only)
            return

        if pathname == "/api/entries":
            snap = STORE.snapshot()
            self._send_json(200, {"ok": True, "revision": snap["revision"], "entries": snap["entries"]}, head_only=head_only)
            return

        if pathname == "/api/export/json":
            snap = STORE.snapshot()
            snap["exportedAt"] = dt.datetime.now(dt.timezone.utc).isoformat()
            body = json.dumps(snap, indent=2, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self._set_cors()
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Disposition", 'attachment; filename="trading-journal-export.json"')
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if not head_only:
                self.wfile.write(body)
            return

        if pathname == "/api/export/csv":
            body = build_csv_export(STORE.snapshot())
            self.send_response(200)
            self._set_cors()
            self.send_header("Content-Type", "text/csv; charset=utf-8")
            self.send_header("Content-Disposition", 'attachment; filename="trading-journal-export.csv"')
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if not head_only:
                self.wfile.write(body)
            return

        if pathname == "/api/backups":
            files = []
            for name in list_backup_files():
                p = BACKUP_DIR / name
                st = p.stat()
                files.append({
                    "name": name,
                    "size": st.st_size,
                    "modifiedAt": dt.datetime.fromtimestamp(st.st_mtime, tz=dt.timezone.utc).isoformat(),
                })
            self._send_json(200, {"ok": True, "backups": files}, head_only=head_only)
            return

        if pathname == "/api/backup/download":
            body = json.dumps(STORE.snapshot(), indent=2, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self._set_cors()
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Disposition", 'attachment; filename="trading-journal-server-backup.json"')
            self.send_header("Cache-Control", "no-store")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if not head_only:
                self.wfile.write(body)
            return

        if pathname == "/api/events" and not head_only:
            qs = urllib.parse.parse_qs(parsed.query)
            cid = (qs.get("clientId") or [f"sse-{time.time_ns()}"])[0]
            q = STORE.add_client(cid)
            self.send_response(200)
            self._set_cors()
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache, no-transform")
            self.send_header("Connection", "keep-alive")
            self.send_header("X-Accel-Buffering", "no")
            self.end_headers()
            try:
                hello = json.dumps({"type": "hello", "revision": STORE.snapshot()["revision"], "clients": STORE.client_count()})
                self.wfile.write(f"data: {hello}\n\n".encode("utf-8"))
                self.wfile.flush()
                while True:
                    try:
                        chunk = q.get(timeout=15.0)
                        self.wfile.write(chunk)
                        self.wfile.flush()
                    except queue.Empty:
                        self.wfile.write(b": keepalive\n\n")
                        self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError, OSError):
                pass
            finally:
                STORE.remove_client(cid)
            return

        if pathname.startswith("/api/"):
            self._send_json(404, {"ok": False, "error": "API route not found"}, head_only=head_only)
            return

        self._serve_static(pathname, head_only=head_only)

    def do_PUT(self) -> None:
        self._handle_write("PUT")

    def do_POST(self) -> None:
        self._handle_write("POST")

    def do_PATCH(self) -> None:
        self._handle_write("PATCH")

    def do_DELETE(self) -> None:
        self._handle_write("DELETE")

    def _handle_write(self, method: str) -> None:
        parsed = urllib.parse.urlparse(self.path)
        pathname = re.sub(r"/{2,}", "/", parsed.path)
        cid = self.headers.get("X-Client-Id") or "unknown"

        if pathname == "/api/data":
            if method == "DELETE":
                status, resp = STORE.reset(cid)
                self._send_json(status, resp)
                return
            body = self._read_json_body()
            if body is None:
                return
            if method == "PATCH":
                status, resp = STORE.patch(body, cid)
            else:
                status, resp = STORE.save(body, cid)
            self._send_json(status, resp)
            return

        if pathname == "/api/data/merge" and method == "POST":
            body = self._read_json_body()
            if body is None:
                return
            status, resp = STORE.merge(body, cid)
            self._send_json(status, resp)
            return

        if pathname == "/api/entries" and method == "POST":
            body = self._read_json_body()
            if body is None:
                return
            status, resp = STORE.add_entry(body, cid)
            self._send_json(status, resp)
            return

        if pathname.startswith("/api/entries/"):
            entry_id = urllib.parse.unquote(pathname[len("/api/entries/"):])
            if not entry_id or "/" in entry_id:
                self._send_json(400, {"ok": False, "error": "Invalid entry id"})
                return
            if method == "DELETE":
                status, resp = STORE.delete_entry(entry_id, cid)
                self._send_json(status, resp)
                return
            if method in {"PUT", "PATCH"}:
                body = self._read_json_body()
                if body is None:
                    return
                status, resp = STORE.update_entry(entry_id, body, cid)
                self._send_json(status, resp)
                return

        if pathname.startswith("/api/daily-notes/"):
            date = urllib.parse.unquote(pathname[len("/api/daily-notes/"):])
            if not ISO_DATE_RE.match(date):
                self._send_json(400, {"ok": False, "error": "Invalid date (use YYYY-MM-DD)"})
                return
            if method == "DELETE":
                status, resp = STORE.set_daily_note(date, None, cid)
                self._send_json(status, resp)
                return
            if method in {"PUT", "POST"}:
                body = self._read_json_body()
                if body is None:
                    return
                status, resp = STORE.set_daily_note(date, str(body.get("note") if body.get("note") is not None else body.get("text") or ""), cid)
                self._send_json(status, resp)
                return

        if pathname == "/api/backups/restore" and method == "POST":
            body = self._read_json_body()
            if body is None:
                return
            name = os.path.basename(str(body.get("name") or ""))
            if not name or name not in list_backup_files():
                self._send_json(404, {"ok": False, "error": "Backup not found"})
                return
            restored = json.loads((BACKUP_DIR / name).read_text(encoding="utf-8"))
            restored["force"] = True
            restored["hasUserEdits"] = True
            status, resp = STORE.save(restored, cid)
            self._send_json(status, resp)
            return

        self._send_json(404, {"ok": False, "error": "API route not found"})


def bind_with_fallback(start_port: int, attempts: int = 20) -> ThreadingHTTPServer:
    last_err: OSError | None = None
    for p in range(start_port, start_port + attempts):
        try:
            srv = ThreadingHTTPServer((HOST, p), Handler)
            srv.daemon_threads = True
            return srv
        except OSError as exc:
            last_err = exc
    raise last_err or OSError("Could not bind server port")


def main() -> None:
    global ACTIVE_PORT
    srv = bind_with_fallback(PREFERRED_PORT)
    ACTIVE_PORT = srv.server_address[1]
    lan_urls = get_lan_urls(ACTIVE_PORT)
    print("")
    print("===============================================================")
    print("  Trading Journal Sync Server (Python 3 - Zero Dependencies)")
    print("===============================================================")
    print(f"  Bind Address : {HOST}:{ACTIVE_PORT}")
    print(f"  Local URL    : http://localhost:{ACTIVE_PORT}")
    for i, url in enumerate(lan_urls):
        suffix = "  (share on same network)" if i == 0 else ""
        print(f"  LAN / Wi-Fi  : {url}{suffix}")
    print("  Data File    : ./data.json (auto-created)")
    print(f"  Backups Dir  : data/backups/ ({len(list_backup_files())} snapshots)")
    print("  CORS / PNA   : Enabled (works with LAN, Cloudflare, ngrok)")
    print(f"  Tunnel Tip   : cloudflared tunnel --url http://localhost:{ACTIVE_PORT}")
    print("  Press Ctrl+C to stop.")
    print("===============================================================")
    print("", flush=True)
    if OPEN_BROWSER:
        try:
            webbrowser.open(f"http://localhost:{ACTIVE_PORT}")
        except Exception:
            pass
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        print("\n[OK] Server stopped cleanly. Your data is saved in ./data.json")
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
