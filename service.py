"""Search, data changes and the replication protocol.

Replication protocol (update-anywhere, log based, last-writer-wins):

1. A record in "both" databases can be changed in either database.
2. The change is written to that database first and its version number is
   increased by 1 (rec_version) and the time is saved (rec_updated).
3. The change is written to the replication log (table replication_log in
   SQLite) with status "pending" and the database that must receive it.
4. Replication applies the pending log entries in order:
     - synchronous mode: right after the change, in the same request
     - asynchronous mode: when the user presses "Run replication"
       (or every REPLICATION_INTERVAL seconds, if set)
5. Before applying, the version in the target database is compared with the
   version in the log entry. The change is applied only if it is newer
   (higher version, or same version with a later time). Otherwise the entry
   is "skipped" as a conflict: the newer copy wins (last writer wins).
   This way both copies always end up the same, whatever the order.
"""
import json
import threading
import time

import config
from databases import SqlStore, now, open_nosql, to_text
from load_data import convert


class DataService:
    def __init__(self):
        self.sql = SqlStore()
        self.nosql = open_nosql()
        self.mode = config.REPLICATION_MODE
        self.lock = threading.Lock()

    # ---------- helpers ----------
    def stores(self):
        return {"SQL": self.sql, "NoSQL": self.nosql}

    def store(self, name):
        return self.stores()[name]

    def other(self, name):
        return "NoSQL" if name == "SQL" else "SQL"

    def columns(self):
        return self.sql.columns()

    def parse(self, form):
        """Turn form text into typed values. Raises ValueError with a message."""
        values = {}
        for name, col_type in self.columns():
            raw = form.get(name, "")
            try:
                values[name] = convert(raw, col_type)
            except ValueError:
                raise ValueError(f"'{raw}' is not a valid {col_type.lower()} for column {name}")
        return values

    # ---------- search ----------
    def search(self, scope="all", text="", field="", limit=200):
        """Rows for the result table. scope: all / sql / nosql.
        Returns (rows, number_found); at most `limit` rows are returned."""
        cols = [n for n, _ in self.columns()]
        sql_rows = {r["rec_id"]: r for r in self.sql.search(text, field)} if scope in ("all", "sql") else {}
        nosql_rows = ({r["rec_id"]: r for r in self.nosql.search(text, field, cols)}
                      if scope in ("all", "nosql") else {})
        found = sorted(set(sql_rows) | set(nosql_rows))
        shown = found[:limit]
        if scope == "all":
            # where does each record exist? (look up the other copy even if it did not match)
            sql_rows.update(self.sql.get_many([i for i in shown if i not in sql_rows]))
            nosql_rows.update(self.nosql.get_many([i for i in shown if i not in nosql_rows]))
        results = []
        for rid in shown:
            s, n = sql_rows.get(rid), nosql_rows.get(rid)
            row = dict(s or n)
            row["source"] = "SQL" if scope == "sql" else "NoSQL" if scope == "nosql" else (
                "Both" if s and n else "SQL" if s else "NoSQL")
            row["in_sync"] = not (s and n) or self.same(s, n)
            results.append(row)
        return results, len(found)

    def same(self, a, b):
        cols = [n for n, _ in self.columns()] + ["rec_version"]
        return all(to_text(a.get(c)) == to_text(b.get(c)) for c in cols)

    def get_copies(self, rec_id):
        return {"SQL": self.sql.get(rec_id), "NoSQL": self.nosql.get(rec_id)}

    def counts(self):
        sql_ids, nosql_ids = self.sql.ids(), self.nosql.ids()
        return {"sql": len(sql_ids), "nosql": len(nosql_ids), "both": len(sql_ids & nosql_ids),
                "sql_only": len(sql_ids - nosql_ids), "nosql_only": len(nosql_ids - sql_ids),
                "total": len(sql_ids | nosql_ids)}

    # ---------- changes ----------
    def add(self, values, target):
        """target: SQL, NoSQL or both."""
        with self.lock:
            rec_id = self.sql.next_id(self.nosql.max_id())
            rec = {"rec_id": rec_id, **values, "rec_version": 1, "rec_updated": now(),
                   "rec_shared": 1 if target == "both" else 0}
            first = "SQL" if target == "both" else target
            self.store(first).insert(rec)
            log_id = None
            if target == "both":
                log_id = self._log(rec, "insert", first)
        self._after_change(log_id)
        return rec_id

    def update(self, rec_id, db_name, values):
        with self.lock:
            store = self.store(db_name)
            rec = store.get(rec_id)
            if rec is None:
                raise ValueError(f"Record {rec_id} does not exist in the {db_name} database")
            rec.update(values)
            rec["rec_version"] = rec["rec_version"] + 1
            rec["rec_updated"] = now()
            store.replace(rec)
            log_id = self._log(rec, "update", db_name) if rec["rec_shared"] else None
        self._after_change(log_id)
        return rec

    def delete(self, rec_id, db_name):
        with self.lock:
            store = self.store(db_name)
            rec = store.get(rec_id)
            if rec is None:
                raise ValueError(f"Record {rec_id} does not exist in the {db_name} database")
            store.delete(rec_id)
            log_id = None
            if rec["rec_shared"]:
                rec["rec_version"] += 1
                rec["rec_updated"] = now()
                log_id = self._log(rec, "delete", db_name)
        self._after_change(log_id)

    def share(self, rec_id, db_name):
        """Copy a single-database record to the other database (make it 'both')."""
        with self.lock:
            store = self.store(db_name)
            rec = store.get(rec_id)
            if rec is None:
                raise ValueError(f"Record {rec_id} does not exist in the {db_name} database")
            rec["rec_shared"] = 1
            rec["rec_version"] += 1
            rec["rec_updated"] = now()
            store.replace(rec)
            log_id = self._log(rec, "insert", db_name)
        self._after_change(log_id)

    def _log(self, rec, operation, source):
        return self.sql.log_change(rec["rec_id"], operation, source, self.other(source),
                                   rec, rec["rec_version"], rec["rec_updated"])

    def _after_change(self, log_id):
        if log_id is not None and self.mode == "sync":
            self.replicate(log_id)

    # ---------- replication ----------
    def replicate(self, log_id=None):
        """Apply pending log entries. Returns list of (entry, status, note)."""
        done = []
        with self.lock:
            for entry in self.sql.pending_log(log_id):
                status, note = self._apply(entry)
                self.sql.finish_log(entry["log_id"], status, note)
                done.append((entry, status, note))
        return done

    def _apply(self, entry):
        target = self.store(entry["target"])
        incoming = json.loads(entry["payload"])
        current = target.get(entry["rec_id"])
        newer = current is None or (entry["version"], entry["changed_at"]) > (
            current["rec_version"], current["rec_updated"])

        if entry["operation"] == "delete":
            if current is None:
                return "applied", "already deleted"
            if not newer:
                return "skipped", f"conflict: {entry['target']} has newer version {current['rec_version']}"
            target.delete(entry["rec_id"])
            return "applied", "deleted"

        if not newer:
            return "skipped", f"conflict: {entry['target']} already has version {current['rec_version']}"
        if current is None:
            if entry["operation"] == "update":
                return "skipped", "record was deleted in the target database"
            target.insert(incoming)
            return "applied", f"inserted version {entry['version']}"
        target.replace(incoming)
        return "applied", f"updated to version {entry['version']}"

    def check_consistency(self):
        """Compare the copies of every shared record. Returns (count, problems)."""
        cols = [n for n, _ in self.columns()]
        sql_shared, nosql_shared = self.sql.shared(), self.nosql.shared()
        ids = set(sql_shared) | set(nosql_shared)
        sql_all = {**self.sql.get_many(ids - set(sql_shared)), **sql_shared}
        nosql_all = {**self.nosql.get_many(ids - set(nosql_shared)), **nosql_shared}
        problems = []
        for rid in sorted(ids):
            s, n = sql_all.get(rid), nosql_all.get(rid)
            if s is None or n is None:
                problems.append((rid, f"missing in {'SQL' if s is None else 'NoSQL'}"))
            elif not self.same(s, n):
                diff = [c for c in cols + ["rec_version"] if to_text(s.get(c)) != to_text(n.get(c))]
                problems.append((rid, "different values: " + ", ".join(diff)))
        return len(ids), problems

    def start_background(self, interval):
        def loop():
            while True:
                time.sleep(interval)
                if self.mode == "async":
                    self.replicate()
        threading.Thread(target=loop, daemon=True).start()

