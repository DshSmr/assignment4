"""Access to the two databases.

SqlStore   - SQLite (relational, SQL). One table `records` with typed columns.
MongoStore - MongoDB (NoSQL document database). One collection `records`.
TinyStore  - TinyDB (NoSQL document database in a JSON file), used when
             MongoDB is not running and NOSQL_BACKEND is "auto" or "tinydb".

Every record has the CSV columns plus three system fields:
  rec_id      - record id (the same id in both databases)
  rec_version - version number, +1 on every change (used by replication)
  rec_updated - time of the last change (ISO text, used to break ties)
  rec_shared  - 1 if the record must exist in both databases
"""
import json
import re
import sqlite3
from datetime import datetime, timezone

import config

SYSTEM_FIELDS = ["rec_id", "rec_version", "rec_updated", "rec_shared"]


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def q(name):
    """Quote a column name for SQL."""
    return '"' + name.replace('"', '""') + '"'


def to_text(value):
    return "" if value is None else str(value)


# ---------------------------------------------------------------- SQL

class SqlStore:
    name = "SQL"
    label = "SQLite (SQL)"

    def __init__(self, path=config.SQLITE_FILE):
        self.path = path

    def connect(self):
        conn = sqlite3.connect(self.path)
        conn.row_factory = sqlite3.Row
        return conn

    # --- schema ---
    def create(self, columns):
        """columns: list of (name, type) where type is INTEGER, REAL or TEXT."""
        with self.connect() as conn:
            conn.execute("DROP TABLE IF EXISTS records")
            conn.execute("DROP TABLE IF EXISTS columns")
            conn.execute("DROP TABLE IF EXISTS replication_log")
            col_sql = ", ".join(f"{q(n)} {t}" for n, t in columns)
            conn.execute(
                f"CREATE TABLE records (rec_id INTEGER PRIMARY KEY, {col_sql}, "
                "rec_version INTEGER NOT NULL DEFAULT 1, rec_updated TEXT NOT NULL, "
                "rec_shared INTEGER NOT NULL DEFAULT 0)"
            )
            conn.execute("CREATE TABLE columns (position INTEGER PRIMARY KEY, name TEXT, type TEXT)")
            conn.executemany("INSERT INTO columns VALUES (?, ?, ?)",
                             [(i, n, t) for i, (n, t) in enumerate(columns)])
            conn.execute(
                "CREATE TABLE replication_log ("
                " log_id INTEGER PRIMARY KEY AUTOINCREMENT,"
                " rec_id INTEGER NOT NULL,"
                " operation TEXT NOT NULL,"        # insert / update / delete
                " source TEXT NOT NULL,"           # SQL / NoSQL (where the change was made)
                " target TEXT NOT NULL,"           # database that must receive it
                " payload TEXT,"                   # record as JSON
                " version INTEGER NOT NULL,"
                " changed_at TEXT NOT NULL,"
                " status TEXT NOT NULL DEFAULT 'pending',"  # pending / applied / skipped
                " note TEXT,"
                " applied_at TEXT)"
            )

    def columns(self):
        """List of (name, type) of the CSV columns, or [] if not set up."""
        try:
            with self.connect() as conn:
                return [(r["name"], r["type"]) for r in
                        conn.execute("SELECT name, type FROM columns ORDER BY position")]
        except sqlite3.OperationalError:
            return []

    # --- records ---
    def insert(self, rec):
        names = list(rec.keys())
        with self.connect() as conn:
            conn.execute(
                f"INSERT INTO records ({', '.join(q(n) for n in names)}) "
                f"VALUES ({', '.join('?' for _ in names)})",
                [rec[n] for n in names],
            )

    def insert_many(self, recs):
        if not recs:
            return
        names = list(recs[0].keys())
        with self.connect() as conn:
            conn.executemany(
                f"INSERT INTO records ({', '.join(q(n) for n in names)}) "
                f"VALUES ({', '.join('?' for _ in names)})",
                [[r[n] for n in names] for r in recs],
            )

    def get(self, rec_id):
        with self.connect() as conn:
            row = conn.execute("SELECT * FROM records WHERE rec_id = ?", (rec_id,)).fetchone()
        return dict(row) if row else None

    def get_many(self, ids):
        ids = list(ids)
        out = {}
        with self.connect() as conn:
            for i in range(0, len(ids), 900):
                part = ids[i:i + 900]
                for r in conn.execute(f"SELECT * FROM records WHERE rec_id IN ({','.join('?' * len(part))})", part):
                    out[r["rec_id"]] = dict(r)
        return out

    def ids(self):
        with self.connect() as conn:
            return {r[0] for r in conn.execute("SELECT rec_id FROM records")}

    def shared(self):
        with self.connect() as conn:
            return {r["rec_id"]: dict(r) for r in conn.execute("SELECT * FROM records WHERE rec_shared = 1")}

    def replace(self, rec):
        """Overwrite a record (all fields) - used for edits and replication."""
        names = [n for n in rec if n != "rec_id"]
        with self.connect() as conn:
            conn.execute(
                f"UPDATE records SET {', '.join(q(n) + ' = ?' for n in names)} WHERE rec_id = ?",
                [rec[n] for n in names] + [rec["rec_id"]],
            )

    def delete(self, rec_id):
        with self.connect() as conn:
            conn.execute("DELETE FROM records WHERE rec_id = ?", (rec_id,))

    def search(self, text="", field=""):
        """Case-insensitive 'contains' search in one column or in all columns."""
        cols = [n for n, _ in self.columns()]
        sql, params = "SELECT * FROM records", []
        if text:
            fields = [field] if field in cols + ["rec_id"] else cols + ["rec_id"]
            sql += " WHERE " + " OR ".join(f"CAST({q(f)} AS TEXT) LIKE ?" for f in fields)
            params = [f"%{text}%"] * len(fields)
        sql += " ORDER BY rec_id"
        with self.connect() as conn:
            return [dict(r) for r in conn.execute(sql, params)]

    def next_id(self, other_max=0):
        with self.connect() as conn:
            m = conn.execute("SELECT MAX(rec_id) FROM records").fetchone()[0] or 0
        return max(m, other_max) + 1

    def count(self):
        with self.connect() as conn:
            return conn.execute("SELECT COUNT(*) FROM records").fetchone()[0]

    # --- replication log (kept in SQLite) ---
    def log_change(self, rec_id, operation, source, target, payload, version, changed_at):
        with self.connect() as conn:
            cur = conn.execute(
                "INSERT INTO replication_log (rec_id, operation, source, target, payload, version, changed_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (rec_id, operation, source, target,
                 json.dumps(payload) if payload is not None else None, version, changed_at),
            )
            return cur.lastrowid

    def pending_log(self, log_id=None):
        sql = "SELECT * FROM replication_log WHERE status = 'pending'"
        params = []
        if log_id is not None:
            sql += " AND log_id = ?"
            params.append(log_id)
        with self.connect() as conn:
            return [dict(r) for r in conn.execute(sql + " ORDER BY log_id", params)]

    def finish_log(self, log_id, status, note):
        with self.connect() as conn:
            conn.execute("UPDATE replication_log SET status = ?, note = ?, applied_at = ? WHERE log_id = ?",
                         (status, note, now(), log_id))

    def recent_log(self, limit=50):
        with self.connect() as conn:
            return [dict(r) for r in conn.execute(
                "SELECT * FROM replication_log ORDER BY log_id DESC LIMIT ?", (limit,))]


# ---------------------------------------------------------------- NoSQL

def _matches(doc, text, fields):
    text = text.lower()
    return any(text in to_text(doc.get(f)).lower() for f in fields)


class MongoStore:
    name = "NoSQL"
    label = "MongoDB (NoSQL)"

    def __init__(self, uri=config.MONGO_URI, db=config.MONGO_DB):
        from pymongo import MongoClient
        self.client = MongoClient(uri, serverSelectionTimeoutMS=1500)
        self.client.admin.command("ping")          # fails fast if MongoDB is not running
        self.col = self.client[db]["records"]

    def create(self, columns):
        self.col.drop()

    @staticmethod
    def _out(doc):
        if doc is None:
            return None
        doc = dict(doc)
        doc["rec_id"] = doc.pop("_id")
        return doc

    @staticmethod
    def _in(rec):
        doc = dict(rec)
        doc["_id"] = doc.pop("rec_id")
        return doc

    def insert(self, rec):
        self.col.insert_one(self._in(rec))

    def insert_many(self, recs):
        if recs:
            self.col.insert_many([self._in(r) for r in recs])

    def get(self, rec_id):
        return self._out(self.col.find_one({"_id": rec_id}))

    def get_many(self, ids):
        return {d["_id"]: self._out(d) for d in self.col.find({"_id": {"$in": list(ids)}})}

    def ids(self):
        return {d["_id"] for d in self.col.find({}, {"_id": 1})}

    def shared(self):
        return {d["_id"]: self._out(d) for d in self.col.find({"rec_shared": 1})}

    def replace(self, rec):
        self.col.replace_one({"_id": rec["rec_id"]}, self._in(rec))

    def delete(self, rec_id):
        self.col.delete_one({"_id": rec_id})

    def search(self, text="", field="", columns=()):
        query = {}
        if text:
            fields = [field] if field in list(columns) + ["rec_id"] else list(columns) + ["rec_id"]
            pattern = re.escape(text)
            # compare the text form of every field, so numbers can be searched too
            query = {"$or": [{"$expr": {"$regexMatch": {
                "input": {"$toString": "$" + ("_id" if f == "rec_id" else f)},
                "regex": pattern, "options": "i"}}} for f in fields]}
        return [self._out(d) for d in self.col.find(query).sort("_id", 1)]

    def max_id(self):
        d = self.col.find_one(sort=[("_id", -1)])
        return d["_id"] if d else 0

    def count(self):
        return self.col.count_documents({})


class TinyStore:
    name = "NoSQL"
    label = "TinyDB (NoSQL, JSON file)"

    def __init__(self, path=config.TINYDB_FILE):
        from tinydb import TinyDB
        self.db = TinyDB(path, indent=1, ensure_ascii=False)
        self.table = self.db.table("records")

    def create(self, columns):
        self.db.drop_table("records")
        self.table = self.db.table("records")

    def _out(self, doc):
        if doc is None:
            return None
        d = dict(doc)
        d["rec_id"] = doc.doc_id
        return d

    def insert(self, rec):
        from tinydb.table import Document
        d = dict(rec)
        rid = d.pop("rec_id")
        self.table.insert(Document(d, doc_id=rid))

    def insert_many(self, recs):
        from tinydb.table import Document
        docs = []
        for r in recs:
            d = dict(r)
            rid = d.pop("rec_id")
            docs.append(Document(d, doc_id=rid))
        if docs:
            self.table.insert_multiple(docs)

    def get(self, rec_id):
        return self._out(self.table.get(doc_id=rec_id))

    def get_many(self, ids):
        ids = set(ids)
        return {d.doc_id: self._out(d) for d in self.table.all() if d.doc_id in ids}

    def ids(self):
        return {d.doc_id for d in self.table.all()}

    def shared(self):
        return {d.doc_id: self._out(d) for d in self.table.all() if d.get("rec_shared")}

    def replace(self, rec):
        from tinydb.table import Document
        d = dict(rec)
        rid = d.pop("rec_id")
        self.table.upsert(Document(d, doc_id=rid))

    def delete(self, rec_id):
        if self.table.contains(doc_id=rec_id):
            self.table.remove(doc_ids=[rec_id])

    def search(self, text="", field="", columns=()):
        docs = [self._out(d) for d in self.table.all()]
        if text:
            fields = [field] if field in list(columns) + ["rec_id"] else list(columns) + ["rec_id"]
            docs = [d for d in docs if _matches(d, text, fields)]
        return sorted(docs, key=lambda d: d["rec_id"])

    def max_id(self):
        return max((d.doc_id for d in self.table.all()), default=0)

    def count(self):
        return len(self.table)


def open_nosql(backend=config.NOSQL_BACKEND):
    if backend in ("mongo", "auto"):
        try:
            return MongoStore()
        except Exception as e:  # MongoDB not installed / not running
            if backend == "mongo":
                raise
            print(f"MongoDB is not available ({e.__class__.__name__}), using TinyDB instead.")
    return TinyStore()
