"""Load the CSV file into the two databases.

Rows are split in three equal parts, in turn:
  row 1, 4, 7, ...  -> only the SQL database
  row 2, 5, 8, ...  -> only the NoSQL database
  row 3, 6, 9, ...  -> both databases (these are replicated)

    python load_data.py                 # uses data/data.csv
    python load_data.py path/to/file.csv
"""
import csv
import re
import sys

import config
from databases import SqlStore, now, open_nosql


def clean_name(name, used):
    """Column name that works in SQLite and MongoDB (no dots, no leading $)."""
    name = re.sub(r"[.$]", "_", name.strip().lstrip("﻿")) or "column"
    if name.lower().startswith("rec_"):
        name = "csv_" + name
    base, i = name, 2
    while name.lower() in used:
        name = f"{base}_{i}"
        i += 1
    used.add(name.lower())
    return name


def guess_type(values):
    """INTEGER, REAL or TEXT, from the non-empty values of a column."""
    values = [v.strip() for v in values if v.strip() != ""]
    if not values:
        return "TEXT"
    try:
        for v in values:
            if v.lstrip("+-").startswith("0") and len(v.lstrip("+-")) > 1:
                raise ValueError  # keep codes like 00123 as text
            int(v)
        return "INTEGER"
    except ValueError:
        pass
    try:
        for v in values:
            float(v)
        return "REAL"
    except ValueError:
        return "TEXT"


def convert(value, col_type):
    value = "" if value is None else str(value).strip()
    if value == "":
        return None
    if col_type == "INTEGER":
        return int(value)
    if col_type == "REAL":
        return float(value)
    return value


def read_csv(path):
    with open(path, newline="", encoding="utf-8-sig") as f:
        sample = f.read(4096)
        f.seek(0)
        try:
            dialect = csv.Sniffer().sniff(sample, delimiters=",;\t")
        except csv.Error:
            dialect = csv.excel
        reader = csv.reader(f, dialect)
        header = next(reader)
        rows = [r for r in reader if any(c.strip() for c in r)]
    used = set()
    names = [clean_name(h, used) for h in header]
    rows = [(r + [""] * len(names))[:len(names)] for r in rows]
    types = [guess_type([r[i] for r in rows]) for i in range(len(names))]
    return list(zip(names, types)), rows


def load(path=config.CSV_FILE):
    columns, rows = read_csv(path)
    sql, nosql = SqlStore(), open_nosql()
    sql.create(columns)
    nosql.create(columns)

    sql_rows, nosql_rows = [], []
    counts = {"sql_only": 0, "nosql_only": 0, "both": 0}
    stamp = now()
    for i, row in enumerate(rows):
        part = i % 3                      # 0 = SQL only, 1 = NoSQL only, 2 = both
        rec = {"rec_id": i + 1}
        for (name, col_type), value in zip(columns, row):
            rec[name] = convert(value, col_type)
        rec.update(rec_version=1, rec_updated=stamp, rec_shared=1 if part == 2 else 0)
        if part in (0, 2):
            sql_rows.append(rec)
        if part in (1, 2):
            nosql_rows.append(dict(rec))
        counts[["sql_only", "nosql_only", "both"][part]] += 1

    sql.insert_many(sql_rows)
    nosql.insert_many(nosql_rows)
    print(f"Loaded {len(rows)} rows from {path}")
    print(f"  columns: {', '.join(f'{n} ({t})' for n, t in columns)}")
    print(f"  SQL only: {counts['sql_only']}, NoSQL only: {counts['nosql_only']}, both: {counts['both']}")
    print(f"  SQL database: {config.SQLITE_FILE} ({sql.count()} rows)")
    print(f"  NoSQL database: {nosql.label} ({nosql.count()} documents)")
    return counts


if __name__ == "__main__":
    load(sys.argv[1] if len(sys.argv) > 1 else config.CSV_FILE)
