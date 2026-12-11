# Assignment 4: SQL + NoSQL data app with replication

CT80A0000 Data-Intensive Systems, Assignment 4.

A small web application (Python + Flask) that stores the sales data from
`Sales_transactions_2022_2025.csv` in two different databases:

| Role  | Database | Why this type |
|-------|----------|---------------|
| SQL   | **SQLite** (relational, table `records` with typed columns) | fixed schema, typed columns, SQL queries; built into Python |
| NoSQL | **MongoDB** (document database, collection `records`) | schema-free JSON documents, one document per transaction |

If MongoDB is not running, the app falls back to **TinyDB** (a document
database stored in a JSON file), so it always starts.

## Data split

`load_data.py` reads the CSV and splits the rows in turn:

| Row number | Stored in |
|------------|-----------|
| 1, 4, 7, ... | SQL database only |
| 2, 5, 8, ... | NoSQL database only |
| 3, 6, 9, ... | both databases (replicated copies) |

With 18 045 rows this gives 6 015 rows in each group. `Transaction_ID` is not
unique in the CSV (45 duplicates, part of the course's dirty test data), so
the app uses its own key `rec_id` (the row number). Column types
(integer, real, text) are detected from the CSV. Every record also gets
system fields: `rec_id` (same id in both databases), `rec_version`,
`rec_updated` and `rec_shared` (1 = must exist in both databases).

## Features

* **Search** all data (both databases merged), only the SQL database or only
  the NoSQL database; in any column or one chosen column. Each result shows
  where the record is stored (SQL / NoSQL / Both) and warns if the two copies
  differ.
* **Modify data**: edit a record in either database, add a record (SQL, NoSQL
  or both), delete a record, or copy a single-database record to the other
  database. Values are checked against the column type.
* **Replication** of records that are stored in both databases (see below),
  with a replication log, a consistency check and a sync/async switch.

## Replication protocol

Update-anywhere replication with a change log and version numbers
(last writer wins):

1. A shared record can be changed in either database. The change is written
   there first, `rec_version` is increased by 1 and `rec_updated` is set.
2. The change (insert / update / delete) is written to the **replication
   log** (`replication_log` table) with status `pending` and the target database.
3. Pending changes are applied in log order:
   * **synchronous mode**: immediately, in the same request (both copies are
     always equal, but every write needs both databases);
   * **asynchronous mode** (lazy): when "Run replication" is pressed, or every
     `REPLICATION_INTERVAL` seconds. Until then the copies may differ.
4. **Conflict resolution**: a change is applied only if its version is newer
   than the copy in the target database (higher version, or the same version
   with a later timestamp). Otherwise it is marked `skipped` (conflict). So if
   both copies are edited before replication, the newest edit wins in both
   databases and the copies converge.
5. The **consistency check** on the Replication page compares every shared
   record in the two databases and lists differences.

## Files

| File | What it does |
|------|--------------|
| `app.py` | Flask web front end (routes and pages) |
| `service.py` | search, data changes and the replication protocol |
| `databases.py` | access to SQLite, MongoDB and TinyDB |
| `load_data.py` | reads the CSV and loads the 1/3 + 1/3 + 1/3 split |
| `config.py` | settings (file names, MongoDB address, replication mode) |
| `templates/` | HTML pages |
| `data/Sales_transactions_2022_2025.csv` | the data |

## How to run

Requires Python 3.9+ and (recommended) MongoDB Community Server running on
`localhost:27017`.

```
pip install -r requirements.txt
python load_data.py        # load the CSV into both databases (run again to start over)
python app.py              # open http://127.0.0.1:5000
```

Settings can be changed in `config.py` or with environment variables, for
example `NOSQL_BACKEND=tinydb` (no MongoDB needed) or `REPLICATION_MODE=sync`.
