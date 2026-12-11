"""Settings for the Assignment 4 app. Change them here or with environment variables."""
import os

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# CSV file that is loaded into the databases
CSV_FILE = os.environ.get("CSV_FILE", os.path.join(BASE_DIR, "data", "Sales_transactions_2022_2025.csv"))

# SQL database (SQLite, built into Python)
SQLITE_FILE = os.environ.get("SQLITE_FILE", os.path.join(BASE_DIR, "sql_database.db"))

# NoSQL database: "mongo", "tinydb" or "auto" (MongoDB if it runs, otherwise TinyDB)
NOSQL_BACKEND = os.environ.get("NOSQL_BACKEND", "auto")
MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = os.environ.get("MONGO_DB", "assignment4")
TINYDB_FILE = os.environ.get("TINYDB_FILE", os.path.join(BASE_DIR, "nosql_database.json"))

# Replication: "sync" = change is copied to the other database right away,
# "async" = change waits in the replication log until replication runs.
REPLICATION_MODE = os.environ.get("REPLICATION_MODE", "async")
# Seconds between automatic replication runs in async mode (0 = only the button)
REPLICATION_INTERVAL = int(os.environ.get("REPLICATION_INTERVAL", "0"))

# How many columns the search table shows by default (tick "all columns" to see every column)
SEARCH_COLUMNS = int(os.environ.get("SEARCH_COLUMNS", "10"))
