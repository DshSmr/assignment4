"""Web front end (Flask) for the SQL + NoSQL app.

    python app.py         then open http://127.0.0.1:5000
"""
import os

from flask import Flask, flash, redirect, render_template, request, url_for

import config
from load_data import load
from service import DataService

app = Flask(__name__)
app.secret_key = "assignment4-demo"

if not os.path.exists(config.SQLITE_FILE):
    print("Databases are empty, loading the CSV file first...")
    load()

svc = DataService()
if config.REPLICATION_INTERVAL > 0:
    svc.start_background(config.REPLICATION_INTERVAL)


@app.context_processor
def common():
    return {"columns": svc.columns(), "nosql_label": svc.nosql.label,
            "mode": svc.mode, "pending": len(svc.sql.pending_log())}


@app.route("/")
def search():
    scope = request.args.get("scope", "all")
    text = request.args.get("q", "").strip()
    field = request.args.get("field", "")
    all_cols = request.args.get("allcols") == "1"
    rows, found = svc.search(scope, text, field)
    cols = svc.columns() if all_cols else svc.columns()[:config.SEARCH_COLUMNS]
    return render_template("search.html", rows=rows, found=found, scope=scope, q=text, field=field,
                           counts=svc.counts(), shown_cols=cols, all_cols=all_cols)


@app.route("/record/<int:rec_id>")
def record(rec_id):
    copies = svc.get_copies(rec_id)
    if not any(copies.values()):
        flash(f"Record {rec_id} does not exist in either database.", "error")
        return redirect(url_for("search"))
    return render_template("record.html", rec_id=rec_id, copies=copies,
                           in_sync=all(copies.values()) and svc.same(copies["SQL"], copies["NoSQL"]))


@app.route("/record/<int:rec_id>/<db>/edit", methods=["POST"])
def edit(rec_id, db):
    try:
        rec = svc.update(rec_id, db, svc.parse(request.form))
        msg = f"Record {rec_id} saved in the {db} database (version {rec['rec_version']})."
        if rec["rec_shared"]:
            msg += (" Replicated to the other database." if svc.mode == "sync"
                    else " Change waits in the replication log.")
        flash(msg, "ok")
    except ValueError as e:
        flash(str(e), "error")
    return redirect(url_for("record", rec_id=rec_id))


@app.route("/record/<int:rec_id>/<db>/delete", methods=["POST"])
def delete(rec_id, db):
    try:
        svc.delete(rec_id, db)
        flash(f"Record {rec_id} deleted from the {db} database.", "ok")
    except ValueError as e:
        flash(str(e), "error")
    if any(svc.get_copies(rec_id).values()):
        return redirect(url_for("record", rec_id=rec_id))
    return redirect(url_for("search"))


@app.route("/record/<int:rec_id>/<db>/share", methods=["POST"])
def share(rec_id, db):
    try:
        svc.share(rec_id, db)
        flash(f"Record {rec_id} is now stored in both databases.", "ok")
    except ValueError as e:
        flash(str(e), "error")
    return redirect(url_for("record", rec_id=rec_id))


@app.route("/add", methods=["GET", "POST"])
def add():
    if request.method == "POST":
        try:
            rec_id = svc.add(svc.parse(request.form), request.form.get("target", "SQL"))
            flash(f"Record {rec_id} added.", "ok")
            return redirect(url_for("record", rec_id=rec_id))
        except ValueError as e:
            flash(str(e), "error")
    return render_template("add.html", values=request.form)


@app.route("/replication")
def replication():
    total, problems = svc.check_consistency()
    return render_template("replication.html", log=svc.sql.recent_log(),
                           shared=total, problems=problems)


@app.route("/replication/run", methods=["POST"])
def run_replication():
    done = svc.replicate()
    applied = sum(1 for _, s, _ in done if s == "applied")
    skipped = len(done) - applied
    flash(f"Replication run: {applied} change(s) applied, {skipped} skipped as conflict.", "ok")
    return redirect(request.form.get("next") or url_for("replication"))


@app.route("/replication/mode", methods=["POST"])
def set_mode():
    svc.mode = "sync" if request.form.get("mode") == "sync" else "async"
    if svc.mode == "sync":
        svc.replicate()
    flash(f"Replication mode: {'synchronous' if svc.mode == 'sync' else 'asynchronous'}.", "ok")
    return redirect(url_for("replication"))


@app.route("/reset", methods=["POST"])
def reset():
    load()
    flash("Databases reloaded from the CSV file.", "ok")
    return redirect(url_for("search"))


if __name__ == "__main__":
    app.run(debug=False, port=5000)
