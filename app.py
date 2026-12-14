"""Lightweight Flask server exposing the streaming results to the dashboard."""
import sqlite3

from flask import Flask, jsonify, send_from_directory

from config import DB_PATH

app = Flask(__name__, static_folder="static")


def query(sql: str, params: tuple = ()) -> list[dict]:
    try:
        with sqlite3.connect(DB_PATH, timeout=5) as conn:
            conn.row_factory = sqlite3.Row
            return [dict(r) for r in conn.execute(sql, params)]
    except sqlite3.OperationalError:  # DB/table not created yet (Spark not started)
        return []


@app.route("/")
def index():
    return send_from_directory("static", "index.html")


@app.route("/api/metrics")
def metrics():
    latest = query("SELECT MAX(window_start) AS ws FROM category_metrics")
    window_start = latest[0]["ws"] if latest else None
    if window_start is None:
        return jsonify({"window": None, "categories": [], "history": []})

    categories = query(
        """SELECT category, total_orders, total_revenue, window_end
           FROM category_metrics WHERE window_start = ? ORDER BY total_revenue DESC""",
        (window_start,),
    )
    history = query(
        """SELECT window_start, SUM(total_orders) AS orders, ROUND(SUM(total_revenue), 2) AS revenue
           FROM category_metrics GROUP BY window_start
           ORDER BY window_start DESC LIMIT 20"""
    )
    return jsonify({
        "window": {"start": window_start, "end": categories[0]["window_end"]},
        "categories": categories,
        "history": list(reversed(history)),
    })


if __name__ == "__main__":
    app.run(port=5000, debug=False)
