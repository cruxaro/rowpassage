from flask import Flask, abort, jsonify, render_template, request
from werkzeug.exceptions import SecurityError

from .plans import load_plan, read_json

REPORTS = ("dry-run", "apply", "verify", "capture", "preview", "sync", "error")


def build_app(workspace, hosts=("127.0.0.1",)):
    app = Flask(__name__)
    app.config["TRUSTED_HOSTS"] = list(hosts)

    @app.after_request
    def secure(response):
        response.headers["Cache-Control"] = "no-store"
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["Referrer-Policy"] = "no-referrer"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["Content-Security-Policy"] = (
            "default-src 'none'; style-src 'self'; img-src 'self'; base-uri 'none'; frame-ancestors 'none'"
        )
        return response

    @app.errorhandler(SecurityError)
    def reject_host(_):
        return app.response_class("Invalid host.\n", status=400, mimetype="text/plain")

    @app.get("/")
    def index():
        plan = load_plan(workspace)
        artifacts = [kind for kind in REPORTS if (workspace / f"{kind}.json").is_file()]
        return render_template("plan.html", title="Migration plan", plan=plan, artifacts=artifacts)

    @app.get("/plan.json")
    def raw_plan():
        return jsonify(load_plan(workspace))

    @app.get("/report/<kind>")
    def report(kind):
        if kind not in REPORTS or not (workspace / f"{kind}.json").is_file():
            abort(404)
        data = read_json(workspace / f"{kind}.json")
        if request.args.get("format") == "json":
            return jsonify(data)
        return render_template(
            "report.html",
            title=f"{kind.replace('-', ' ').capitalize()} report",
            kind=kind,
            report=data,
        )

    return app
