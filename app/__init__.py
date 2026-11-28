"""Flask 发放演练页：节点启动、版本回执与链路判定。"""
from __future__ import annotations

import os

from flask import Flask, flash, redirect, render_template, request, url_for

from .parser import (
    MAX_PODS,
    MAX_POLICIES,
    FormError,
    parse_form,
    parse_policies,
    parse_pods,
)
from .rollout import LINK_LABELS, SIDE_LABELS, policy_view
from .seed import seed_view, view_from_form
from .solver import solve
from .store import DrillError, Store


def create_app(db_path: str | None = None) -> Flask:
    app = Flask(__name__)
    app.config["SECRET_KEY"] = os.environ.get("SECRET_KEY", "netpol-drill-local")
    app.config["MAX_POLICIES"] = MAX_POLICIES
    app.config["MAX_PODS"] = MAX_PODS
    store = Store(db_path)
    store.init()
    app.extensions["store"] = store

    @app.get("/healthz")
    def healthz():
        return {"status": "ok"}

    # ---------- 演练面板 / 录入 / 发布 ----------

    @app.get("/")
    def index():
        snapshot = store.snapshot()
        if snapshot["latest_version"] is None:
            return render_template(
                "setup.html",
                snapshot=snapshot,
                pods=[],
                policies=[],
                note="",
                error=None,
                max_pods=MAX_PODS,
                max_policies=MAX_POLICIES,
            )
        link = None
        source = request.args.get("source")
        destination = request.args.get("destination")
        if source and destination:
            try:
                link = store.evaluate(source, destination)
            except DrillError as exc:
                flash(str(exc), "err")
        return render_template(
            "index.html",
            snapshot=snapshot,
            link=link,
            selected_source=source or "",
            selected_destination=destination or "",
            side_labels=SIDE_LABELS,
            link_labels=LINK_LABELS,
            active="dashboard",
        )

    @app.get("/setup")
    def setup():
        snapshot = store.snapshot()
        if snapshot["latest_version"] is not None:
            flash("首版已发布，Pod 与标签已固定；如需重新录入请重置演练。", "err")
            return redirect(url_for("index"))
        return render_template(
            "setup.html",
            snapshot=snapshot,
            pods=[],
            policies=[],
            note="",
            error=None,
            max_pods=MAX_PODS,
            max_policies=MAX_POLICIES,
        )

    @app.post("/setup")
    def setup_submit():
        snapshot = store.snapshot()
        if snapshot["latest_version"] is not None:
            flash("首版已发布，Pod 与标签已固定；如需重新录入请重置演练。", "err")
            return redirect(url_for("index"))
        pods = _rows_view_from_form(request.form)
        policies = _policies_view_from_form(request.form)
        note = (request.form.get("note") or "").strip()
        try:
            pod_rows = parse_pods(request.form)
            policy_rows, _ = parse_policies(request.form)
            store.start(pod_rows, policy_rows, note)
        except (FormError, DrillError) as exc:
            return (
                render_template(
                    "setup.html",
                    snapshot=snapshot,
                    pods=pods,
                    policies=policies,
                    note=note,
                    error=str(exc),
                    max_pods=MAX_PODS,
                    max_policies=MAX_POLICIES,
                ),
                400,
            )
        flash("首版已发布，并视为已在全部节点生效。演练期间 Pod 与标签固定。", "ok")
        return redirect(url_for("index"))

    @app.get("/policies")
    def policies():
        snapshot = store.snapshot()
        if snapshot["latest_version"] is None:
            return redirect(url_for("index"))
        latest = snapshot["versions"][0]
        return render_template(
            "policies.html",
            snapshot=snapshot,
            rows=[policy_view(p) for p in latest["policies"]],
            note="",
            error=None,
            max_policies=MAX_POLICIES,
            active="policies",
        )

    @app.post("/policies")
    def policies_submit():
        snapshot = store.snapshot()
        if snapshot["latest_version"] is None:
            return redirect(url_for("index"))
        rows = _policies_view_from_form(request.form)
        note = (request.form.get("note") or "").strip()
        try:
            policy_rows, _ = parse_policies(request.form)
            version = store.publish(policy_rows, note)
        except (FormError, DrillError) as exc:
            return (
                render_template(
                    "policies.html",
                    snapshot=snapshot,
                    rows=rows,
                    note=note,
                    error=str(exc),
                    max_policies=MAX_POLICIES,
                    active="policies",
                ),
                400,
            )
        flash(f"已发布 v{version}（整份 {len(policy_rows)} 条策略），等待各节点补录回执。", "ok")
        return redirect(url_for("index"))

    # ---------- 节点与回执 ----------

    @app.post("/nodes/<node>/restart")
    def restart(node: str):
        try:
            result = store.restart(node)
        except DrillError as exc:
            flash(str(exc), "err")
        else:
            flash(
                f"节点 {node} 已重启，启动编号 {result['boot_id']}，生效版本已清空。",
                "ok",
            )
        return redirect(url_for("index"))

    @app.post("/receipts")
    def receipts():
        node = (request.form.get("node") or "").strip()
        raw_boot = (request.form.get("boot_id") or "").strip()
        raw_version = (request.form.get("version") or "").strip()
        try:
            if not raw_boot.isdigit():
                raise DrillError("启动编号必须是非负整数")
            version_text = raw_version[1:] if raw_version.lower().startswith("v") else raw_version
            if not version_text.isdigit():
                raise DrillError("版本必须是非负整数（可写 3 或 v3）")
            outcome = store.record_receipt(
                node, int(raw_boot), int(version_text), source="manual"
            )
        except DrillError as exc:
            flash(str(exc), "err")
        else:
            level = "ok" if outcome["accepted"] else "err"
            flash(
                f"节点 {node} 启动 {raw_boot}、v{version_text}："
                f"{outcome['outcome_label']}（{outcome['reason']}）",
                level,
            )
        return redirect(
            url_for(
                "index",
                source=request.form.get("source") or None,
                destination=request.form.get("destination") or None,
            )
        )

    # ---------- 控制 ----------

    @app.post("/reset")
    def reset():
        store.reset()
        flash("演练已重置为未开始状态，可重新录入 Pod 与首版策略。", "ok")
        return redirect(url_for("index"))

    @app.post("/demo")
    def demo():
        store.reset(seed=True)
        flash("已载入内置演练场景（首版 v1 已在全部节点生效）。", "ok")
        return redirect(url_for("index"))

    # ---------- 旧的等价清理工具（保留可用，/clean 为旧路径别名） ----------

    @app.get("/cleanup")
    @app.get("/clean")
    def cleanup_index():
        return render_template(
            "cleanup.html",
            view=seed_view(),
            result=None,
            error=None,
            max_policies=MAX_POLICIES,
        )

    @app.post("/cleanup")
    @app.post("/clean")
    def cleanup_clean():
        view = view_from_form(request.form)
        try:
            pods, policies, deletable = parse_form(request.form)
            result = solve(pods, policies, deletable)
        except FormError as exc:
            return (
                render_template(
                    "cleanup.html",
                    view=view,
                    result=None,
                    error=str(exc),
                    max_policies=MAX_POLICIES,
                ),
                400,
            )
        return render_template(
            "cleanup.html",
            view=view,
            result=result,
            error=None,
            max_policies=MAX_POLICIES,
        )

    return app


def _rows_view_from_form(form) -> list[dict]:
    indices = sorted(
        {int(k.rsplit("_", 1)[1]) for k in form if k.startswith("pod_name_")}
    )
    return [
        {
            "name": form.get(f"pod_name_{i}") or "",
            "labels_text": form.get(f"pod_labels_{i}") or "",
            "node": form.get(f"pod_node_{i}") or "",
        }
        for i in indices
    ]


def _policies_view_from_form(form) -> list[dict]:
    indices = sorted(
        {int(k.rsplit("_", 1)[1]) for k in form if k.startswith("policy_name_")}
    )
    return [
        {
            "name": form.get(f"policy_name_{i}") or "",
            "selector_text": form.get(f"policy_selector_{i}") or "",
            "ingress": bool(form.get(f"policy_ingress_{i}")),
            "egress": bool(form.get(f"policy_egress_{i}")),
            "ingress_peers_text": form.get(f"policy_ingress_peers_{i}") or "",
            "egress_peers_text": form.get(f"policy_egress_peers_{i}") or "",
            "deletable": bool(form.get(f"policy_deletable_{i}")),
        }
        for i in indices
    ]
