"""演练进度持久化：版本、节点启动编号、回执与链路判定。

所有写操作使用 ``BEGIN IMMEDIATE`` 事务，配合 SQLite 的 WAL：
- 同一场演练的多个浏览器窗口 / gunicorn 进程共享同一份进度；
- 不同节点的并发回执各自串行提交，互不覆盖；
- 回执在事务内重新读取节点当前启动编号，旧启动的回执即使与重启交错
  也只能被拒绝，不会把已清空的生效版本写回去。
"""
from __future__ import annotations

import json
import os
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Dict, Optional, Sequence, Tuple

from .rollout import (
    LINK_LABELS,
    RECEIPT_APPLIED,
    RECEIPT_LABELS,
    RECEIPT_REGRESSION,
    RECEIPT_STALE_BOOT,
    RECEIPT_UNCHANGED,
    RECEIPT_UNKNOWN_VERSION,
    LinkResult,
    NodeState,
    PodSpec,
    evaluate_link,
    policies_from_json,
    policies_to_json,
    policy_view,
)
from .solver import Labels, Policy

DEFAULT_DB = os.environ.get(
    "DRILL_DB",
    os.path.join(
        os.environ.get("DATA_DIR", os.path.join(os.path.dirname(__file__), "..", "data")),
        "drill.sqlite3",
    ),
)

SEED_VERSION_NOTE = "首版基线：只允许 web 访问 api，api 访问 db"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _seed_policies() -> List[Policy]:
    return [
        Policy(
            name="allow-web-to-api",
            pod_selector=[("app", "api")],
            ingress=True,
            egress=False,
            ingress_peers=[[("app", "web")]],
        ),
        Policy(
            name="allow-api-to-db",
            pod_selector=[("app", "db")],
            ingress=True,
            egress=False,
            ingress_peers=[[("app", "api")]],
        ),
        Policy(
            name="default-allow-egress",
            pod_selector=[],
            ingress=False,
            egress=True,
            egress_peers=[[]],
        ),
    ]


SEED_PODS: List[Tuple[str, Labels, str]] = [
    ("web1", {"app": "web", "tier": "frontend"}, "node-a"),
    ("web2", {"app": "web", "tier": "frontend"}, "node-a"),
    ("api1", {"app": "api", "tier": "backend"}, "node-b"),
    ("db1", {"app": "db", "tier": "backend"}, "node-c"),
]


class DrillError(ValueError):
    """演练操作被拒绝（输入不合法或状态不允许）。"""


class Store:
    def __init__(self, path: Optional[str] = None):
        self.path = path or DEFAULT_DB

    # ---------- 连接与事务 ----------

    def _open(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=15, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA busy_timeout=15000")
        return conn

    @contextmanager
    def _read(self):
        """一致性读快照：多条 SELECT 看到同一时刻的数据。"""
        conn = self._open()
        try:
            conn.execute("BEGIN")
            try:
                yield conn
            finally:
                if conn.in_transaction:
                    conn.execute("COMMIT")
        finally:
            conn.close()

    @contextmanager
    def _write(self):
        conn = self._open()
        try:
            conn.execute("BEGIN IMMEDIATE")
            try:
                yield conn
            except Exception:
                conn.execute("ROLLBACK")
                raise
            else:
                conn.execute("COMMIT")
        finally:
            conn.close()

    def init(self) -> None:
        parent = os.path.dirname(os.path.abspath(self.path))
        os.makedirs(parent, exist_ok=True)
        # WAL 是持久设置：读不被写阻塞，多进程读写同一份进度。
        bootstrap = self._open()
        try:
            bootstrap.execute("PRAGMA journal_mode=WAL")
        finally:
            bootstrap.close()
        # 建表与首版播种放在同一个 BEGIN IMMEDIATE 里，多个 gunicorn worker
        # 同时启动时也只会播种一次。
        with self._write() as conn:
            for statement in (
                """
                CREATE TABLE IF NOT EXISTS drill (
                    id INTEGER PRIMARY KEY CHECK (id = 1),
                    name TEXT NOT NULL,
                    frozen INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL
                )
                """,
                """
                CREATE TABLE IF NOT EXISTS pods (
                    name TEXT PRIMARY KEY,
                    labels TEXT NOT NULL,
                    node TEXT NOT NULL
                )
                """,
                """
                CREATE TABLE IF NOT EXISTS nodes (
                    name TEXT PRIMARY KEY,
                    boot_id INTEGER NOT NULL,
                    effective_version INTEGER,
                    updated_at TEXT NOT NULL
                )
                """,
                """
                CREATE TABLE IF NOT EXISTS boots (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    node TEXT NOT NULL,
                    boot_id INTEGER NOT NULL,
                    started_at TEXT NOT NULL,
                    UNIQUE (node, boot_id)
                )
                """,
                """
                CREATE TABLE IF NOT EXISTS versions (
                    version INTEGER PRIMARY KEY,
                    policies TEXT NOT NULL,
                    note TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL
                )
                """,
                """
                CREATE TABLE IF NOT EXISTS receipts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    node TEXT NOT NULL,
                    boot_id INTEGER NOT NULL,
                    version INTEGER NOT NULL,
                    outcome TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    source TEXT NOT NULL DEFAULT 'manual',
                    reported_at TEXT NOT NULL
                )
                """,
            ):
                conn.execute(statement)
            if conn.execute("SELECT 1 FROM drill WHERE id = 1").fetchone() is None:
                conn.execute(
                    "INSERT INTO drill (id, name, frozen, created_at) VALUES (1, ?, 0, ?)",
                    ("单命名空间发放演练", _now()),
                )

    def reset(self, seed: bool = False) -> None:
        """清空演练。``seed=True`` 时载入内置场景（含首版策略）。"""
        with self._write() as conn:
            self._clear(conn)
            conn.execute(
                "INSERT INTO drill (id, name, frozen, created_at) VALUES (1, ?, 0, ?)",
                ("单命名空间发放演练", _now()),
            )
            if seed:
                self._load_seed(conn)

    @staticmethod
    def _clear(conn) -> None:
        for table in ("receipts", "boots", "versions", "nodes", "pods", "drill"):
            conn.execute(f"DELETE FROM {table}")

    def _load_seed(self, conn) -> None:
        for name, labels, node in SEED_PODS:
            conn.execute(
                "INSERT INTO pods (name, labels, node) VALUES (?, ?, ?)",
                (name, json.dumps(labels, ensure_ascii=False), node),
            )
        for node in {node for _, _, node in SEED_PODS}:
            self._ensure_node(conn, node)
        self._publish(conn, _seed_policies(), SEED_VERSION_NOTE)

    def start(
        self,
        rows: Sequence[Tuple[str, Labels, str]],
        policies: Sequence[Policy],
        note: str = "",
    ) -> int:
        """录入 Pod/节点后发布首版：整份策略成为 v1 并在所有节点生效。"""
        with self._write() as conn:
            if conn.execute("SELECT MAX(version) AS v FROM versions").fetchone()["v"]:
                raise DrillError("首版已发布，Pod 与标签已固定；如需重新录入请先重置演练")
            self._save_pods(conn, rows)
            version = self._publish(conn, policies, note)
            return version

    def setup_pods(self, rows: Sequence[Tuple[str, Labels, str]]) -> None:
        """录入 Pod 名称、标签、所在节点；首版发布后冻结，不再允许修改。"""
        with self._write() as conn:
            drill = conn.execute("SELECT * FROM drill WHERE id = 1").fetchone()
            if drill["frozen"]:
                raise DrillError("演练已开始（首版已发布），Pod 与标签已固定")
            self._save_pods(conn, rows)

    def _save_pods(self, conn, rows: Sequence[Tuple[str, Labels, str]]) -> None:
        if not rows:
            raise DrillError("至少需要录入 1 个 Pod")
        nodes = []
        conn.execute("DELETE FROM pods")
        seen = set()
        for name, labels, node in rows:
            if name in seen:
                raise DrillError(f"Pod 名称 “{name}” 重复")
            seen.add(name)
            if not node:
                raise DrillError(f"Pod “{name}” 必须填写所在节点")
            conn.execute(
                "INSERT INTO pods (name, labels, node) VALUES (?, ?, ?)",
                (name, json.dumps(labels, ensure_ascii=False), node),
            )
            if node not in nodes:
                nodes.append(node)
        existing = {row["name"] for row in conn.execute("SELECT name FROM nodes")}
        for node in nodes:
            self._ensure_node(conn, node)
        for node in existing - set(nodes):
            conn.execute("DELETE FROM nodes WHERE name = ?", (node,))
            conn.execute("DELETE FROM boots WHERE node = ?", (node,))
            conn.execute("DELETE FROM receipts WHERE node = ?", (node,))

    # ---------- 内部辅助 ----------

    @staticmethod
    def _ensure_node(conn, node: str) -> None:
        row = conn.execute("SELECT 1 FROM nodes WHERE name = ?", (node,)).fetchone()
        if row is not None:
            return
        # 新节点从首版起算：首版视为已在各节点生效
        first = conn.execute("SELECT MIN(version) AS v FROM versions").fetchone()["v"]
        conn.execute(
            "INSERT INTO nodes (name, boot_id, effective_version, updated_at) "
            "VALUES (?, 1, ?, ?)",
            (node, first, _now()),
        )
        conn.execute(
            "INSERT OR IGNORE INTO boots (node, boot_id, started_at) VALUES (?, 1, ?)",
            (node, _now()),
        )

    # ---------- 读取 ----------

    def snapshot(self) -> dict:
        """一次读取得到渲染所需的完整状态（同一时刻的节点版本）。"""
        with self._read() as conn:
            drill = conn.execute("SELECT * FROM drill WHERE id = 1").fetchone()
            return self._snapshot(conn, drill)

    def _snapshot(self, conn, drill: Optional[sqlite3.Row]) -> dict:
        pods = [
            {
                "name": row["name"],
                "labels": json.loads(row["labels"]),
                "labels_text": ", ".join(
                    f"{k}={v}" for k, v in json.loads(row["labels"]).items()
                ),
                "node": row["node"],
            }
            for row in conn.execute("SELECT * FROM pods ORDER BY name")
        ]
        nodes = [
            {
                "name": row["name"],
                "boot_id": row["boot_id"],
                "effective_version": row["effective_version"],
                "updated_at": row["updated_at"],
                "restarts": conn.execute(
                    "SELECT COUNT(*) AS c FROM boots WHERE node = ?", (row["name"],)
                ).fetchone()["c"]
                - 1,
                "latest_receipt": (
                    dict(conn.execute(
                        "SELECT * FROM receipts WHERE node = ? ORDER BY id DESC LIMIT 1",
                        (row["name"],),
                    ).fetchone() or {})
                    or None
                ),
            }
            for row in conn.execute("SELECT * FROM nodes ORDER BY name")
        ]
        versions = [
            {
                "version": row["version"],
                "note": row["note"],
                "created_at": row["created_at"],
                "policies": policies_from_json(json.loads(row["policies"])),
            }
            for row in conn.execute("SELECT * FROM versions ORDER BY version DESC")
        ]
        for version in versions:
            version["policy_rows"] = [policy_view(p) for p in version["policies"]]
        receipts = [
            dict(row)
            for row in conn.execute(
                "SELECT * FROM receipts ORDER BY id DESC LIMIT 50"
            )
        ]
        for receipt in receipts:
            receipt["outcome_label"] = RECEIPT_LABELS.get(
                receipt["outcome"], receipt["outcome"]
            )
        return {
            "drill": dict(drill) if drill is not None else None,
            "pods": pods,
            "nodes": nodes,
            "versions": versions,
            "receipts": receipts,
            "latest_version": max((v["version"] for v in versions), default=None),
        }

    # ---------- 录入/发布 ----------

    def setup_pods(self, rows: Sequence[Tuple[str, Labels, str]]) -> None:
        """录入 Pod 名称、标签、所在节点；首版发布后冻结，不再允许修改。"""
        if not rows:
            raise DrillError("至少需要录入 1 个 Pod")
        nodes = []
        with self._write() as conn:
            drill = conn.execute("SELECT * FROM drill WHERE id = 1").fetchone()
            if drill["frozen"]:
                raise DrillError("演练已开始（首版已发布），Pod 与标签已固定")
            conn.execute("DELETE FROM pods")
            seen = set()
            for name, labels, node in rows:
                if name in seen:
                    raise DrillError(f"Pod 名称 “{name}” 重复")
                seen.add(name)
                if not node:
                    raise DrillError(f"Pod “{name}” 必须填写所在节点")
                conn.execute(
                    "INSERT INTO pods (name, labels, node) VALUES (?, ?, ?)",
                    (name, json.dumps(labels, ensure_ascii=False), node),
                )
                if node not in nodes:
                    nodes.append(node)
            existing = {
                row["name"]
                for row in conn.execute("SELECT name FROM nodes")
            }
            for node in nodes:
                self._ensure_node(conn, node)
            for node in existing - set(nodes):
                conn.execute("DELETE FROM nodes WHERE name = ?", (node,))
                conn.execute("DELETE FROM boots WHERE node = ?", (node,))
                conn.execute("DELETE FROM receipts WHERE node = ?", (node,))

    def publish(self, policies: Sequence[Policy], note: str = "") -> int:
        """发布整份 NetworkPolicy 为新版本；首版会同时在各节点生效。"""
        if not policies:
            raise DrillError("至少需要 1 条策略")
        with self._write() as conn:
            return self._publish(conn, policies, note)

    @staticmethod
    def _publish(conn, policies: Sequence[Policy], note: str) -> int:
        row = conn.execute("SELECT MAX(version) AS v FROM versions").fetchone()
        version = (row["v"] or 0) + 1
        conn.execute(
            "INSERT INTO versions (version, policies, note, created_at) "
            "VALUES (?, ?, ?, ?)",
            (version, json.dumps(policies_to_json(policies), ensure_ascii=False), note, _now()),
        )
        if version == 1:
            conn.execute("UPDATE drill SET frozen = 1 WHERE id = 1")
            conn.execute(
                "UPDATE nodes SET effective_version = ?, updated_at = ?",
                (version, _now()),
            )
        return version

    # ---------- 节点生命周期与回执 ----------

    def restart(self, node: str) -> dict:
        """模拟重启：启动编号 +1，立即清空该节点生效版本。"""
        with self._write() as conn:
            row = conn.execute("SELECT * FROM nodes WHERE name = ?", (node,)).fetchone()
            if row is None:
                raise DrillError(f"节点 “{node}” 不存在")
            boot_id = row["boot_id"] + 1
            conn.execute(
                "UPDATE nodes SET boot_id = ?, effective_version = NULL, updated_at = ? "
                "WHERE name = ?",
                (boot_id, _now(), node),
            )
            conn.execute(
                "INSERT INTO boots (node, boot_id, started_at) VALUES (?, ?, ?)",
                (node, boot_id, _now()),
            )
            return {"node": node, "boot_id": boot_id}

    def record_receipt(
        self, node: str, boot_id: int, version: int, source: str = "manual"
    ) -> dict:
        """补录/接收生效回执。

        校验顺序（全部在同一个写事务里）：
        1. 节点存在；
        2. 启动编号必须是当前启动编号，旧启动的回执一律拒绝；
        3. 版本必须已发布；
        4. 同次启动内只能持平或前进，回退拒绝。
        只有通过校验的回执才会更新生效版本。
        """
        with self._write() as conn:
            node_row = conn.execute(
                "SELECT * FROM nodes WHERE name = ?", (node,)
            ).fetchone()
            if node_row is None:
                raise DrillError(f"节点 “{node}” 不存在")

            outcome = RECEIPT_APPLIED
            reason = ""
            if boot_id != node_row["boot_id"]:
                outcome = RECEIPT_STALE_BOOT
                reason = (
                    f"回执启动编号 {boot_id} 不是节点当前启动编号 "
                    f"{node_row['boot_id']}"
                )
            else:
                published = conn.execute(
                    "SELECT 1 FROM versions WHERE version = ?", (version,)
                ).fetchone()
                if published is None:
                    outcome = RECEIPT_UNKNOWN_VERSION
                    reason = f"版本 v{version} 尚未发布"
                elif (
                    node_row["effective_version"] is not None
                    and version < node_row["effective_version"]
                ):
                    outcome = RECEIPT_REGRESSION
                    reason = (
                        f"同次启动内不能从 v{node_row['effective_version']} "
                        f"回退到 v{version}"
                    )
                elif version == node_row["effective_version"]:
                    outcome = RECEIPT_UNCHANGED
                    reason = f"生效版本保持 v{version}"
                else:
                    reason = (
                        f"生效版本由 "
                        f"{'无' if node_row['effective_version'] is None else 'v' + str(node_row['effective_version'])} "
                        f"前进到 v{version}"
                    )

            if outcome in (RECEIPT_APPLIED, RECEIPT_UNCHANGED):
                if outcome == RECEIPT_APPLIED:
                    conn.execute(
                        "UPDATE nodes SET effective_version = ?, updated_at = ? "
                        "WHERE name = ?",
                        (version, _now(), node),
                    )
            conn.execute(
                "INSERT INTO receipts (node, boot_id, version, outcome, reason, source, reported_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (node, boot_id, version, outcome, reason, source, _now()),
            )
            latest = conn.execute(
                "SELECT * FROM nodes WHERE name = ?", (node,)
            ).fetchone()
            return {
                "accepted": outcome in (RECEIPT_APPLIED, RECEIPT_UNCHANGED),
                "outcome": outcome,
                "outcome_label": RECEIPT_LABELS[outcome],
                "reason": reason,
                "node": dict(latest),
            }

    # ---------- 链路判定 ----------

    def evaluate(self, source: str, destination: str) -> LinkResult:
        """取同一时刻两端各自的生效版本，判发端出站与收端入站。

        Pod、节点和全部版本在同一个读事务里一次读出，避免判定过程中被
        并发重启/回执改到一半，造成“两端版本不在同一时刻”。
        """
        with self._read() as conn:
            pod_rows = conn.execute("SELECT * FROM pods").fetchall()
            node_rows = conn.execute("SELECT * FROM nodes").fetchall()
            version_rows = conn.execute("SELECT * FROM versions").fetchall()
        pods: Dict[str, PodSpec] = {
            row["name"]: PodSpec(
                name=row["name"],
                labels=json.loads(row["labels"]),
                node=row["node"],
            )
            for row in pod_rows
        }
        nodes: Dict[str, NodeState] = {
            row["name"]: NodeState(
                name=row["name"],
                boot_id=row["boot_id"],
                effective_version=row["effective_version"],
            )
            for row in node_rows
        }
        policy_sets = {
            row["version"]: policies_from_json(json.loads(row["policies"]))
            for row in version_rows
        }
        if source not in pods:
            raise DrillError(f"发端 Pod “{source}” 不存在")
        if destination not in pods:
            raise DrillError(f"收端 Pod “{destination}” 不存在")
        source_node = nodes.get(pods[source].node)
        destination_node = nodes.get(pods[destination].node)
        if source_node is None or destination_node is None:
            raise DrillError("Pod 所在节点缺少状态记录")
        return evaluate_link(
            pods, source, destination, source_node, destination_node, policy_sets
        )


__all__ = [
    "DEFAULT_DB",
    "DrillError",
    "Store",
    "LINK_LABELS",
]
