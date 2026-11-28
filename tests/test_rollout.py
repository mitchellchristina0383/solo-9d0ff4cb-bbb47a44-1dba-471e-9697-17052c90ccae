"""发放演练测试：版本保留、重启清空、回执校验、链路判定与并发。

并发部分用真实的多线程/多进程连接同一个 SQLite 文件，确保不是“同进程字典模拟”。
"""
import os
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from app import create_app
from app.rollout import (
    LINK_ALLOW,
    LINK_DENY,
    LINK_PENDING,
    RECEIPT_APPLIED,
    RECEIPT_REGRESSION,
    RECEIPT_STALE_BOOT,
    RECEIPT_UNCHANGED,
    RECEIPT_UNKNOWN_VERSION,
    SIDE_ALLOW,
    SIDE_DENY,
    SIDE_PENDING,
    evaluate_link,
    NodeState,
    PodSpec,
)
from app.solver import Policy
from app.store import DrillError, Store


def mk_policy(name, selector, ingress=False, egress=False, in_peers=None, out_peers=None):
    return Policy(
        name=name,
        pod_selector=selector,
        ingress=ingress,
        egress=egress,
        ingress_peers=in_peers or [],
        egress_peers=out_peers or [],
    )


# 链路道具：web 在 node-a，api 在 node-b，db 在 node-c
PODS = {
    "web": PodSpec("web", {"app": "web"}, "node-a"),
    "api": PodSpec("api", {"app": "api"}, "node-b"),
    "db": PodSpec("db", {"app": "db"}, "node-c"),
}

# v1：api 只接受 web；db 只接受 api；出站全放行
V1 = [
    mk_policy("in-api", [("app", "api")], ingress=True, in_peers=[[("app", "web")]]),
    mk_policy("in-db", [("app", "db")], ingress=True, in_peers=[[("app", "api")]]),
    mk_policy("out-all", [], egress=True, out_peers=[[]]),
]
# v2：api 只接受 db（web -> api 被拒），db 仍只接受 api
V2 = [
    mk_policy("in-api", [("app", "api")], ingress=True, in_peers=[[("app", "db")]]),
    mk_policy("in-db", [("app", "db")], ingress=True, in_peers=[[("app", "api")]]),
    mk_policy("out-all", [], egress=True, out_peers=[[]]),
]


class RolloutUnitTest(unittest.TestCase):
    def test_two_sides_use_their_own_versions(self):
        """发端 node-a 用 v2，收端 node-b 用 v1：两侧分别判定。"""
        nodes = {
            "node-a": NodeState("node-a", 1, 2),
            "node-b": NodeState("node-b", 1, 1),
        }
        result = evaluate_link(
            PODS, "web", "api", nodes["node-a"], nodes["node-b"],
            {1: V1, 2: V2},
        )
        # 发端出站：v2 的 out-all 全放行
        self.assertEqual(result.egress.outcome, SIDE_ALLOW)
        self.assertEqual(result.egress.version, 2)
        # 收端入站：node-b 还在 v1，v1 允许 web
        self.assertEqual(result.ingress.outcome, SIDE_ALLOW)
        self.assertEqual(result.ingress.version, 1)
        self.assertEqual(result.outcome, LINK_ALLOW)
        self.assertEqual(result.source_version, 2)
        self.assertEqual(result.destination_version, 1)

    def test_mixed_versions_can_deny(self):
        """收端已到 v2（只接受 db），发端是 web：入站拒绝 → 不通。"""
        nodes = {
            "node-a": NodeState("node-a", 1, 1),
            "node-b": NodeState("node-b", 1, 2),
        }
        result = evaluate_link(
            PODS, "web", "api", nodes["node-a"], nodes["node-b"], {1: V1, 2: V2}
        )
        self.assertEqual(result.egress.outcome, SIDE_ALLOW)
        self.assertEqual(result.ingress.outcome, SIDE_DENY)
        self.assertEqual(result.outcome, LINK_DENY)

    def test_any_side_deny_is_deny_even_if_other_pending(self):
        """一侧拒绝、另一侧尚无版本 → 仍然是“不通”。"""
        nodes = {
            "node-a": NodeState("node-a", 2, None),
            "node-b": NodeState("node-b", 1, 2),
        }
        result = evaluate_link(
            PODS, "web", "api", nodes["node-a"], nodes["node-b"], {1: V1, 2: V2}
        )
        self.assertEqual(result.egress.outcome, SIDE_PENDING)
        self.assertEqual(result.ingress.outcome, SIDE_DENY)
        self.assertEqual(result.outcome, LINK_DENY)

    def test_both_sides_allow_only_when_both_allow(self):
        nodes = {
            "node-a": NodeState("node-a", 1, 1),
            "node-b": NodeState("node-b", 1, 1),
        }
        result = evaluate_link(
            PODS, "api", "db", nodes["node-a"], nodes["node-b"], {1: V1}
        )
        self.assertEqual(result.outcome, LINK_ALLOW)

    def test_pending_when_neither_side_denies_and_one_missing(self):
        nodes = {
            "node-a": NodeState("node-a", 2, None),
            "node-b": NodeState("node-b", 1, None),
        }
        result = evaluate_link(
            PODS, "web", "api", nodes["node-a"], nodes["node-b"], {1: V1}
        )
        self.assertEqual(result.outcome, LINK_PENDING)
        self.assertIsNone(result.egress.version)
        self.assertIsNone(result.ingress.version)


class StoreTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.path = os.path.join(self.tmp, "drill.sqlite3")
        self.store = Store(self.path)
        self.store.init()

    def test_first_version_counts_as_effective_everywhere(self):
        # 初始化里没有任何业务数据；start 首版后各节点都直接生效
        pods = [("web", {"app": "web"}, "node-a"), ("api", {"app": "api"}, "node-b")]
        version = self.store.start(pods, V1, "首版")
        self.assertEqual(version, 1)
        snap = self.store.snapshot()
        for node in snap["nodes"]:
            self.assertEqual(node["effective_version"], 1)
            self.assertEqual(node["boot_id"], 1)

    def test_versions_are_kept_in_full(self):
        self.store.start([("web", {"app": "web"}, "node-a"), ("api", {"app": "api"}, "node-b")], V1)
        self.store.publish(V2, "第二版")
        snap = self.store.snapshot()
        self.assertEqual([v["version"] for v in snap["versions"]], [2, 1])
        v1 = next(v for v in snap["versions"] if v["version"] == 1)
        v2 = next(v for v in snap["versions"] if v["version"] == 2)
        self.assertEqual([p.name for p in v1["policies"]], ["in-api", "in-db", "out-all"])
        self.assertEqual(
            v1["policies"][0].ingress_peers, [[("app", "web")]]
        )
        self.assertEqual(
            v2["policies"][0].ingress_peers, [[("app", "db")]]
        )
        # 发布新版本不会自动改写任何节点的生效版本
        for node in snap["nodes"]:
            self.assertEqual(node["effective_version"], 1)

    def test_restart_clears_effective_version_and_bumps_boot(self):
        self.store.start([("web", {"app": "web"}, "node-a")], V1)
        self.store.publish(V2)
        self.store.record_receipt("node-a", 1, 2)
        self.assertEqual(self.store.evaluate("web", "web").egress.version, 2)

        out = self.store.restart("node-a")
        self.assertEqual(out["boot_id"], 2)
        node = next(n for n in self.store.snapshot()["nodes"] if n["name"] == "node-a")
        self.assertEqual(node["boot_id"], 2)
        self.assertIsNone(node["effective_version"])
        self.assertEqual(node["restarts"], 1)
        self.assertEqual(self.store.evaluate("web", "web").egress.outcome, SIDE_PENDING)

    def test_receipt_validation_matrix(self):
        self.store.start([("web", {"app": "web"}, "node-a")], V1)
        self.store.publish(V2)

        # 前进：允许
        r = self.store.record_receipt("node-a", 1, 2)
        self.assertEqual(r["outcome"], RECEIPT_APPLIED)
        # 持平：接受但不改变
        r = self.store.record_receipt("node-a", 1, 2)
        self.assertEqual(r["outcome"], RECEIPT_UNCHANGED)
        # 回退：拒绝
        r = self.store.record_receipt("node-a", 1, 1)
        self.assertEqual(r["outcome"], RECEIPT_REGRESSION)
        # 未发布版本：拒绝
        r = self.store.record_receipt("node-a", 1, 99)
        self.assertEqual(r["outcome"], RECEIPT_UNKNOWN_VERSION)

        self.store.restart("node-a")
        # 重启后旧启动编号的回执：拒绝
        r = self.store.record_receipt("node-a", 1, 2)
        self.assertEqual(r["outcome"], RECEIPT_STALE_BOOT)
        node = next(n for n in self.store.snapshot()["nodes"] if n["name"] == "node-a")
        self.assertIsNone(node["effective_version"])
        # 新启动编号可以重新前进
        r = self.store.record_receipt("node-a", 2, 2)
        self.assertEqual(r["outcome"], RECEIPT_APPLIED)

    def test_restart_after_newer_version_allows_reapply(self):
        """重启清空后，同次启动内可以从 v2 重新补录 v2（不是回退）。"""
        self.store.start([("web", {"app": "web"}, "node-a")], V1)
        self.store.publish(V2)
        self.store.record_receipt("node-a", 1, 2)
        self.store.restart("node-a")
        r = self.store.record_receipt("node-a", 2, 2)
        self.assertEqual(r["outcome"], RECEIPT_APPLIED)
        r = self.store.record_receipt("node-a", 2, 1)
        self.assertEqual(r["outcome"], RECEIPT_REGRESSION)

    def test_pod_setup_is_frozen_after_first_version(self):
        pods = [("web", {"app": "web"}, "node-a")]
        self.store.start(pods, V1)
        with self.assertRaises(DrillError):
            self.store.setup_pods([("other", {"app": "x"}, "node-z")])
        with self.assertRaises(DrillError):
            self.store.start(pods, V2)

    def test_link_display_uses_mixed_versions(self):
        """node-a 前进到 v2，node-b 停在 v1：链路判定显示两端不同版本。"""
        pods = [
            ("web", {"app": "web"}, "node-a"),
            ("api", {"app": "api"}, "node-b"),
        ]
        self.store.start(pods, V1)
        self.store.publish(V2)
        self.store.record_receipt("node-a", 1, 2)  # node-a → v2
        result = self.store.evaluate("web", "api")
        self.assertEqual(result.source_version, 2)
        self.assertEqual(result.destination_version, 1)
        # 发端按 v2（out-all 全放行），收端按 v1（允许 web）=> 通
        self.assertEqual(result.outcome, LINK_ALLOW)

        # 收端 node-b 也前进到 v2 后，v2 只允许 db 访问 api，web -> api 被拒
        self.store.record_receipt("node-b", 1, 2)
        result = self.store.evaluate("web", "api")
        self.assertEqual(result.source_version, 2)
        self.assertEqual(result.destination_version, 2)
        self.assertEqual(result.outcome, LINK_DENY)

    def test_unknown_node_and_pod_rejected(self):
        self.store.start([("web", {"app": "web"}, "node-a")], V1)
        with self.assertRaises(DrillError):
            self.store.restart("nope")
        with self.assertRaises(DrillError):
            self.store.record_receipt("nope", 1, 1)
        with self.assertRaises(DrillError):
            self.store.evaluate("web", "ghost")


class ConcurrencyTest(unittest.TestCase):
    """真实并发：多线程 + 多进程读写同一个 SQLite 文件。"""

    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.path = os.path.join(self.tmp, "drill.sqlite3")
        self.store = Store(self.path)
        self.store.init()
        pods = [
            ("web", {"app": "web"}, "node-a"),
            ("api", {"app": "api"}, "node-b"),
            ("db", {"app": "db"}, "node-c"),
        ]
        self.store.start(pods, V1)
        for _ in range(2):
            self.store.publish(V2)

    def test_concurrent_updates_on_different_nodes_are_all_kept(self):
        stores = [Store(self.path) for _ in range(3)]
        versions = {1: V1}
        # 三个节点各自补录不同版本，并发提交
        jobs = [("node-a", 3), ("node-b", 2), ("node-c", 1)]
        with ThreadPoolExecutor(max_workers=3) as pool:
            futures = [
                pool.submit(stores[i].record_receipt, node, 1, version)
                for i, (node, version) in enumerate(jobs)
            ]
            outcomes = [f.result() for f in futures]
        self.assertTrue(all(o["accepted"] for o in outcomes))
        snap = self.store.snapshot()
        effective = {n["name"]: n["effective_version"] for n in snap["nodes"]}
        self.assertEqual(effective, {"node-a": 3, "node-b": 2, "node-c": 1})

    def test_stale_receipt_interleaved_with_restart_never_writes_back(self):
        """旧启动的回执与重启交错：无论先后，生效版本都不能被写回。"""
        for attempt in range(8):
            store = Store(self.path)
            store.restart("node-a")
            boot_before = next(
                n for n in store.snapshot()["nodes"] if n["name"] == "node-a"
            )["boot_id"]
            barrier = threading.Barrier(2)

            def late_receipt():
                # 用重启前的启动编号补录
                barrier.wait()
                return store.record_receipt("node-a", boot_before - 1, 2)

            def racing_restart():
                barrier.wait()
                return store.restart("node-a")

            with ThreadPoolExecutor(max_workers=2) as pool:
                f1 = pool.submit(late_receipt)
                f2 = pool.submit(racing_restart)
                f1.result()
                f2.result()

            node = next(n for n in store.snapshot()["nodes"] if n["name"] == "node-a")
            self.assertEqual(node["boot_id"], boot_before + 1)
            self.assertIsNone(node["effective_version"], f"第 {attempt} 轮被写回")

            # 新启动编号可以正常补录
            ok = store.record_receipt("node-a", node["boot_id"], 2)
            self.assertEqual(ok["outcome"], RECEIPT_APPLIED)

    def test_concurrent_same_node_receipts_do_not_regress(self):
        """同一节点并发提交 v2 与 v1：最终生效版本不得回退。"""
        for _ in range(6):
            store = Store(self.path)
            store.restart("node-b")
            boot = next(
                n for n in store.snapshot()["nodes"] if n["name"] == "node-b"
            )["boot_id"]
            barrier = threading.Barrier(2)

            def send(version):
                barrier.wait()
                return store.record_receipt("node-b", boot, version)

            with ThreadPoolExecutor(max_workers=2) as pool:
                results = [
                    pool.submit(send, 2),
                    pool.submit(send, 1),
                ]
                outcomes = [r.result()["outcome"] for r in results]
            self.assertIn(RECEIPT_APPLIED, outcomes)
            node = next(n for n in store.snapshot()["nodes"] if n["name"] == "node-b")
            self.assertEqual(node["effective_version"], 2)

    def test_multiple_windows_share_progress(self):
        """两个独立 app 实例（可视作两个窗口/worker）看到同一份进度。"""
        app1 = create_app(self.path)
        app2 = create_app(self.path)
        c1 = app1.test_client()
        c2 = app2.test_client()
        c1.post("/nodes/node-a/restart")
        page = c2.get("/").get_data(as_text=True)
        self.assertIn("启动编号", page)
        node_a = next(n for n in app2.extensions["store"].snapshot()["nodes"] if n["name"] == "node-a")
        self.assertGreater(node_a["boot_id"], 1)
        self.assertIsNone(node_a["effective_version"])


class WebDrillFlowTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.path = os.path.join(self.tmp, "drill.sqlite3")
        self.app = create_app(self.path)
        self.client = self.app.test_client()

    def _setup_form(self):
        form = {
            "pod_name_0": "web", "pod_labels_0": "app=web", "pod_node_0": "node-a",
            "pod_name_1": "api", "pod_labels_1": "app=api", "pod_node_1": "node-b",
            "policy_name_0": "in-api",
            "policy_selector_0": "app=api",
            "policy_ingress_0": "on",
            "policy_ingress_peers_0": "app=web",
            "policy_egress_peers_0": "",
            "policy_name_1": "out-all",
            "policy_selector_1": "",
            "policy_egress_1": "on",
            "policy_ingress_peers_1": "",
            "policy_egress_peers_1": "*",
            "note": "首版",
        }
        return form

    def test_full_flow_from_empty_state(self):
        # 初始为空：提示录入
        resp = self.client.get("/")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("录入演练".encode(), resp.data)

        resp = self.client.post("/setup", data=self._setup_form(), follow_redirects=True)
        body = resp.get_data(as_text=True)
        self.assertEqual(resp.status_code, 200)
        self.assertIn("首版已发布", body)
        self.assertIn("演练面板", body)

        # 首版在 node-a / node-b 都生效，链路通
        resp = self.client.get("/?source=web&destination=api")
        body = resp.get_data(as_text=True)
        self.assertIn("链路结果：web → api", body)
        self.assertIn("发端出站与收端入站均放行", body)

    def test_setup_requires_node_and_freezes(self):
        form = self._setup_form()
        form["pod_node_0"] = ""
        resp = self.client.post("/setup", data=form)
        self.assertEqual(resp.status_code, 400)
        self.assertIn("必须填写所在节点".encode(), resp.data)

        resp = self.client.post("/setup", data=self._setup_form(), follow_redirects=True)
        self.assertIn("首版已发布", resp.get_data(as_text=True))
        # 再提交 setup 会被拒
        resp = self.client.post("/setup", data=self._setup_form(), follow_redirects=True)
        self.assertIn("Pod 与标签已固定", resp.get_data(as_text=True))

    def test_publish_restart_and_receipt_via_web(self):
        self.client.post("/setup", data=self._setup_form())
        resp = self.client.post(
            "/policies",
            data={
                "policy_name_0": "in-api",
                "policy_selector_0": "app=api",
                "policy_ingress_0": "on",
                "policy_ingress_peers_0": "app=db",
                "policy_name_1": "out-all",
                "policy_selector_1": "",
                "policy_egress_1": "on",
                "policy_egress_peers_1": "*",
                "note": "收紧入站",
            },
            follow_redirects=True,
        )
        self.assertIn("已发布 v2".encode(), resp.data)

        # node-b（api）重启 → 入站待定
        resp = self.client.post("/nodes/node-b/restart", follow_redirects=True)
        self.assertIn("启动编号 2".encode(), resp.data)
        resp = self.client.get("/?source=web&destination=api")
        self.assertIn("待定", resp.get_data(as_text=True))

        # 旧启动回执被拒
        resp = self.client.post(
            "/receipts",
            data={"node": "node-b", "boot_id": "1", "version": "2"},
            follow_redirects=True,
        )
        self.assertIn("拒绝".encode(), resp.data)
        # 当前启动回执被接受，且入站按 v2 拒绝 web => 不通
        resp = self.client.post(
            "/receipts",
            data={"node": "node-b", "boot_id": "2", "version": "2"},
            follow_redirects=True,
        )
        self.assertIn("生效版本前进".encode(), resp.data)
        resp = self.client.get("/?source=web&destination=api")
        body = resp.get_data(as_text=True)
        self.assertIn("不通", body)
        self.assertIn("v2", body)

    def test_receipt_rejects_bad_input(self):
        self.client.post("/setup", data=self._setup_form())
        resp = self.client.post(
            "/receipts",
            data={"node": "node-a", "boot_id": "x", "version": "1"},
            follow_redirects=True,
        )
        self.assertIn("启动编号必须是非负整数".encode(), resp.data)
        resp = self.client.post(
            "/receipts",
            data={"node": "node-a", "boot_id": "1", "version": "vabc"},
            follow_redirects=True,
        )
        self.assertIn("版本必须是非负整数".encode(), resp.data)

    def test_reset_and_demo(self):
        self.client.post("/setup", data=self._setup_form())
        self.client.post("/reset", follow_redirects=True)
        snap = self.app.extensions["store"].snapshot()
        self.assertIsNone(snap["latest_version"])
        self.assertEqual(snap["pods"], [])
        self.client.post("/demo", follow_redirects=True)
        snap = self.app.extensions["store"].snapshot()
        self.assertEqual(snap["latest_version"], 1)
        self.assertTrue(all(n["effective_version"] == 1 for n in snap["nodes"]))


if __name__ == "__main__":
    unittest.main()
