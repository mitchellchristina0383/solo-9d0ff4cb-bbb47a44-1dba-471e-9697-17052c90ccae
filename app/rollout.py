"""发放演练的纯逻辑：版本快照、节点状态、回执判定与链路判定。

这里不碰数据库，也不依赖 Flask，便于单独测试。
策略语义完全沿用 solver：未选中默认放行、选中后取并集、双向门。
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Mapping, Optional, Sequence, Tuple

from .solver import Labels, Policy, direction_allowed

# 单侧判定
SIDE_ALLOW = "allow"
SIDE_DENY = "deny"
SIDE_PENDING = "pending"

# 链路判定
LINK_ALLOW = "allow"
LINK_DENY = "deny"
LINK_PENDING = "pending"

SIDE_LABELS = {
    SIDE_ALLOW: "放行",
    SIDE_DENY: "拒绝",
    SIDE_PENDING: "待定",
}
LINK_LABELS = {
    LINK_ALLOW: "通",
    LINK_DENY: "不通",
    LINK_PENDING: "待定",
}

# 回执被拒原因
RECEIPT_APPLIED = "applied"
RECEIPT_UNCHANGED = "unchanged"
RECEIPT_STALE_BOOT = "stale_boot"
RECEIPT_UNKNOWN_VERSION = "unknown_version"
RECEIPT_REGRESSION = "regression"

RECEIPT_LABELS = {
    RECEIPT_APPLIED: "已写入，生效版本前进",
    RECEIPT_UNCHANGED: "已接受，生效版本持平",
    RECEIPT_STALE_BOOT: "拒绝：不是当前启动编号",
    RECEIPT_UNKNOWN_VERSION: "拒绝：版本尚未发布",
    RECEIPT_REGRESSION: "拒绝：同次启动内版本回退",
}


@dataclass(frozen=True)
class PodSpec:
    """演练期间固定的 Pod：名称、标签、所在节点。"""

    name: str
    labels: Labels
    node: str


@dataclass(frozen=True)
class NodeState:
    name: str
    boot_id: int
    effective_version: Optional[int]


@dataclass(frozen=True)
class SideResult:
    role: str  # "egress" / "ingress"
    pod: str
    node: str
    version: Optional[int]
    outcome: str
    reason: str


@dataclass(frozen=True)
class LinkResult:
    source: str
    destination: str
    source_node: NodeState
    destination_node: NodeState
    source_version: Optional[int]
    destination_version: Optional[int]
    egress: SideResult
    ingress: SideResult
    outcome: str
    reason: str


def format_requirements(requirements: Sequence[Tuple[str, str]]) -> str:
    return ", ".join(f"{key}={value}" for key, value in requirements)


def policy_to_dict(policy: Policy) -> dict:
    """把 Policy 转成可写入 JSON 的纯数据（用于保留每版内容）。"""
    return {
        "name": policy.name,
        "pod_selector": [[key, value] for key, value in policy.pod_selector],
        "ingress": bool(policy.ingress),
        "egress": bool(policy.egress),
        "ingress_peers": [
            [[key, value] for key, value in peer] for peer in policy.ingress_peers
        ],
        "egress_peers": [
            [[key, value] for key, value in peer] for peer in policy.egress_peers
        ],
    }


def policy_from_dict(data: Mapping) -> Policy:
    """从版本的 JSON 快照还原 Policy。数据由本应用写入，按可信处理。"""

    def pairs(raw) -> List[Tuple[str, str]]:
        return [(str(item[0]), str(item[1])) for item in (raw or [])]

    return Policy(
        name=str(data["name"]),
        pod_selector=pairs(data.get("pod_selector")),
        ingress=bool(data.get("ingress")),
        egress=bool(data.get("egress")),
        ingress_peers=[pairs(peer) for peer in (data.get("ingress_peers") or [])],
        egress_peers=[pairs(peer) for peer in (data.get("egress_peers") or [])],
    )


def policies_to_json(policies: Sequence[Policy]) -> List[dict]:
    return [policy_to_dict(policy) for policy in policies]


def policies_from_json(raw: Sequence[Mapping]) -> List[Policy]:
    return [policy_from_dict(item) for item in raw or []]


def peer_text(peers: Sequence[Sequence[Tuple[str, str]]]) -> str:
    """把对端选择器列表还原成页面上的多行文本。

    - 列表为空：该方向没有任何允许对端，页面显示空文本；
    - 其中某个选择器为空列表：表示全选，页面显示单独一行 ``*``。
    """
    lines = []
    for selector in peers:
        if not selector:
            lines.append("*")
        else:
            lines.append(", ".join(f"{key}={value}" for key, value in selector))
    return "\n".join(lines)


def policy_view(policy: Policy) -> dict:
    """Policy -> 页面编辑行使用的文本字段。"""
    return {
        "name": policy.name,
        "selector_text": format_requirements(policy.pod_selector),
        "ingress": bool(policy.ingress),
        "egress": bool(policy.egress),
        "ingress_peers_text": peer_text(policy.ingress_peers),
        "egress_peers_text": peer_text(policy.egress_peers),
    }


def version_view(version: int, note: str, created_at: str, policies: Sequence[Policy]) -> dict:
    """版本历史表：每个策略都带上可直接展示的选择器/对端文本。"""
    return {
        "version": version,
        "note": note,
        "created_at": created_at,
        "policies": [policy_view(policy) for policy in policies],
    }


def _side(
    role: str,
    pod: str,
    node: NodeState,
    other: str,
    labels: Dict[str, Labels],
    policy_sets: Mapping[int, Sequence[Policy]],
) -> SideResult:
    if node.effective_version is None:
        return SideResult(
            role=role,
            pod=pod,
            node=node.name,
            version=None,
            outcome=SIDE_PENDING,
            reason=f"{'发端' if role == 'egress' else '收端'}节点 {node.name} 尚未有生效版本",
        )
    policies = policy_sets.get(node.effective_version, [])
    allowed = direction_allowed(labels, policies, pod, other, role)
    return SideResult(
        role=role,
        pod=pod,
        node=node.name,
        version=node.effective_version,
        outcome=SIDE_ALLOW if allowed else SIDE_DENY,
        reason=(
            f"{'发端出站' if role == 'egress' else '收端入站'}按 v{node.effective_version} "
            f"{'放行' if allowed else '拒绝'}"
        ),
    )


def evaluate_link(
    pods: Mapping[str, PodSpec],
    source: str,
    destination: str,
    source_node: NodeState,
    destination_node: NodeState,
    policy_sets: Mapping[int, Sequence[Policy]],
) -> LinkResult:
    """取同一快照里两端各自的生效版本，分别判发端出站与收端入站。

    - 任一侧拒绝 => 不通；
    - 两侧都放行 => 通；
    - 其余（有侧版本尚未生效且没有拒绝）=> 待定。
    """
    labels = {name: spec.labels for name, spec in pods.items()}
    egress = _side("egress", source, source_node, destination, labels, policy_sets)
    ingress = _side(
        "ingress", destination, destination_node, source, labels, policy_sets
    )

    outcomes = {egress.outcome, ingress.outcome}
    if SIDE_DENY in outcomes:
        outcome = LINK_DENY
    elif outcomes == {SIDE_ALLOW}:
        outcome = LINK_ALLOW
    else:
        outcome = LINK_PENDING

    if outcome == LINK_DENY:
        bits = [side.reason for side in (egress, ingress) if side.outcome == SIDE_DENY]
        reason = "；".join(bits)
        if SIDE_PENDING in outcomes:
            pending = [side.reason for side in (egress, ingress) if side.outcome == SIDE_PENDING]
            reason += "；" + "；".join(pending)
    elif outcome == LINK_ALLOW:
        reason = "发端出站与收端入站均放行"
    else:
        bits = [side.reason for side in (egress, ingress) if side.outcome == SIDE_PENDING]
        reason = "；".join(bits)

    return LinkResult(
        source=source,
        destination=destination,
        source_node=source_node,
        destination_node=destination_node,
        source_version=source_node.effective_version,
        destination_version=destination_node.effective_version,
        egress=egress,
        ingress=ingress,
        outcome=outcome,
        reason=reason,
    )
