# -*- coding: utf-8 -*-
"""
安全换版：可复跑离散事件场景入口（演示 + 场景 + 断言测试）。

在现有货架图模拟器（可分区/丢消息网络、可靠 RPC、哈希链持久日志、
各终端独立持久状态、无共享数据库）之上，实现讲解卡的安全换版：

  - 教员登记一组终端的卡-主题对应、当前布局与本场必讲主题；
  - 按换版编号提交各屏完整目标布局和备用卡，同号同内容幂等、改内容拒绝，
    每组一次只办一单；
  - 每台终端一次只能整屏替换；规划器保证从原布局到目标布局的每一步
    （含丢消息/重启实际显示的中间布局）全组卡唯一、必讲主题可见；
  - 讲解员可在任一台终端本地占屏/解除，断联也能办，重启不解除；
    占屏挡住全部路径时原单等待，解除后续办并办结；
  - 输入非法或无占屏也无合法路径时明确拒绝，原布局保持不变；
  - 后台与终端可分别重启，过期消息不能让屏幕退回旧中间布局；
  - 每次实际上屏布局都落哈希链日志，relayout_audit.py 可独立审计。

用法：
    python3 -I relayout_cli.py demo
    python3 -I relayout_cli.py scenario <名称|all>
    python3 -I relayout_cli.py test

所有输出落盘 runs/relayout/<场景>/。
"""
from __future__ import annotations

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from engine import Sim
from terminal import Terminal
from coordinator import Coordinator

OUT_ROOT = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "runs", "relayout")

MEMBERS = ["T1", "T2", "T3"]


# --------------------------------------------------------------- 世界构造
def build_world(seed: int = 20261204, cell_size: int = 4,
                initial=None, card_topics=None, required=None):
    sim = Sim(f"relayout-{seed}", seed=seed)
    terms = {t: Terminal(sim, t, grid_size=cell_size) for t in MEMBERS}
    coord = Coordinator(sim, MEMBERS)
    if card_topics is None:
        # 8 张卡分属 4 个主题，每主题两张
        card_topics = {1: "A", 2: "A", 3: "B", 4: "B",
                       5: "C", 6: "C", 7: "D", 8: "D"}
    if required is None:
        required = ["A", "B", "C", "D"]
    if initial is None:
        initial = {
            "T1": [1, 3, 5, 7],
            "T2": [2, 4, 6, 8],
            "T3": [0, 0, 0, 0],
        }
    # 让各屏真实显示与登记的当前布局一致
    for t in MEMBERS:
        terms[t].change_display(initial[t], reason="initial_layout")
    sizes = {t: cell_size for t in MEMBERS}
    return sim, terms, coord, sizes, dict(card_topics), list(required), initial


def register(sim, coord, gid, sizes, topics, required, initial, at=1.0):
    sim.schedule(at, lambda: coord.register_relayout_group(
        gid, MEMBERS, sizes, topics, required, initial))


def partition(sim, links, start, end):
    net = sim.network

    def _cut():
        for link in links:
            net.partitioned.add(frozenset(link))

    def _heal():
        for link in links:
            net.partitioned.discard(frozenset(link))

    sim.schedule(start, _cut)
    sim.schedule(end, _heal)


def save_run(name, sim, coord, terms, sizes, topics, required):
    out = os.path.join(OUT_ROOT, name)
    os.makedirs(out, exist_ok=True)
    for actor in sim.actors.values():
        # 结束事件幂等：同一仿真世界可能被多次落盘，重复追加会破坏哈希链
        if not any(e["type"] == "simulation_end" for e in actor.journal):
            actor.log("simulation_end", {"end_time": round(sim.now, 4)})
        with open(os.path.join(out, f"journal_{actor.aid}.jsonl"),
                  "w", encoding="utf-8") as f:
            for e in actor.journal:
                f.write(json.dumps(e, sort_keys=True,
                                   ensure_ascii=False) + "\n")
    groups = {}
    for gid, g in coord.relayout_groups.items():
        groups[gid] = {
            "members": list(g["members"]),
            "cell_sizes": dict(g["cell_sizes"]),
            "card_topics": {str(k): v for k, v in g["card_topics"].items()},
            "required_topics": list(g["required_topics"]),
        }
    orders = {}
    for oid, o in coord.relayout_orders.items():
        orders[oid] = {
            "group": o["group"], "state": o["state"],
            "reason": o.get("reason"),
            "target": (None if o.get("target") is None
                       else {t: list(v) for t, v in o["target"].items()}),
            "spares": list(o.get("spares", [])),
        }
    spec = {"groups": groups, "orders": orders}
    with open(os.path.join(out, "relayout_summary.json"),
              "w", encoding="utf-8") as f:
        json.dump(spec, f, ensure_ascii=False, indent=2, sort_keys=True)
    summary = {
        "scenario": name, "end_time": sim.stopped_at,
        "messages_sent": sim.network.sent,
        "messages_dropped": sim.network.dropped,
        "relayout": spec,
        "actual_layouts": {
            t: list(terms[t].grid) for t in terms},
        "holds": {t: terms[t].hold_status() for t in terms},
    }
    with open(os.path.join(out, "summary.json"),
              "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2, sort_keys=True)
    return out, summary


# =========================================================== 场景定义
def scenario_basic():
    sim, terms, coord, sizes, topics, required, initial = build_world(1)
    register(sim, coord, "G1", sizes, topics, required, initial)
    target = {
        "T1": [2, 4, 6, 8],
        "T2": [1, 3, 5, 7],
        "T3": [0, 0, 0, 0],
    }
    sim.schedule(3.0, lambda: print(
        "提交换版单 R1:", coord.submit_relayout("R1", "G1", target, [])))
    sim.schedule(20.0, lambda: print(
        "R1 查询:", coord.query_relayout("R1")["state"]))
    sim.run(40.0)
    return save_run("basic", sim, coord, terms, sizes, topics, required)


def scenario_reject_input():
    sim, terms, coord, sizes, topics, required, initial = build_world(2)
    register(sim, coord, "G1", sizes, topics, required, initial)
    # 目标里出现全组重复卡（卡 1 同时出现在 T1、T2）
    bad_dup = {
        "T1": [1, 1, 5, 7],
        "T2": [2, 4, 6, 8],
        "T3": [0, 0, 0, 0],
    }
    sim.schedule(3.0, lambda: print(
        "重复卡目标拒绝:",
        coord.submit_relayout("RB1", "G1", bad_dup, [])["reason"]))
    # 目标让必讲主题 D 无卡可见
    bad_topic = {
        "T1": [1, 3, 5, 2],
        "T2": [4, 6, 0, 0],
        "T3": [0, 0, 0, 0],
    }
    sim.schedule(3.5, lambda: print(
        "缺必讲主题拒绝:",
        coord.submit_relayout("RB2", "G1", bad_topic, [])["reason"]))
    # 未登记备用卡
    good = {
        "T1": [2, 4, 6, 8],
        "T2": [1, 3, 5, 7],
        "T3": [0, 0, 0, 0],
    }
    sim.schedule(4.0, lambda: print(
        "未登记备用卡拒绝:",
        coord.submit_relayout("RB3", "G1", good, [99])["reason"]))
    # 未知组
    sim.schedule(4.5, lambda: print(
        "未知组拒绝:",
        coord.submit_relayout("RB4", "NOPE", good, [])["reason"]))
    sim.run(20.0)
    return save_run("reject_input", sim, coord, terms, sizes, topics, required)


def scenario_no_path():
    # 四个必讲主题各仅一张卡、4 格全满的整体对换：移动任一卡都会让其
    # 主题中途无卡可见，无空格无备用卡时不存在合法路径
    sim = Sim("relayout-nopath", seed=3)
    terms = {t: Terminal(sim, t, grid_size=2) for t in ["T1", "T2"]}
    coord = Coordinator(sim, ["T1", "T2"])
    topics = {1: "A", 2: "B", 3: "C", 4: "D"}
    required = ["A", "B", "C", "D"]
    initial = {"T1": [1, 2], "T2": [3, 4]}
    for t in ["T1", "T2"]:
        terms[t].change_display(initial[t], reason="initial_layout")
    sizes = {"T1": 2, "T2": 2}
    sim.schedule(1.0, lambda: coord.register_relayout_group(
        "GN", ["T1", "T2"], sizes, topics, required, initial))
    target = {"T1": [3, 4], "T2": [1, 2]}
    sim.schedule(3.0, lambda: print(
        "无缓冲整体对换拒绝:",
        coord.submit_relayout("RN", "GN", target, [])["reason"]))
    sim.run(20.0)
    return save_run("no_path", sim, coord, terms, sizes, topics, required)


def scenario_hold():
    sim, terms, coord, sizes, topics, required, initial = build_world(4)
    register(sim, coord, "G1", sizes, topics, required, initial)
    # 占住 T1，且 T1 目标等于其冻结内容：只切换 T2/T3 即可办结
    target = {
        "T1": [1, 3, 5, 7],
        "T2": [2, 4, 6, 8],
        "T3": [0, 0, 0, 0],
    }
    sim.schedule(2.0, lambda: print("T1 占屏:", terms["T1"].local_hold()))
    sim.schedule(3.0, lambda: print(
        "占屏下提交 R1:", coord.submit_relayout("R1", "G1", target, [])))
    sim.schedule(18.0, lambda: print(
        "占屏期间 T1 实际内容:", terms["T1"].hold_status()["grid"]))
    sim.schedule(20.0, lambda: print(
        "R1 状态:", coord.query_relayout("R1")["state"]))
    sim.run(40.0)
    return save_run("hold", sim, coord, terms, sizes, topics, required)


def scenario_hold_block_then_release():
    sim, terms, coord, sizes, topics, required, initial = build_world(5)
    register(sim, coord, "G1", sizes, topics, required, initial)
    target = {
        "T1": [2, 4, 6, 8],
        "T2": [1, 3, 5, 7],
        "T3": [0, 0, 0, 0],
    }
    # 占住 T1，且目标要求 T1 改变 -> 一时挡住全部路径，原单等待
    sim.schedule(2.0, lambda: terms["T1"].local_hold())
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    sim.schedule(10.0, lambda: print(
        "占屏挡住时 R1:", coord.query_relayout("R1")["state"],
        coord.query_relayout("R1").get("blocked")))
    # 解除占屏后，维护节拍应续办并办结
    sim.schedule(14.0, lambda: print("T1 解除占屏:",
                                    terms["T1"].local_release()))
    sim.schedule(40.0, lambda: print(
        "解除后 R1:", coord.query_relayout("R1")["state"]))
    sim.run(55.0)
    return save_run("hold_block", sim, coord, terms, sizes, topics, required)


def scenario_partition():
    sim, terms, coord, sizes, topics, required, initial = build_world(6)
    register(sim, coord, "G1", sizes, topics, required, initial)
    target = {
        "T1": [2, 4, 6, 8],
        "T2": [1, 3, 5, 7],
        "T3": [0, 0, 0, 0],
    }
    # 切换中途 T2 与后台分区，恢复后重传续办
    partition(sim, [("coordinator", "T2")], 6.0, 16.0)
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    # 同号同内容重送：同一单；同号改内容：拒绝
    again = {}
    sim.schedule(8.0, lambda: again.update(
        coord.submit_relayout("R1", "G1", target, [])))
    changed = {}
    sim.schedule(8.5, lambda: changed.update(
        coord.submit_relayout("R1", "G1", target, [1])))
    sim.schedule(30.0, lambda: print(
        "分区恢复后 R1:", coord.query_relayout("R1")["state"],
        "| 重送幂等:", again.get("idempotent"),
        "| 改内容拒绝:", changed.get("reason")))
    sim.run(45.0)
    return save_run("partition", sim, coord, terms, sizes, topics, required)


def scenario_reboot():
    sim, terms, coord, sizes, topics, required, initial = build_world(7)
    register(sim, coord, "G1", sizes, topics, required, initial)
    target = {
        "T1": [2, 4, 6, 8],
        "T2": [1, 3, 5, 7],
        "T3": [0, 0, 0, 0],
    }
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    # 切换中途 T2 重启：占屏未涉及，重启后凭日志重建并继续
    sim.schedule(7.0, lambda: terms["T2"].reboot())
    # 后台随后也重启：等待中的单子凭哈希链重建后续办
    sim.schedule(15.0, lambda: coord.reboot())
    sim.schedule(40.0, lambda: print(
        "双侧重启后 R1:", coord.query_relayout("R1")["state"]))
    sim.run(55.0)
    return save_run("reboot", sim, coord, terms, sizes, topics, required)


def scenario_hold_survives_reboot():
    sim, terms, coord, sizes, topics, required, initial = build_world(8)
    register(sim, coord, "G1", sizes, topics, required, initial)
    target = {
        "T1": [2, 4, 6, 8],
        "T2": [1, 3, 5, 7],
        "T3": [0, 0, 0, 0],
    }
    sim.schedule(2.0, lambda: terms["T1"].local_hold())
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    # 占屏的 T1 重启：重启不能解除占屏，固定内容保持
    sim.schedule(8.0, lambda: terms["T1"].reboot())
    sim.schedule(16.0, lambda: print(
        "重启后 T1 仍占屏:", terms["T1"].hold_status()["held"],
        terms["T1"].hold_status()["grid"]))
    sim.schedule(18.0, lambda: terms["T1"].local_release())
    sim.schedule(45.0, lambda: print(
        "解除后办结:", coord.query_relayout("R1")["state"]))
    sim.run(60.0)
    return save_run("hold_reboot", sim, coord, terms, sizes, topics, required)


def scenario_offline_hold():
    sim, terms, coord, sizes, topics, required, initial = build_world(9)
    register(sim, coord, "G1", sizes, topics, required, initial)
    # T3 与后台断联期间本地占屏、再解除，全程不依赖后台
    partition(sim, [("coordinator", "T3")], 4.0, 18.0)
    r = {}
    sim.schedule(6.0, lambda: r.update(hold=terms["T3"].local_hold()))
    sim.schedule(8.0, lambda: r.update(rel=terms["T3"].local_release()))
    target = {
        "T1": [2, 4, 6, 8],
        "T2": [1, 3, 5, 7],
        "T3": [0, 0, 0, 0],
    }
    sim.schedule(20.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    sim.schedule(45.0, lambda: print(
        "断联本地占屏/解除:", r, "| R1:",
        coord.query_relayout("R1")["state"]))
    sim.run(60.0)
    return save_run("offline_hold", sim, coord, terms, sizes, topics, required)


def scenario_with_snapshot():
    # 换版与既有跨屏截图协议并行，互不破坏
    sim, terms, coord, sizes, topics, required, initial = build_world(10)
    register(sim, coord, "G1", sizes, topics, required, initial)
    sim.schedule(2.0, lambda: coord.request_snapshot("S-before", "before"))
    target = {
        "T1": [2, 4, 6, 8],
        "T2": [1, 3, 5, 7],
        "T3": [0, 0, 0, 0],
    }
    sim.schedule(4.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    sim.schedule(12.0, lambda: coord.request_snapshot("S-after", "after"))
    sim.schedule(35.0, lambda: print(
        "截图:", sorted(coord.snapshots),
        "| 换版:", coord.query_relayout("R1")["state"]))
    sim.run(50.0)
    return save_run("with_snapshot", sim, coord, terms, sizes, topics, required)


SCENARIOS = {
    "basic": scenario_basic,
    "reject_input": scenario_reject_input,
    "no_path": scenario_no_path,
    "hold": scenario_hold,
    "hold_block": scenario_hold_block_then_release,
    "partition": scenario_partition,
    "reboot": scenario_reboot,
    "hold_reboot": scenario_hold_survives_reboot,
    "offline_hold": scenario_offline_hold,
    "with_snapshot": scenario_with_snapshot,
}


def demo():
    print("================ 安全换版端到端演示 ================")
    out, summary = scenario_basic()
    print("\n落盘目录:", out)
    print("各屏最终实际布局:", json.dumps(
        summary["actual_layouts"], ensure_ascii=False))
    print("换版单:", json.dumps(
        summary["relayout"]["orders"], ensure_ascii=False, indent=2))


def main(argv):
    which = argv[1] if len(argv) > 1 else "demo"
    if which == "demo":
        demo()
        return 0
    if which == "scenario":
        name = argv[2]
        names = list(SCENARIOS) if name == "all" else [name]
        for n in names:
            print(f"---- 场景 {n} ----")
            out, summary = SCENARIOS[n]()
            print(f"[OK] {n}: 消息 {summary['messages_sent']} "
                  f"(丢弃 {summary['messages_dropped']}) -> {out}")
        return 0
    if which == "test":
        import relayout_test
        return relayout_test.main()
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
