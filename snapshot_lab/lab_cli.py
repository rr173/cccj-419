# -*- coding: utf-8 -*-
"""
换机续做：可从终端运行的入口（离散事件模拟）。

在现有货架图模拟器之上实现整理练习的换机续做：
  - 教员用练习编号、首台终端、已有冻结截图和同形初始答题格开题；
  - 学员在负责终端交换任意两个答题格或交卷（均带操作编号，本地即时确认，
    断联也能办，恢复后幂等复制到后台）；
  - 教员按换机编号指定当前终端与目标终端，查询 waiting/done/rejected；
  - 终端或后台重启、网络分区/丢消息后，凭原编号查明或办完。

用法（全部为确定性脚本，可复跑）：
    python3 -I lab_cli.py demo
        端到端演示：开题 → 交换 → 换机（带状态）→ 目标端续做 → 交卷 → 查询

    python3 -I lab_cli.py scenario <名称>
        名称：
          basic       基本换机续做与交卷评分
          partition   断联期间本地交换/交卷，恢复后同步
          reboot      终端与后台重启后凭日志重建并续办/查询
          migrate_net 换机各阶段遭遇分区/丢失，原编号重发后办结
          reject      交卷后换机拒绝、同号改内容拒绝、一单限制、旧单失效
          backforth   办结后反复换机，包括换回曾负责的终端
          isolation   换机不影响其他练习的本地办理
          all         依次跑全部场景

    python3 -I lab_cli.py test
        运行断言式可复跑测试（退出码 0 = 全部通过）

所有输出同时落盘到 runs/lab/<场景>/，含各参与者哈希链日志与练习/换机汇总。
"""
from __future__ import annotations

import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from engine import Sim, sha256_text
from terminal import Terminal
from coordinator import Coordinator
from exercise import make_header, grade

OUT_ROOT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "runs", "lab")

MEMBERS = ["T1", "T2", "T3"]


# --------------------------------------------------------------- 测试夹具
def make_frozen_record(snap_id: str, grids: dict) -> dict:
    """用给定各屏格子构造一张与现有冻结记录同形的题面截图。"""
    members = list(grids)
    tuple_rec = {
        m: {"terminal": m, "version": 1, "grid": list(grids[m]),
            "vclock": {m: 1}, "shown_from": 0.0, "shown_to": None,
            "start_event": "INIT", "end_event": None}
        for m in members
    }
    record = {"snap_id": snap_id, "label": "lab-fixture", "frozen_at": 0.0,
              "members": members, "common_instant": 0.0,
              "intersection": {"from": 0.0, "until": 0.0},
              "tuple": tuple_rec, "witnesses": {},
              "steps_used": 0, "resample_history": []}
    record["frozen_hash"] = sha256_text(json.dumps(
        {k: v for k, v in record.items() if k != "frozen_hash"},
        sort_keys=True, ensure_ascii=False))
    return record


def build_world(seed: int = 20261203, grids=None):
    sim = Sim(f"lab-{seed}", seed=seed)
    terms = {t: Terminal(sim, t, grid_size=6) for t in MEMBERS}
    coord = Coordinator(sim, MEMBERS)
    if grids is None:
        # 三屏共 18 格；初始答题格故意是原图的一个排列（学员需整理）
        grids = {
            "T1": [1, 2, 3, 1, 2, 3],
            "T2": [4, 5, 6, 4, 5, 6],
            "T3": [7, 8, 9, 7, 8, 9],
        }
    frozen = make_frozen_record("SNAP-lab", grids)
    return sim, terms, coord, frozen


def open_ex(sim, coord, frozen, ex_id, first, initial, at=1.0):
    header = make_header(ex_id, frozen, initial)
    sim.schedule(at, lambda: coord.open_exercise(ex_id, header, first))
    return header


def initial_for(frozen):
    """同形初始答题格：把原图整体循环错位一格（等长、可通过若干交换复原）。"""
    from exercise import build_originals
    originals = build_originals(frozen, [tuple(x) for x in
                                         __import__("exercise").build_cell_order(frozen)])
    ans = list(originals)
    ans = ans[1:] + ans[:1]
    return ans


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


def run_until_idle(sim, until=120.0):
    """推进到没有事件或到达上限。"""
    sim.run(until=until)


# --------------------------------------------------------------- 结果落盘
def save_run(name, sim, coord, terms, extra=None):
    out = os.path.join(OUT_ROOT, name)
    os.makedirs(out, exist_ok=True)
    for actor in sim.actors.values():
        actor.log("simulation_end", {"end_time": round(sim.now, 4)})
        with open(os.path.join(out, f"journal_{actor.aid}.jsonl"),
                  "w", encoding="utf-8") as f:
            for e in actor.journal:
                f.write(json.dumps(e, sort_keys=True,
                                   ensure_ascii=False) + "\n")
    summary = {
        "scenario": name,
        "end_time": sim.stopped_at,
        "messages_sent": sim.network.sent,
        "messages_dropped": sim.network.dropped,
        "exercises": {k: coord.query_exercise(k) for k in coord.exercises},
        "migrations": {k: coord.query_migration(k) for k in coord.mig_orders},
    }
    if extra:
        summary.update(extra)
    with open(os.path.join(out, "summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2, sort_keys=True)
    return out, summary


# =========================================================== 场景定义
def scenario_basic():
    sim, terms, coord, frozen = build_world(1)
    init = initial_for(frozen)
    open_ex(sim, coord, frozen, "EX1", "T1", init)
    sim.schedule(3.0, lambda: print(
        "T1 交换#1:", terms["T1"].local_swap("EX1", "op-1", 0, 1)))
    sim.schedule(4.0, lambda: print(
        "T1 交换#2:", terms["T1"].local_swap("EX1", "EX1", 2, 3) if False
        else terms["T1"].local_swap("EX1", "op-2", 2, 3)))
    sim.schedule(6.0, lambda: coord.migrate("M1", "EX1", "T2"))
    sim.schedule(10.0, lambda: print(
        "T2 续做交换#3:", terms["T2"].local_swap("EX1", "op-3", 4, 5)))
    sim.schedule(12.0, lambda: print(
        "T1 已交出，再操作被拒:", terms["T1"].local_swap("EX1", "op-x", 0, 2)))
    sim.schedule(14.0, lambda: print(
        "T2 交卷:", terms["T2"].local_submit("EX1", "sub-1")))
    sim.schedule(16.0, lambda: print(
        "换机单查询 M1:", coord.query_migration("M1")["state"]))
    sim.run(60.0)
    return save_run("basic", sim, coord, terms)


def scenario_partition():
    sim, terms, coord, frozen = build_world(2)
    init = initial_for(frozen)
    open_ex(sim, coord, frozen, "EXP", "T1", init)
    # T1 与后台 8~20 断联：期间本地交换与交卷都要能办
    partition(sim, [("coordinator", "T1")], 8.0, 20.0)
    sim.schedule(10.0, lambda: print(
        "断联中 T1 交换:", terms["T1"].local_swap("EXP", "p-1", 0, 5)))
    sim.schedule(12.0, lambda: print(
        "断联中 T1 再交换:", terms["T1"].local_swap("EXP", "p-2", 1, 4)))
    sim.schedule(14.0, lambda: print(
        "断联中 T1 交卷:", terms["T1"].local_submit("EXP", "p-sub")))
    sim.schedule(24.0, lambda: print(
        "恢复后后台影子:", coord.query_exercise("EXP")["submission"]
        is not None))
    sim.run(60.0)
    return save_run("partition", sim, coord, terms)


def scenario_reboot():
    sim, terms, coord, frozen = build_world(3)
    init = initial_for(frozen)
    open_ex(sim, coord, frozen, "EXR", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EXR", "r-1", 0, 1))
    sim.schedule(5.0, lambda: terms["T1"].reboot())          # 终端重启
    sim.schedule(12.0, lambda: print(
        "T1 重启后查到进度:", terms["T1"].local_status("EXR")))
    sim.schedule(14.0, lambda: terms["T1"].local_swap("EXR", "r-2", 2, 3))
    sim.schedule(18.0, lambda: coord.migrate("MR", "EXR", "T3"))
    sim.schedule(26.0, lambda: coord.reboot())               # 后台重启
    sim.schedule(34.0, lambda: print(
        "后台重启后查换机单 MR:", coord.query_migration("MR")))
    sim.schedule(36.0, lambda: print(
        "T3 续做并交卷:", terms["T3"].local_submit("EXR", "r-sub")))
    sim.run(80.0)
    return save_run("reboot", sim, coord, terms)


def scenario_migrate_net():
    sim, terms, coord, frozen = build_world(4)
    init = initial_for(frozen)
    open_ex(sim, coord, frozen, "EXN", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EXN", "n-1", 0, 1))
    # 换机 begin 阶段分区
    partition(sim, [("coordinator", "T1")], 5.0, 12.0)
    sim.schedule(6.0, lambda: coord.migrate("MN", "EXN", "T2"))
    # install 阶段目标侧分区
    partition(sim, [("coordinator", "T2")], 14.0, 20.0)
    sim.schedule(26.0, lambda: print(
        "同号同内容重送换机单:", coord.migrate("MN", "EXN", "T2")))
    sim.schedule(30.0, lambda: print(
        "换机单状态:", coord.query_migration("MN")["state"]))
    sim.schedule(32.0, lambda: print(
        "目标端续做:", terms["T2"].local_swap("EXN", "n-2", 2, 3)))
    sim.run(80.0)
    return save_run("migrate_net", sim, coord, terms)


def scenario_reject():
    sim, terms, coord, frozen = build_world(5)
    init = initial_for(frozen)
    open_ex(sim, coord, frozen, "EXJ", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EXJ", "j-1", 0, 1))
    sim.schedule(4.0, lambda: print(
        "同编号改内容拒绝:",
        terms["T1"].local_swap("EXJ", "j-1", 2, 3)["reason"]))
    sim.schedule(6.0, lambda: terms["T1"].local_submit("EXJ", "j-sub"))
    sim.schedule(9.0, lambda: coord.migrate("MJ1", "EXJ", "T2"))
    sim.schedule(11.0, lambda: print(
        "交卷后换机拒绝:",
        coord.query_migration("MJ1")["state"],
        coord.query_migration("MJ1").get("reason")))
    sim.schedule(11.0, lambda: print(
        "交卷只能一次:", terms["T1"].local_submit("EXJ", "j-sub2")
        .get("reason", "idempotent_or_fixed")))
    # 另一练习用于测一单限制与旧单失效
    open_ex(sim, coord, frozen, "EXK", "T1", init, at=12.0)
    sim.schedule(15.0, lambda: coord.migrate("MK1", "EXK", "T2"))
    sim.schedule(15.5, lambda: print(
        "同一练习第二单被拒:",
        coord.migrate("MK2", "EXK", "T3")["reason"]))
    sim.schedule(24.0, lambda: print(
        "办结后再换机（换回 T1）:",
        coord.migrate("MK3", "EXK", "T1")["state"]))
    sim.schedule(32.0, lambda: print(
        "旧单同号改内容拒绝:",
        coord.migrate("MK1", "EXK", "T3")["reason"]))
    sim.run(80.0)
    return save_run("reject", sim, coord, terms)


def scenario_backforth():
    sim, terms, coord, frozen = build_world(6)
    init = initial_for(frozen)
    open_ex(sim, coord, frozen, "EXB", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EXB", "b-1", 0, 1))
    chain = [("MB1", "T2", 6.0), ("MB2", "T3", 14.0),
             ("MB3", "T1", 22.0), ("MB4", "T2", 30.0)]
    for oid, tgt, at in chain:
        sim.schedule(at, lambda oid=oid, tgt=tgt: coord.migrate(oid, "EXB", tgt))
    sim.schedule(38.0, lambda: print(
        "换回再换出后 T2 续做:",
        terms["T2"].local_swap("EXB", "b-2", 2, 3)))
    sim.schedule(40.0, lambda: print(
        "各单查询:", {o: coord.query_migration(o)["state"]
                      for o, _, _ in chain}))
    sim.run(90.0)
    return save_run("backforth", sim, coord, terms)


def scenario_isolation():
    sim, terms, coord, frozen = build_world(7)
    init = initial_for(frozen)
    open_ex(sim, coord, frozen, "EXA", "T1", init, at=1.0)
    open_ex(sim, coord, frozen, "EXC", "T2", init, at=1.2)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EXA", "a-1", 0, 1))
    sim.schedule(3.2, lambda: terms["T2"].local_swap("EXC", "c-1", 1, 2))
    sim.schedule(6.0, lambda: coord.migrate("MA", "EXA", "T3"))
    # EXA 换机期间 EXC 在 T2 上不受影响继续办理
    sim.schedule(8.0, lambda: print(
        "换机期间另一练习照常:",
        terms["T2"].local_swap("EXC", "c-2", 3, 4)["accepted"]))
    sim.schedule(16.0, lambda: print(
        "EXA 已在 T3，EXC 仍在 T2:",
        coord.query_exercise("EXA")["owner"],
        coord.query_exercise("EXC")["owner"]))
    sim.run(60.0)
    return save_run("isolation", sim, coord, terms)


SCENARIOS = {
    "basic": scenario_basic,
    "partition": scenario_partition,
    "reboot": scenario_reboot,
    "migrate_net": scenario_migrate_net,
    "reject": scenario_reject,
    "backforth": scenario_backforth,
    "isolation": scenario_isolation,
}


def demo():
    print("================ 换机续做端到端演示 ================")
    out, summary = scenario_basic()
    print("\n落盘目录:", out)
    print(json.dumps(summary["exercises"], ensure_ascii=False, indent=2))
    print("换机单:", json.dumps(summary["migrations"], ensure_ascii=False, indent=2))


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
        import lab_test
        return lab_test.main()
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
