# -*- coding: utf-8 -*-
"""
教具预约/分窗领取：可复跑离散事件场景入口（演示 + 场景 + 断言测试）。

学员交卷后到培训室不同窗口领取下一堂实操课教具。本入口在现有模拟器
（可分区/丢消息网络、可靠 RPC、哈希链持久日志、各终端独立持久状态、
无共享数据库）之上实现整套预约、分窗领取：

  - 教员登记各终端窗口的起始库存（窗口本机为权威，后台持影子余量）；
  - 后台登记交卷申请（整套物品需求，每项正整数件），按预约号发起预约；
    同号同内容幂等、改内容拒绝，一份交卷只能成功预约一次；
  - 只有整套所需库存都留足才逐窗口确认预留，库存不足整单拒绝且不占库存；
    窗口暂时无法确认时单子等待，通信恢复后续办；
  - 窗口收到发放确认后，即使与后台断联也能按预约发放，允许分次领取，
    每次带窗口操作号、指定物品和件数，整次满足才确认，结果本机固定、
    重启有效，恢复后幂等补齐到后台；
  - 教员可取消已确认预约：窗口收回未领部分后该库存立即可用于新预约，
    已发物品仍记原预约，超时不推定失联窗口已收回；
  - 按预约号查预约结果、各窗口已发/已收回件数与待确认窗口。

用法：
    python3 -I reserve_cli.py demo
    python3 -I reserve_cli.py scenario <名称|all>
    python3 -I reserve_cli.py test

所有输出落盘 runs/reserve/<场景>/，含各参与者哈希链日志与汇总。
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
    os.path.dirname(os.path.abspath(__file__)), "runs", "reserve")

MEMBERS = ["T1", "T2", "T3"]

# 默认起始库存：三个窗口各放若干教具
DEFAULT_STOCK = {
    "T1": {"glove": 5, "manual": 3, "probe": 2},
    "T2": {"glove": 4, "manual": 6, "probe": 3},
    "T3": {"glove": 2, "manual": 2, "probe": 5, "meter": 4},
}


# --------------------------------------------------------------- 世界构造
def build_world(seed: int = 20261204, members=None, stock=None):
    members = list(members or MEMBERS)
    sim = Sim(f"reserve-{seed}", seed=seed)
    terms = {t: Terminal(sim, t, grid_size=4) for t in members}
    coord = Coordinator(sim, members)
    stock = stock or DEFAULT_STOCK
    return sim, terms, coord, members, stock


def register_all_stock(coord, members, stock, at=1.0):
    for t in members:
        sim = coord.sim
        sim.schedule(at, lambda t=t: coord.register_window_stock(
            t, stock[t]))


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


def save_run(name, sim, coord, terms, members, extra=None):
    out = os.path.join(OUT_ROOT, name)
    os.makedirs(out, exist_ok=True)
    for actor in sim.actors.values():
        if not any(e["type"] == "simulation_end" for e in actor.journal):
            actor.log("simulation_end", {"end_time": round(sim.now, 4)})
        with open(os.path.join(out, f"journal_{actor.aid}.jsonl"),
                  "w", encoding="utf-8") as f:
            for e in actor.journal:
                f.write(json.dumps(e, sort_keys=True,
                                   ensure_ascii=False) + "\n")
    spec = {
        "window_stock": {w: coord.query_window_stock(w) for w in members},
        "applications": {a: dict(rec) for a, rec in
                         coord.applications.items()},
        "reservations": {r: coord.query_reservation(r)
                         for r in coord.reservations},
        "cancels": {c: coord.query_cancel(c)
                    for c in coord.cancel_orders},
        "window_views": {t: terms[t].window_stock_status() for t in members},
    }
    if extra:
        spec.update(extra)
    with open(os.path.join(out, "reserve_summary.json"),
              "w", encoding="utf-8") as f:
        json.dump(spec, f, ensure_ascii=False, indent=2, sort_keys=True)
    summary = {
        "scenario": name, "end_time": sim.stopped_at,
        "messages_sent": sim.network.sent,
        "messages_dropped": sim.network.dropped,
        "reserve": spec,
    }
    with open(os.path.join(out, "summary.json"),
              "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2, sort_keys=True)
    return out, summary


# =========================================================== 场景定义
def scenario_basic():
    """登记库存 → 登记申请 → 预约确认 → 分次领取 → 查询全链路。"""
    sim, terms, coord, members, stock = build_world(1)
    register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "APP1", {"glove": 3, "manual": 2, "probe": 1}))
    sim.schedule(4.0, lambda: print(
        "预约 R1:", coord.reserve("R1", "APP1")))
    sim.schedule(12.0, lambda: print(
        "R1 查询:", coord.query_reservation("R1")["state"],
        coord.query_reservation("R1")["allocation"]))
    # 在 T1 分两次领取
    sim.schedule(14.0, lambda: print(
        "T1 领取#1:", terms["T1"].local_claim("R1", "c1", "glove", 2)))
    sim.schedule(15.0, lambda: print(
        "T1 领取#2:", terms["T1"].local_claim("R1", "c2", "glove", 1)))
    sim.schedule(26.0, lambda: print(
        "后台 R1 已发:", coord.query_reservation("R1")["issued"]))
    sim.run(40.0)
    return save_run("basic", sim, coord, terms, members)


def scenario_insufficient():
    """库存不足整单拒绝，拒绝后不占用任何库存，新预约仍可成功。"""
    sim, terms, coord, members, stock = build_world(2)
    register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "APP-BIG", {"glove": 100, "meter": 1}))
    r = {}
    sim.schedule(4.0, lambda: r.update(coord.reserve("RBAD", "APP-BIG")))
    # 正常申请：拒绝单未占库存，这份应能成功
    sim.schedule(4.5, lambda: coord.register_application(
        "APP-OK", {"glove": 2, "manual": 1}))
    ok = {}
    sim.schedule(5.0, lambda: ok.update(coord.reserve("ROK", "APP-OK")))
    sim.schedule(20.0, lambda: print(
        "不足单:", r.get("state"), r.get("reason"),
        "| 正常单:", ok.get("state"),
        coord.query_reservation("ROK")["state"]))
    sim.run(35.0)
    return save_run("insufficient", sim, coord, terms, members,
                    extra={"rejected": r, "accepted": ok})


def scenario_offline_claim():
    """窗口确认预约后与后台断联，仍可离线领取，恢复后补齐。"""
    sim, terms, coord, members, stock = build_world(3)
    register_all_stock(coord, members, stock)
    # 手套要 9 只：T1 有 5、T2 有 4，必然分跨 T1/T2 两个窗口
    sim.schedule(3.0, lambda: coord.register_application(
        "APP-OFF", {"glove": 9, "probe": 2}))
    sim.schedule(4.0, lambda: coord.reserve("ROFF", "APP-OFF"))
    # T2 断联：它持有 4 只手套的预留，离线期间照常发放
    partition(sim, [("coordinator", "T2")], 10.0, 26.0)
    offline = {}
    sim.schedule(13.0, lambda: offline.update(
        a=terms["T2"].local_claim("ROFF", "oc1", "glove", 2)))
    sim.schedule(15.0, lambda: offline.update(
        b=terms["T2"].local_claim("ROFF", "oc2", "glove", 2)))
    # 断联期间后台查询滞后：还看不到 T2 的离线领取
    sim.schedule(18.0, lambda: offline.update(
        backend_during=coord.query_reservation("ROFF")["issued"].get("T2")))
    sim.schedule(34.0, lambda: print(
        "恢复后后台补齐 T2 已发:",
        coord.query_reservation("ROFF")["issued"].get("T2"),
        "| 离线领取:", offline.get("a", {}).get("accepted"),
        offline.get("b", {}).get("accepted")))
    sim.run(45.0)
    return save_run("offline_claim", sim, coord, terms, members,
                    extra={"offline": offline})


def scenario_cancel():
    """取消已确认预约：窗口收回未领部分，库存立即可用于新预约。"""
    sim, terms, coord, members, stock = build_world(4)
    register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "APP-C", {"glove": 6, "manual": 4}))
    sim.schedule(4.0, lambda: coord.reserve("RC", "APP-C"))
    # 先在 T1 领走 2 只手套（已发不收）
    sim.schedule(12.0, lambda: terms["T1"].local_claim(
        "RC", "cc1", "glove", 2))
    sim.schedule(20.0, lambda: print(
        "取消 X1:", coord.cancel_reservation("X1", "RC")))
    # 新预约要用到刚收回的库存
    sim.schedule(22.0, lambda: coord.register_application(
        "APP-C2", {"glove": 6, "manual": 4}))
    new = {}
    sim.schedule(30.0, lambda: new.update(coord.reserve("RC2", "APP-C2")))
    sim.schedule(45.0, lambda: print(
        "RC 已取消:", coord.query_reservation("RC")["state"],
        "| 新预约 RC2:", coord.query_reservation("RC2")["state"],
        "| 取消单:", coord.query_cancel("X1")["state"]))
    sim.run(55.0)
    return save_run("cancel", sim, coord, terms, members,
                    extra={"new_reservation": new})


def scenario_cancel_partial_offline():
    """一个窗口失联时取消：在线窗口收回的库存立即可用，失联窗口不推定收回。"""
    sim, terms, coord, members, stock = build_world(5)
    register_all_stock(coord, members, stock)
    # 仪表 meter 只有 T3 有 4 个，必须由 T3 留货；手套跨 T1/T2
    sim.schedule(3.0, lambda: coord.register_application(
        "APP-P", {"glove": 8, "meter": 2}))
    sim.schedule(4.0, lambda: coord.reserve("RP", "APP-P"))
    sim.schedule(12.0, lambda: terms["T1"].local_claim(
        "RP", "pc1", "glove", 1))
    # T3 长时间断联：它持有的 meter 收回确认无法及时回来
    partition(sim, [("coordinator", "T3")], 16.0, 40.0)
    sim.schedule(18.0, lambda: coord.cancel_reservation("XP", "RP"))
    # 用 T1/T2 在线窗口已收回的手套立刻再约（不依赖失联的 T3）
    sim.schedule(20.0, lambda: coord.register_application(
        "APP-P2", {"glove": 3, "manual": 2}))
    new = {}
    sim.schedule(24.0, lambda: new.update(coord.reserve("RP2", "APP-P2")))
    sim.schedule(34.0, lambda: print(
        "T3 失联中取消单状态:", coord.query_cancel("XP")["state"],
        "| 已 ACK 窗口:", coord.query_cancel("XP")["ack_windows"],
        "| 新预约:", coord.query_reservation("RP2")["state"]))
    sim.schedule(50.0, lambda: print(
        "T3 恢复后取消单:", coord.query_cancel("XP")["state"],
        "| RP:", coord.query_reservation("RP")["state"],
        "| RP 收回:", coord.query_reservation("RP")["released"]))
    sim.run(60.0)
    return save_run("cancel_partial", sim, coord, terms, members,
                    extra={"new_reservation": new})


def scenario_reboot():
    """窗口与后台分别重启：发放/收回结果固定，等待单续办，查询可补齐。"""
    sim, terms, coord, members, stock = build_world(6)
    register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "APP-RB", {"glove": 4, "manual": 3, "probe": 2}))
    sim.schedule(4.0, lambda: coord.reserve("RRB", "APP-RB"))
    sim.schedule(12.0, lambda: terms["T1"].local_claim(
        "RRB", "rb1", "glove", 2))
    sim.schedule(15.0, lambda: terms["T1"].reboot())     # 窗口重启
    sim.schedule(24.0, lambda: print(
        "T1 重启后同号重送:",
        terms["T1"].local_claim("RRB", "rb1", "glove", 2)))
    sim.schedule(26.0, lambda: coord.reboot())           # 后台重启
    sim.schedule(40.0, lambda: print(
        "后台重启后 RRB:", coord.query_reservation("RRB")["state"],
        "| T1 已发:", coord.query_reservation("RRB")["issued"].get("T1")))
    sim.schedule(42.0, lambda: print(
        "T1 重启后继续领取:",
        terms["T1"].local_claim("RRB", "rb2", "manual", 1)))
    sim.run(60.0)
    return save_run("reboot", sim, coord, terms, members)


def scenario_idempotency():
    """预约/取消/领取编号的幂等与改内容拒绝。"""
    sim, terms, coord, members, stock = build_world(7)
    register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "APP-ID", {"glove": 2, "manual": 1}))
    r1, r2, r3 = {}, {}, {}
    sim.schedule(4.0, lambda: r1.update(coord.reserve("RID", "APP-ID")))
    sim.schedule(4.5, lambda: r2.update(coord.reserve("RID", "APP-ID")))
    # 同号改内容（换申请号）拒绝
    sim.schedule(5.0, lambda: coord.register_application(
        "APP-ID2", {"glove": 1}))
    sim.schedule(5.5, lambda: r3.update(
        coord.reserve("RID", "APP-ID2")))
    # 一份交卷只能成功预约一次
    again = {}
    sim.schedule(6.0, lambda: again.update(
        coord.reserve("RID2", "APP-ID")))
    # 领取操作号：同号同内容幂等、改内容拒绝
    c1, c2, c3 = {}, {}, {}
    sim.schedule(14.0, lambda: c1.update(
        terms["T1"].local_claim("RID", "k1", "glove", 1)))
    sim.schedule(15.0, lambda: c2.update(
        terms["T1"].local_claim("RID", "k1", "glove", 1)))
    sim.schedule(16.0, lambda: c3.update(
        terms["T1"].local_claim("RID", "k1", "glove", 2)))
    sim.schedule(30.0, lambda: print(
        "预约重送幂等:", r2.get("idempotent"),
        "| 同号改内容:", r3.get("reason"),
        "| 一申请一次:", again.get("reason"),
        "| 领取幂等:", c2.get("idempotent"),
        "| 领取改内容:", c3.get("reason")))
    sim.run(45.0)
    return save_run("idempotency", sim, coord, terms, members, extra={
        "resv_replay": r2, "resv_conflict": r3,
        "one_shot": again, "claim_replay": c2, "claim_conflict": c3})


def scenario_waiting():
    """窗口暂时无法确认（分区）时预约等待，恢复后自动确认办结。"""
    sim, terms, coord, members, stock = build_world(8)
    register_all_stock(coord, members, stock)
    # 手册要 10 本：T1 有 3、T2 有 6、T3 有 2，必然分跨三个窗口
    sim.schedule(3.0, lambda: coord.register_application(
        "APP-W", {"manual": 10}))
    # T2 在预约发起前后断联：它那份确认要等恢复，单子保持 waiting
    partition(sim, [("coordinator", "T2")], 5.0, 22.0)
    sim.schedule(6.0, lambda: coord.reserve("RW", "APP-W"))
    sim.schedule(12.0, lambda: print(
        "T2 断联中 RW:", coord.query_reservation("RW")["state"],
        "| 待确认窗口:", coord.query_reservation("RW")["pending_windows"]))
    sim.schedule(34.0, lambda: print(
        "恢复后 RW:", coord.query_reservation("RW")["state"],
        "| 待确认:", coord.query_reservation("RW")["pending_windows"]))
    sim.run(45.0)
    return save_run("waiting", sim, coord, terms, members)


def scenario_isolation():
    """多预约/多窗口互不干扰，库存按窗口独立核算。"""
    sim, terms, coord, members, stock = build_world(9)
    register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "A1", {"glove": 2}))
    sim.schedule(3.2, lambda: coord.register_application(
        "A2", {"probe": 2}))
    sim.schedule(4.0, lambda: coord.reserve("S1", "A1"))
    sim.schedule(4.2, lambda: coord.reserve("S2", "A2"))
    sim.schedule(16.0, lambda: print(
        "两份预约分别确认:",
        coord.query_reservation("S1")["state"],
        coord.query_reservation("S2")["state"]))
    sim.schedule(18.0, lambda: terms["T1"].local_claim(
        "S1", "i1", "glove", 2))
    sim.run(35.0)
    return save_run("isolation", sim, coord, terms, members)


SCENARIOS = {
    "basic": scenario_basic,
    "insufficient": scenario_insufficient,
    "offline_claim": scenario_offline_claim,
    "cancel": scenario_cancel,
    "cancel_partial": scenario_cancel_partial_offline,
    "reboot": scenario_reboot,
    "idempotency": scenario_idempotency,
    "waiting": scenario_waiting,
    "isolation": scenario_isolation,
}


def demo():
    print("================ 教具预约/分窗领取端到端演示 ================")
    out, summary = scenario_basic()
    print("\n落盘目录:", out)
    print(json.dumps(summary["reserve"]["reservations"],
                     ensure_ascii=False, indent=2))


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
        import reserve_test
        return reserve_test.main()
    print(__doc__)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv))
