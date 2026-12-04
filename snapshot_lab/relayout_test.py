# -*- coding: utf-8 -*-
"""
安全换版可复跑断言测试（纯离散事件模拟，确定性，可重复运行）。

覆盖题目约束：
  1. 登记校验：卡-主题、当前布局、必讲主题；非法登记被拒
  2. 规划器纯函数：可行路径全程满足 I1/I2；无空格对换无路；备用卡破局；
     占屏冻结下只动其余屏；占屏挡住 vs 根本无路的区分
  3. 正常换版办结：各屏实际显示目标布局，每步只动一屏，中间布局全合法
  4. 非法输入明确拒绝且原布局不变（重复卡、缺必讲主题、未登记备用卡、未知组）
  5. 无占屏也无合法路径时拒绝，原布局保持
  6. 一组一次一单；同号同内容幂等、同号改内容拒绝；按原编号查 waiting/done/rejected
  7. 占屏：本机先确认优先；占屏期间写入被挡；固定其余屏仍有路径则可办结
  8. 占屏一时挡住全部路径 -> 原单等待，解除后继续并办结
  9. 断联期间本地占屏/解除可办；分区恢复后换版办结
 10. 终端/后台分别重启：占屏重启不解除；等待单重启后凭日志续办办结
 11. 过期消息不能让屏幕退回旧中间布局（步数幂等/乱序重放）
 12. 与既有截图协议并行不破坏；第三方审计 relayout_audit 全程通过

用法：python3 -I relayout_test.py   （退出码 0 = 全部通过）
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from relayout import (
    EMPTY, joint_legal, plan_path, validate_order_input,
    validate_registration, explain_blockage,
)
import relayout_cli as cli
import relayout_audit

PASS = 0
FAIL = 0


def check(cond, msg):
    global PASS, FAIL
    if cond:
        PASS += 1
    else:
        FAIL += 1
        print(f"  [断言失败] {msg}")


def audit(sim_name, sim, coord, terms, sizes, topics, required):
    out, _ = cli.save_run(sim_name, sim, coord, terms, sizes, topics, required)
    spec_path = os.path.join(out, "relayout_summary.json")
    import json
    with open(spec_path, encoding="utf-8") as f:
        spec = json.load(f)
    report = relayout_audit.audit_scenario(out, spec)
    check(not report["violations"], f"{sim_name}: 第三方审计无违规")
    return out, report


# ----------------------------------------------------------- 1. 登记校验
def test_registration_validation():
    members = ["T1", "T2"]
    sizes = {"T1": 2, "T2": 2}
    topics = {1: "A", 2: "B"}
    ok_layout = {"T1": [1, 0], "T2": [2, 0]}
    check(validate_registration(members, sizes, topics, ["A", "B"],
                                ok_layout) is None, "合法登记通过")
    # 成员与布局不匹配
    check(validate_registration(["T1"], sizes, topics, ["A"], ok_layout)
          == "member_layout_mismatch", "成员不匹配拒绝")
    # 当前布局全组重复卡
    dup = {"T1": [1, 0], "T2": [1, 0]}
    check(validate_registration(members, sizes, topics, ["A"], dup)
          == "current_layout_illegal", "当前布局重复卡拒绝")
    # 必讲主题无任何卡
    check(validate_registration(members, sizes, topics, ["Z"], ok_layout)
          == "required_topic_has_no_card", "必讲主题无卡拒绝")
    # 未登记卡
    bad_card = {"T1": [9, 0], "T2": [2, 0]}
    check(validate_registration(members, sizes, topics, ["A"], bad_card)
          == "card_not_registered", "未登记卡拒绝")
    # 长度不符
    wrong_len = {"T1": [1], "T2": [2, 0]}
    check(validate_registration(members, sizes, topics, ["A"], wrong_len)
          == "layout_length_mismatch", "布局格数不符拒绝")


# ----------------------------------------------------------- 2. 规划器
def test_planner():
    members = ["T1", "T2"]
    sizes = {"T1": 2, "T2": 2}
    topics = {1: "A", 2: "A", 3: "B", 4: "B"}
    req = ["A", "B"]
    origin = {"T1": [1, 3], "T2": [2, 4]}
    target = {"T1": [2, 4], "T2": [1, 3]}
    path, reason = plan_path(members, sizes, topics, req, origin, target, [])
    check(reason is None and path[0] == {t: tuple(origin[t]) for t in members}
          and path[-1] == {t: tuple(target[t]) for t in members},
          "规划路径起终点正确")
    # 每步只动一屏，且每个中间布局都合法
    for a, b in zip(path, path[1:]):
        changed = [t for t in members if a[t] != b[t]]
        check(len(changed) == 1, "每步恰好一屏改变")
    check(all(joint_legal(st, topics, req) for st in path),
          "路径上每个组布局满足 I1/I2")
    # 全系统无空格：每个必讲主题仅一张卡，且全部格子占满。
    # 移动任一卡都会让它的必讲主题暂时无卡可见 -> 不存在合法路径。
    s_full = {"T1": 2, "T2": 2}
    topics_one = {1: "A", 2: "B", 3: "C", 4: "D"}
    req_one = ["A", "B", "C", "D"]
    o_full = {"T1": [1, 2], "T2": [3, 4]}
    t_full = {"T1": [3, 4], "T2": [1, 2]}
    _, r2 = plan_path(members, s_full, topics_one, req_one,
                      o_full, t_full, [])
    check(r2 == "no_feasible_path", "全满且每主题仅一卡时移动无路")
    # 有空格缓冲 + 同主题多张卡：清空整屏仍保持必讲主题可见，有路
    s_hole = {"T1": 3, "T2": 3}
    topics_dup = {1: "A", 2: "B", 3: "A", 4: "B"}
    o_hole = {"T1": [1, 2, 0], "T2": [3, 4, 0]}
    t_hole = {"T1": [3, 4, 0], "T2": [1, 2, 0]}
    p_h, r_h = plan_path(members, s_hole, topics_dup, ["A", "B"],
                         o_hole, t_hole, [])
    check(r_h is None and p_h[-1] == {t: tuple(t_hole[t]) for t in members},
          "存在空格缓冲且同主题多卡时整体对换有路")
    # 备用卡破局：给无路场景补同主题备用卡后可规划
    topics_spare = {**topics_one, 5: "A", 6: "B", 7: "C", 8: "D"}
    p3, r3 = plan_path(members, {"T1": 3, "T2": 3}, topics_spare, req_one,
                       {"T1": [1, 2, 0], "T2": [3, 4, 0]},
                       {"T1": [3, 4, 0], "T2": [1, 2, 0]}, [5, 6, 7, 8])
    check(r3 is None, "备用卡提供同主题接力后有路")
    # 占屏冻结：只动其余屏
    target3 = {"T1": [1, 3], "T2": [2, 0]}
    p4, r4 = plan_path(members, sizes, topics, req, origin, target3, [],
                       held={"T1": [1, 3]})
    check(r4 is None and all(st["T1"] == (1, 3) for st in p4),
          "占屏终端在路径中保持冻结")
    # 占屏挡住 vs 根本无路
    r5 = explain_blockage(members, sizes, topics, req, origin, target, [],
                          {"T1": [1, 3]})
    check(r5 == "blocked_by_hold", "占屏一时挡住判定为等待")
    r6 = explain_blockage(members, s_full, topics_one, req_one,
                          o_full, t_full, [], None)
    check(r6 == "no_feasible_path", "无占屏也无路判定为根本无路")
    # 占屏漂移
    _, r7 = plan_path(members, sizes, topics, req, origin, target, [],
                      held={"T1": [9, 9]})
    check(r7 == "held_layout_drift", "占屏内容与实际不符被识别")


# ------------------------------------------------- 3. 正常换版端到端办结
def test_basic_relayout():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(201)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    target = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7],
              "T3": [0, 0, 0, 0]}
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    sim.run(40.0)
    q = coord.query_relayout("R1")
    check(q["state"] == "done", "换版单办结")
    for t in cli.MEMBERS:
        check(list(terms[t].grid) == target[t],
              f"{t} 实际显示目标布局")
    # 各终端的换版上屏事件序列里每步只动一屏（由审计覆盖中间布局合法性）
    audit("t_basic", sim, coord, terms, sizes, topics, required)


# ------------------------------------------------- 4. 非法输入拒绝且不变
def test_reject_illegal_input():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(202)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    before = {t: list(terms[t].grid) for t in cli.MEMBERS}
    results = {}
    bad_dup = {"T1": [1, 1, 5, 7], "T2": [2, 4, 6, 8], "T3": [0, 0, 0, 0]}
    sim.schedule(3.0, lambda: results.update(
        dup=coord.submit_relayout("RB1", "G1", bad_dup, [])))
    bad_topic = {"T1": [1, 3, 5, 2], "T2": [4, 6, 0, 0], "T3": [0, 0, 0, 0]}
    sim.schedule(3.5, lambda: results.update(
        topic=coord.submit_relayout("RB2", "G1", bad_topic, [])))
    good = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7], "T3": [0, 0, 0, 0]}
    sim.schedule(4.0, lambda: results.update(
        spare=coord.submit_relayout("RB3", "G1", good, [99])))
    sim.schedule(4.5, lambda: results.update(
        unknown=coord.submit_relayout("RB4", "NOPE", good, [])))
    sim.run(20.0)
    check(results["dup"]["state"] == "rejected"
          and results["dup"]["reason"] == "target_layout_illegal",
          "全组重复卡目标拒绝")
    check(results["topic"]["state"] == "rejected"
          and results["topic"]["reason"] == "target_layout_illegal",
          "缺必讲主题目标拒绝")
    check(results["spare"]["reason"] == "spare_not_registered",
          "未登记备用卡拒绝")
    check(results["unknown"]["reason"] == "unknown_group", "未知组拒绝")
    check(all(list(terms[t].grid) == before[t] for t in cli.MEMBERS),
          "拒绝后原布局保持不变")
    for oid in ("RB1", "RB2", "RB3", "RB4"):
        check(coord.query_relayout(oid)["state"] == "rejected",
              f"拒绝单 {oid} 可按原编号查明")


# ------------------------------------------------- 5. 无合法路径拒绝
def test_no_feasible_path():
    sim = __import__("engine").Sim("np", seed=203)
    from terminal import Terminal
    from coordinator import Coordinator
    members = ["T1", "T2"]
    terms = {t: Terminal(sim, t, grid_size=2) for t in members}
    coord = Coordinator(sim, members)
    # 四个必讲主题各仅一张卡，4 格全满；整体对换必然让某主题中途消失
    topics = {1: "A", 2: "B", 3: "C", 4: "D"}
    required = ["A", "B", "C", "D"]
    initial = {"T1": [1, 2], "T2": [3, 4]}
    for t in members:
        terms[t].change_display(initial[t], reason="init")
    sizes = {"T1": 2, "T2": 2}
    sim.schedule(1.0, lambda: coord.register_relayout_group(
        "GN", members, sizes, topics, required, initial))
    target = {"T1": [3, 4], "T2": [1, 2]}
    res = {}
    sim.schedule(3.0, lambda: res.update(
        coord.submit_relayout("RN", "GN", target, [])))
    sim.run(20.0)
    check(res["state"] == "rejected"
          and res["reason"] == "no_feasible_path", "无合法路径明确拒绝")
    check(list(terms["T1"].grid) == [1, 2]
          and list(terms["T2"].grid) == [3, 4], "无路拒绝后原布局保持")
    audit("t_no_path", sim, coord, terms, sizes, topics, required)


# ------------------------------ 6. 一组一单 + 同号幂等/改内容 + 查询
def test_idempotency_and_one_order():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(204)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    target = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7],
              "T3": [0, 0, 0, 0]}
    first = {}
    sim.schedule(3.0, lambda: first.update(
        coord.submit_relayout("R1", "G1", target, [])))
    second = {}
    sim.schedule(3.5, lambda: second.update(
        coord.submit_relayout("R2", "G1", target, [])))
    again = {}
    sim.schedule(4.0, lambda: again.update(
        coord.submit_relayout("R1", "G1", target, [])))
    changed = {}
    sim.schedule(4.5, lambda: changed.update(
        coord.submit_relayout("R1", "G1", target, [1])))
    sim.run(40.0)
    check(first["state"] == "waiting", "首单受理为 waiting")
    check(second["reason"] == "another_order_in_flight", "一组一次只办一单")
    check(again.get("idempotent") is True
          and again["state"] == "waiting", "在途同号同内容重送返回同一单")
    # 办结后同号同内容仍返回同一单（done），改内容拒绝
    done_again = coord.submit_relayout("R1", "G1", target, [])
    check(done_again.get("idempotent") is True
          and done_again["state"] == "done", "办结后同号重送仍返回同一单")
    check(changed["state"] == "rejected"
          and changed["reason"] == "order_id_content_conflict",
          "同号改内容拒绝")
    check(coord.query_relayout("R1")["state"] == "done",
          "按原编号查到办结")


# ------------------------------------------------- 7. 占屏：本机优先
def test_hold_priority():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(205)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    # T1 目标就是其当前内容：占住 T1 后只切换 T2，仍有路径可办结
    target = {"T1": [1, 3, 5, 7], "T2": [2, 4, 6, 8],
              "T3": [0, 0, 0, 0]}
    sim.schedule(2.0, lambda: terms["T1"].local_hold())
    # 占屏后外部改图也必须被挡
    sim.schedule(2.5, lambda: terms["T1"].change_display([9, 9, 9, 9],
                                                         reason="backend"))
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    sim.run(40.0)
    check(list(terms["T1"].grid) == initial["T1"],
          "占屏终端内容固定，外部写入与换版写入都被挡")
    check(terms["T1"].hold_status()["held"] is True, "仍处于占屏")
    # 其余屏到达各自目标
    check(list(terms["T2"].grid) == target["T2"]
          and list(terms["T3"].grid) == target["T3"],
          "固定 T1 后仍切换其余屏")
    check(coord.query_relayout("R1")["state"] == "done",
          "固定住当前占用屏后仍有路径，换版办结")
    audit("t_hold", sim, coord, terms, sizes, topics, required)


# --------------------------------------------- 8. 占屏挡住 -> 解除后续办
def test_hold_block_then_release():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(206)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    target = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7],
              "T3": [0, 0, 0, 0]}
    sim.schedule(2.0, lambda: terms["T1"].local_hold())
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    mid = {}
    sim.schedule(12.0, lambda: mid.update(coord.query_relayout("R1")))
    sim.schedule(15.0, lambda: terms["T1"].local_release())
    sim.run(55.0)
    check(mid["state"] == "waiting" and mid["blocked"] == "blocked_by_hold",
          "占屏挡住全部路径时原单等待")
    check(coord.query_relayout("R1")["state"] == "done",
          "解除占屏后等待单续办并办结")
    for t in cli.MEMBERS:
        check(list(terms[t].grid) == target[t], f"{t} 解除后到达目标")
    audit("t_hold_block", sim, coord, terms, sizes, topics, required)


# --------------------------------------------- 9. 断联本地占屏 + 分区恢复
def test_partition_and_offline_hold():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(207)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    cli.partition(sim, [("coordinator", "T3")], 4.0, 18.0)
    local = {}
    sim.schedule(6.0, lambda: local.update(h=terms["T3"].local_hold()))
    sim.schedule(8.0, lambda: local.update(r=terms["T3"].local_release()))
    target = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7],
              "T3": [0, 0, 0, 0]}
    # 换版途中 T2 也遭遇分区
    cli.partition(sim, [("coordinator", "T2")], 10.0, 22.0)
    sim.schedule(9.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    sim.run(60.0)
    check(local["h"]["accepted"] and local["r"]["accepted"],
          "断联期间本地占屏与解除均可办")
    check(coord.query_relayout("R1")["state"] == "done",
          "有限通信故障恢复后换版办结")
    for t in cli.MEMBERS:
        check(list(terms[t].grid) == target[t], f"{t} 恢复后到达目标")
    audit("t_partition", sim, coord, terms, sizes, topics, required)


# --------------------------------------------- 10. 重启：终端/后台/占屏
def test_reboot_resume():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(208)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    target = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7],
              "T3": [0, 0, 0, 0]}
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    sim.schedule(7.0, lambda: terms["T2"].reboot())
    sim.schedule(16.0, lambda: coord.reboot())
    sim.run(55.0)
    check(coord.query_relayout("R1")["state"] == "done",
          "终端与后台分别重启后等待单续办办结")
    for t in cli.MEMBERS:
        check(list(terms[t].grid) == target[t], f"{t} 重启后到达目标")
    audit("t_reboot", sim, coord, terms, sizes, topics, required)


def test_hold_survives_terminal_reboot():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(209)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    target = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7],
              "T3": [0, 0, 0, 0]}
    sim.schedule(2.0, lambda: terms["T1"].local_hold())
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    sim.schedule(8.0, lambda: terms["T1"].reboot())
    after = {}
    sim.schedule(16.0, lambda: after.update(terms["T1"].hold_status()))
    sim.schedule(18.0, lambda: terms["T1"].local_release())
    sim.run(60.0)
    check(after["held"] is True and after["grid"] == initial["T1"],
          "重启不能解除占屏，固定内容保持")
    check(coord.query_relayout("R1")["state"] == "done",
          "解除后换版办结")
    audit("t_hold_reboot", sim, coord, terms, sizes, topics, required)


# --------------------------------------------- 11. 过期消息不能回退屏幕
def test_stale_message_no_rollback():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(210)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    target = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7],
              "T3": [0, 0, 0, 0]}
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    sim.run(40.0)
    check(coord.query_relayout("R1")["state"] == "done", "前置换版办结")
    final_grid = list(terms["T1"].grid)
    # 办结后重放一条早期步数的迟到写入：必须幂等忽略，屏幕不回退
    stale = terms["T1"].dispatch({
        "type": "RELAYOUT_WRITE", "order_id": "R1", "group": "G1",
        "step": 1, "layout": initial["T1"],
    })
    check(stale.get("stale") is True or stale.get("idempotent") is True,
          "过期步数消息被识别为幂等/过期")
    check(list(terms["T1"].grid) == final_grid, "屏幕未退回旧中间布局")
    # 乱序：先收到大步数再收到小步数
    terms["T1"].relayout_orders["RX"] = {
        "group": "G1", "step": 3, "status": "active",
        "last_applied_layout": [1, 1, 1, 1]}
    r = terms["T1"].dispatch({
        "type": "RELAYOUT_WRITE", "order_id": "RX", "group": "G1",
        "step": 1, "layout": [2, 2, 2, 2]})
    check(r.get("stale") is True, "乱序小步数消息不回退")
    audit("t_stale", sim, coord, terms, sizes, topics, required)


# --------------------------------------------- 12. 与截图协议并行
def test_parallel_with_snapshot():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(211)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    sim.schedule(2.0, lambda: coord.request_snapshot("S-before", "before"))
    target = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7],
              "T3": [0, 0, 0, 0]}
    sim.schedule(4.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    sim.schedule(12.0, lambda: coord.request_snapshot("S-after", "after"))
    sim.run(50.0)
    check("S-before" in coord.snapshots and "S-after" in coord.snapshots,
          "换版并行期间两张截图均成功冻结")
    check(coord.query_relayout("R1")["state"] == "done", "换版照常办结")
    import verify
    for actor in sim.actors.values():
        verify.check_hash_chain(actor.journal, actor.aid)
    check(True, "全部参与者哈希链完整")
    audit("t_parallel", sim, coord, terms, sizes, topics, required)


# --------------------------------------------- 13. 登记幂等与改内容拒绝
def test_group_registration_idempotency():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(212)
    r1 = {}
    sim.schedule(1.0, lambda: r1.update(coord.register_relayout_group(
        "G1", cli.MEMBERS, sizes, topics, required, initial)))
    r2 = {}
    sim.schedule(1.5, lambda: r2.update(coord.register_relayout_group(
        "G1", cli.MEMBERS, sizes, topics, required, initial)))
    r3 = {}
    sim.schedule(2.0, lambda: r3.update(coord.register_relayout_group(
        "G1", cli.MEMBERS, sizes, topics, ["A"], initial)))
    sim.run(10.0)
    check(r1["accepted"] and r2.get("idempotent") is True,
          "同组同内容登记幂等")
    check(r3["accepted"] is False and r3["reason"] == "group_redefined",
          "同组改内容登记拒绝")


# --------------------------------------------- 14. 多节点重启续办（强化）
def test_reboot_at_multiple_points():
    for reboot_at in (3.5, 5.0, 7.0):
        sim, terms, coord, sizes, topics, required, initial = \
            cli.build_world(401)
        cli.register(sim, coord, "G1", sizes, topics, required, initial)
        target = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7],
                  "T3": [0, 0, 0, 0]}
        sim.schedule(3.0, lambda: coord.submit_relayout(
            "R1", "G1", target, []))
        sim.schedule(reboot_at, lambda: coord.reboot())
        sim.run(60.0)
        check(coord.query_relayout("R1")["state"] == "done",
              f"协调器在 t={reboot_at} 重启后等待单续办办结")
        check(all(list(terms[t].grid) == target[t] for t in cli.MEMBERS),
              "重启续办后各屏到达目标")


def test_terminal_and_coordinator_reboots_combined():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(402)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    target = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7],
              "T3": [0, 0, 0, 0]}
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    sim.schedule(4.5, lambda: terms["T2"].reboot())
    sim.schedule(9.0, lambda: terms["T1"].reboot())
    sim.schedule(12.0, lambda: coord.reboot())
    sim.run(70.0)
    check(coord.query_relayout("R1")["state"] == "done",
          "多终端与后台叠加重启后换版办结")
    check(all(list(terms[t].grid) == target[t] for t in cli.MEMBERS),
          "叠加重启后各屏实际显示目标布局")
    audit("t_multi_reboot", sim, coord, terms, sizes, topics, required)


def test_held_block_survives_both_reboots():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(403)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    target = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7],
              "T3": [0, 0, 0, 0]}
    sim.schedule(2.0, lambda: terms["T1"].local_hold())
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    sim.schedule(8.0, lambda: terms["T1"].reboot())
    mid = {}
    sim.schedule(16.0, lambda: mid.update(coord.query_relayout("R1")))
    sim.schedule(16.2, lambda: mid.update(
        held=terms["T1"].hold_status()["held"]))
    sim.schedule(20.0, lambda: coord.reboot())
    sim.schedule(28.0, lambda: terms["T1"].local_release())
    sim.run(70.0)
    check(mid.get("state") == "waiting"
          and mid.get("blocked") == "blocked_by_hold", "占屏挡住时原单等待")
    check(mid.get("held") is True, "终端重启不解除占屏")
    check(coord.query_relayout("R1")["state"] == "done",
          "双侧重启且解除占屏后换版办结")
    check(all(list(terms[t].grid) == target[t] for t in cli.MEMBERS),
          "解除后各屏到达目标")
    audit("t_held_block_reboots", sim, coord, terms, sizes, topics, required)


def test_hold_racing_in_flight_write():
    sim, terms, coord, sizes, topics, required, initial = cli.build_world(404)
    cli.register(sim, coord, "G1", sizes, topics, required, initial)
    target = {"T1": [2, 4, 6, 8], "T2": [1, 3, 5, 7],
              "T3": [0, 0, 0, 0]}
    sim.schedule(3.0, lambda: coord.submit_relayout("R1", "G1", target, []))
    # 写入消息已在途时本机确认占屏：本机先确认的操作为准
    sim.schedule(3.1, lambda: terms["T1"].local_hold())
    mid = {}
    sim.schedule(10.0, lambda: mid.update(coord.query_relayout("R1")))
    sim.schedule(14.0, lambda: terms["T1"].local_release())
    sim.run(55.0)
    check(mid.get("state") == "waiting"
          and mid.get("blocked") == "blocked_by_hold",
          "在途写入遇占屏被挡，订单等待")
    blocked = [e for e in terms["T1"].journal
               if e["type"] == "relayout_write_held"]
    check(len(blocked) >= 1, "占屏闸门记录了被挡的换版写入")
    check(coord.query_relayout("R1")["state"] == "done",
          "解除后换版办结")
    check(all(list(terms[t].grid) == target[t] for t in cli.MEMBERS),
          "各屏最终到达目标")


TESTS = [v for k, v in sorted(globals().items())
         if k.startswith("test_") and callable(v)]


def main():
    for fn in TESTS:
        print(f"-> {fn.__name__}")
        fn()
    print(f"\n通过 {PASS} 项断言，失败 {FAIL} 项")
    if FAIL:
        return 1
    print("全部安全换版约束测试通过。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
