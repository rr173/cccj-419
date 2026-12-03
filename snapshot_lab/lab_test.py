# -*- coding: utf-8 -*-
"""
换机续做可复跑断言测试（纯离散事件模拟，确定性，可重复运行）。

覆盖题目约束：
  1. 开题：冻结截图 + 同形初始答题格，逐格对应；交卷按截图判正确格数/错格位置
  2. 交换/交卷带操作编号：同编号重送返回原结果，同编号改内容拒绝
  3. 断联期间负责终端可交换、可交卷；恢复后后台拿到完整状态，结果固定
  4. 换机：等待/办结/拒绝；同练习一次一单；办结后目标端带原题、完整答题格、
     已确认操作结果续做；任一时刻至多一个负责终端；交卷只成功一次
  5. 交卷先被接受则换机拒绝；换机前已确认交换全部带到目标端
  6. 通信恢复/终端或后台重启后，原编号可查明或办完；可反复换机含换回
  7. 已交出终端不因重启/迟到消息重新接单；旧换机单换回后不再生效
  8. 换机不影响其他练习本地办理
  9. 换机单同号同内容重送返回同一单，改内容拒绝
 10. 各终端用各自持久状态，重启后从哈希链日志重建，进度与交卷结果可查

用法：python3 -I lab_test.py        （退出码 0 = 全部通过）
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from engine import canonical, sha256_text
from exercise import make_header, grade, build_originals, build_cell_order
import lab_cli


PASS = 0
FAIL = 0


def check(cond, msg):
    global PASS, FAIL
    if cond:
        PASS += 1
    else:
        FAIL += 1
        print(f"  [断言失败] {msg}")


# ----------------------------------------------------------- 1. 题面与评分
def test_header_and_grade():
    sim, terms, coord, frozen = lab_cli.build_world(101)
    init = lab_cli.initial_for(frozen)
    header = make_header("EX", frozen, init)
    order = build_cell_order(frozen)
    originals = build_originals(frozen, order)
    check(len(order) == len(init) == 18, "答题格与截图逐格对应且同形 18 格")
    check(grade(originals, originals)["correct"] == 18
          and grade(originals, originals)["wrong_positions"] == [],
          "全对时正确格数 18、无错格")
    wrong = list(originals)
    wrong[0], wrong[1] = wrong[1], wrong[0]
    g = grade(wrong, originals)
    check(set(g["wrong_positions"]) == {0, 1} and g["correct"] == 16,
          "错格位置与正确格数按截图判定")
    # 非同形开题必须报错
    try:
        make_header("EX", frozen, init[:-1])
        check(False, "不同形答题格开题应拒绝")
    except ValueError:
        check(True, "不同形答题格开题被拒绝")


# ------------------------------------------------- 2. 操作编号幂等与改内容
def test_op_id_semantics():
    sim, terms, coord, frozen = lab_cli.build_world(102)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    sim.run(5.0)
    r1 = terms["T1"].local_swap("EX", "op-1", 0, 1)
    r2 = terms["T1"].local_swap("EX", "op-1", 0, 1)
    check(r1["accepted"] and r2["accepted"] and r2["idempotent"]
          and r1["result"] == r2["result"], "同编号同内容重送返回原结果")
    r3 = terms["T1"].local_swap("EX", "op-1", 2, 3)
    check((not r3["accepted"]) and r3["reason"] == "op_id_content_conflict",
          "同编号改内容拒绝")
    s1 = terms["T1"].local_submit("EX", "sub-1")
    s2 = terms["T1"].local_submit("EX", "sub-1")
    check(s1["accepted"] and s2["idempotent"]
          and s1["result"] == s2["result"], "交卷同编号重送返回固定结果")
    # 交卷后新操作一律拒绝，交卷只成功一次
    check(terms["T1"].local_swap("EX", "op-late", 0, 2)["reason"]
          == "already_submitted", "交卷后交换拒绝")
    sim.run(20.0)
    backend = coord.query_exercise("EX")
    check(backend["submission"] is not None
          and backend["submission"]["result"] == s1["result"],
          "后台交卷结果与终端一致且固定")


# --------------------------------------------- 3. 断联本地可办 + 恢复同步
def test_offline_works():
    sim, terms, coord, frozen = lab_cli.build_world(103)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    lab_cli.partition(sim, [("coordinator", "T1")], 6.0, 18.0)
    results = {}
    sim.schedule(8.0, lambda: results.update(
        a=terms["T1"].local_swap("EX", "o1", 0, 5)))
    sim.schedule(10.0, lambda: results.update(
        b=terms["T1"].local_swap("EX", "o2", 1, 4)))
    sim.schedule(12.0, lambda: results.update(
        s=terms["T1"].local_submit("EX", "os")))
    sim.run(40.0)
    check(all(results[k]["accepted"] for k in ("a", "b", "s")),
          "断联期间交换与交卷本地即时确认")
    backend = coord.query_exercise("EX")
    local = terms["T1"].local_status("EX")
    check(backend["submission"] is not None, "恢复后后台收到交卷")
    check(backend["answer"] == local["answer"], "恢复后答题格一致")
    check(backend["submission"]["result"] == local["submission"]["result"],
          "恢复后评分结果一致且固定")
    check(local["unsynced_count"] == 0, "全部操作已完成幂等复制")


# --------------------- 4/5. 换机续做：状态携带、负责权唯一、一单、拒绝
def test_migration_carries_state():
    sim, terms, coord, frozen = lab_cli.build_world(104)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EX", "m1", 0, 1))
    sim.schedule(4.0, lambda: terms["T1"].local_swap("EX", "m2", 2, 3))
    answer_before = None
    sim.schedule(4.5, lambda: _capture())
    def _capture():
        nonlocal answer_before
        answer_before = list(terms["T1"].exercises["EX"]["answer"])
    mig = {}
    sim.schedule(6.0, lambda: mig.update(coord.migrate("MG", "EX", "T2")))
    # 在途第二单必须拒绝
    sim.schedule(6.3, lambda: mig.update(
        second=coord.migrate("MG2", "EX", "T3")))
    sim.run(20.0)
    check(mig["state"] == "waiting", "换机首先返回 waiting")
    check(mig["second"]["reason"] == "another_order_in_flight",
          "同一练习一次只办一单")
    q = coord.query_migration("MG")
    check(q["state"] == "done", "换机办结")
    t2 = terms["T2"].local_status("EX")
    check(t2["role"] == "owner" and t2["answer"] == answer_before,
          "目标端带完整答题格续做")
    check(t2["confirmed_op_count"] == 2, "换机前已确认交换全部带到目标端")
    check(terms["T1"].local_status("EX")["role"] == "former",
          "源端已交出负责权")
    # 任一时刻至多一个负责终端：源端拒绝新操作
    rejected = terms["T1"].local_swap("EX", "late", 0, 2)
    check(rejected["reason"] == "not_owner",
          "已交出终端不接受新操作（至多一个负责终端）")
    # 目标端续做的新操作带新代次，后台能入账
    r = terms["T2"].local_swap("EX", "m3", 4, 5)
    check(r["accepted"], "目标端可继续交换")
    sim.run(20.0)
    check(coord.query_exercise("EX")["confirmed_ops"] == 3,
          "后台确认目标端续做操作")
    check(coord.query_exercise("EX")["owner"] == "T2", "后台负责终端为 T2")


def test_submit_then_migrate_rejected():
    sim, terms, coord, frozen = lab_cli.build_world(105)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_submit("EX", "s"))
    res = {}
    sim.schedule(6.0, lambda: res.update(coord.migrate("MG", "EX", "T2")))
    sim.run(30.0)
    check(coord.query_migration("MG")["state"] == "rejected",
          "交卷先被接受后换机拒绝")
    check(coord.query_exercise("EX")["owner"] == "T1", "负责终端未改变")


# --------------------------- 6. 网络分区/丢消息下换机原编号可查明或办完
def test_migration_over_partition():
    sim, terms, coord, frozen = lab_cli.build_world(106)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EX", "o", 0, 1))
    lab_cli.partition(sim, [("coordinator", "T1")], 5.0, 13.0)
    lab_cli.partition(sim, [("coordinator", "T2")], 15.0, 22.0)
    sim.schedule(6.0, lambda: coord.migrate("MG", "EX", "T2"))
    # 同号同内容重送：返回同一单
    again = {}
    sim.schedule(10.0, lambda: again.update(
        coord.migrate("MG", "EX", "T2")))
    # 同号改内容：拒绝
    changed = {}
    sim.schedule(10.2, lambda: changed.update(
        coord.migrate("MG", "EX", "T3")))
    sim.run(60.0)
    check(again.get("idempotent") is True, "换机单同号同内容重送返回同一单")
    check(changed.get("reason") == "order_id_content_conflict",
          "换机单同号改内容拒绝")
    check(coord.query_migration("MG")["state"] == "done",
          "分区恢复后原编号换机办结")
    check(terms["T2"].local_status("EX")["confirmed_op_count"] == 1,
          "目标端拿到已确认操作")


# --------------------------- 7. 反复换机（含换回）与旧单失效
def test_back_and_forth():
    sim, terms, coord, frozen = lab_cli.build_world(107)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    sim.schedule(2.0, lambda: terms["T1"].local_swap("EX", "o1", 0, 1))
    for oid, tgt, at in [("M1", "T2", 4.0), ("M2", "T3", 12.0),
                         ("M3", "T1", 20.0), ("M4", "T2", 28.0)]:
        sim.schedule(at, lambda oid=oid, tgt=tgt:
                     coord.migrate(oid, "EX", tgt))
    sim.schedule(38.0, lambda: check(
        {o: coord.query_migration(o)["state"]
         for o in ("M1", "M2", "M3", "M4")} ==
        {o: "done" for o in ("M1", "M2", "M3", "M4")},
        "反复换机全部办结（含换回）"))
    sim.schedule(38.2, lambda: check(
        coord.query_exercise("EX")["owner"] == "T2", "最终负责 T2"))
    # 旧换机单不得在练习换回后再次生效：重放旧 MIGRATE 消息
    sim.schedule(38.4, lambda: check(
        terms["T1"].dispatch({
            "type": "MIGRATE_FINALIZE", "order_id": "M1", "ex_id": "EX",
            "term": {"id": "EX#t1", "number": 1}})["decision"]
        == "stale_term_ignored", "旧换机单在练习换回后不再生效"))
    sim.schedule(38.6, lambda: check(
        terms["T1"].local_status("EX")["role"] == "former",
        "换回周期后 T1 仍为 former（由 M3 再次交出）"))
    sim.schedule(39.0, lambda: check(
        terms["T2"].local_swap("EX", "o2", 2, 3)["accepted"],
        "最终负责终端可续做"))
    sim.run(70.0)
    check(coord.query_exercise("EX")["confirmed_ops"] == 2,
          "全部换机过程操作不丢")


# --------------------------- 8. 换机不影响其他练习
def test_isolation():
    sim, terms, coord, frozen = lab_cli.build_world(108)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "A", "T1", init, at=1.0)
    lab_cli.open_ex(sim, coord, frozen, "C", "T2", init, at=1.2)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("A", "a1", 0, 1))
    sim.schedule(3.2, lambda: terms["T2"].local_swap("C", "c1", 1, 2))
    sim.schedule(6.0, lambda: coord.migrate("MA", "A", "T3"))
    cont = {}
    sim.schedule(8.0, lambda: cont.update(
        terms["T2"].local_swap("C", "c2", 3, 4)))
    sim.run(40.0)
    check(cont["accepted"], "换机期间其他练习本地办理不受影响")
    check(coord.query_exercise("A")["owner"] == "T3"
          and coord.query_exercise("C")["owner"] == "T2",
          "两个练习负责终端相互独立")


# --------------------------- 9. 重启重建（终端 + 后台）
def test_reboot_rebuild():
    sim, terms, coord, frozen = lab_cli.build_world(109)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EX", "o1", 0, 1))
    sim.schedule(5.0, lambda: terms["T1"].reboot())
    sim.schedule(12.0, lambda: check(
        terms["T1"].local_status("EX")["confirmed_op_count"] == 1,
        "终端重启后重建练习进度并仍负责"))
    # 重启后同编号重送返回原结果（即使之后换机也返回原结果）
    sim.schedule(12.5, lambda: check(
        terms["T1"].local_swap("EX", "o1", 0, 1)["idempotent"],
        "重启后已确认操作重送返回原结果"))
    sim.schedule(14.0, lambda: coord.migrate("MR", "EX", "T3"))
    sim.schedule(24.0, lambda: check(
        coord.query_migration("MR")["state"] == "done",
        "重启后换机办结"))
    sim.schedule(26.0, lambda: coord.reboot())
    sim.schedule(40.0, lambda: check(
        coord.query_migration("MR")["state"] == "done",
        "后台重启后换机单仍可查明"))
    sim.schedule(40.2, lambda: check(
        coord.query_exercise("EX")["owner"] == "T3"
        and coord.query_exercise("EX")["confirmed_ops"] == 1,
        "后台重启后练习影子状态完整重建"))
    sub = {}
    sim.schedule(42.0, lambda: sub.update(
        terms["T3"].local_submit("EX", "sub")))
    sim.schedule(42.2, lambda: check(sub["accepted"],
                                     "目标端重启周期后仍可交卷"))
    # 目标端再重启：交卷结果固定可查
    sim.schedule(46.0, lambda: terms["T3"].reboot())
    sim.schedule(54.0, lambda: check(
        terms["T3"].local_status("EX")["submission"] is not None
        and terms["T3"].local_status("EX")["submission"]["result"]
        == sub["result"],
        "终端重启后仍能查到已确认交卷结果"))
    sim.run(70.0)


def test_reboot_during_migration():
    sim, terms, coord, frozen = lab_cli.build_world(110)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EX", "o1", 0, 1))
    sim.schedule(6.0, lambda: coord.migrate("MR", "EX", "T2"))
    sim.schedule(9.0, lambda: coord.reboot())      # 换机在途时后台重启
    sim.run(60.0)
    check(coord.query_migration("MR")["state"] == "done",
          "换机在途遇后台重启，恢复后凭原编号办结")
    check(terms["T2"].local_status("EX")["confirmed_op_count"] == 1,
          "重启续办后状态完整")


# --------------------------- 10. 目标端断联续做与交卷
def test_target_offline():
    sim, terms, coord, frozen = lab_cli.build_world(111)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EX", "o1", 0, 1))
    sim.schedule(5.0, lambda: coord.migrate("MG", "EX", "T2"))
    lab_cli.partition(sim, [("coordinator", "T2")], 20.0, 32.0)
    r = {}
    sim.schedule(22.0, lambda: r.update(
        o2=terms["T2"].local_swap("EX", "o2", 2, 3)))
    sim.schedule(24.0, lambda: r.update(
        sub=terms["T2"].local_submit("EX", "sub")))
    sim.run(55.0)
    check(r.get("o2", {}).get("accepted") and r.get("sub", {}).get("accepted"),
          "目标终端接手后断联仍可做题和交卷")
    backend = coord.query_exercise("EX")
    check(backend["submission"] is not None
          and backend["confirmed_ops"] == 3,
          "恢复后后台取得目标端断联期间全部操作与交卷")


# --------------------------- 11. 哈希链持久日志可第三方校验
def test_journal_integrity():
    import verify
    sim, terms, coord, frozen = lab_cli.build_world(112)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EX", "o1", 0, 1))
    sim.schedule(5.0, lambda: coord.migrate("MG", "EX", "T2"))
    sim.run(30.0)
    for actor in sim.actors.values():
        verify.check_hash_chain(actor.journal, actor.aid)
    check(True, "全部参与者哈希链日志完整（含练习与换机事件）")
    # 篡改必被发现
    bad = [dict(e) for e in terms["T1"].journal]
    for e in bad:
        if e["type"] == "exercise_swap_confirmed":
            e["detail"] = dict(e["detail"])
            e["detail"]["i"] = 99
            break
    try:
        verify.check_hash_chain(bad, "T1-tampered")
        check(False, "篡改练习事件应被哈希链拦截")
    except verify.CheckError:
        check(True, "篡改练习事件被哈希链拦截")


# --------------------------- 12. 已确认操作在当前负责终端重送（跨换机）
def test_op_replay_after_migration():
    sim, terms, coord, frozen = lab_cli.build_world(113)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    first = {}
    sim.schedule(3.0, lambda: first.update(
        terms["T1"].local_swap("EX", "op-1", 0, 1)))
    sim.schedule(5.0, lambda: coord.migrate("MG", "EX", "T2"))
    replay = {}
    # 换机后在当前负责终端 T2 用同一编号、同一内容重送
    sim.schedule(14.0, lambda: replay.update(
        terms["T2"].local_swap("EX", "op-1", 0, 1)))
    # 同编号改内容仍然拒绝
    conflict = {}
    sim.schedule(14.2, lambda: conflict.update(
        terms["T2"].local_swap("EX", "op-1", 2, 3)))
    sim.run(30.0)
    check(replay.get("idempotent") is True
          and replay.get("result") == first.get("result"),
          "已确认操作在换机后的当前负责终端重送返回原结果")
    check(conflict.get("reason") == "op_id_content_conflict",
          "换机后同编号改内容仍拒绝")
    check(coord.query_exercise("EX")["confirmed_ops"] == 1,
          "重送不产生重复操作")


# --------------------------- 13. 拒绝的换机单不改变负责权，源端持续可办
def test_rejected_order_releases_source():
    sim, terms, coord, frozen = lab_cli.build_world(114)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T2", init)
    sim.schedule(3.0, lambda: terms["T2"].local_swap("EX", "o1", 0, 1))
    # 未知目标：同步拒绝，不产生在途交接，源端负责权不变、持续可办
    bad = {}
    sim.schedule(5.0, lambda: bad.update(
        coord.migrate("MB", "EX", "NO-SUCH-TERM")))
    resumed = {}
    sim.schedule(7.0, lambda: resumed.update(
        terms["T2"].local_swap("EX", "o2", 2, 3)))
    # 再向当前终端自己换机也必须拒绝
    self_mig = {}
    sim.schedule(7.2, lambda: self_mig.update(
        coord.migrate("MB2", "EX", "T2")))
    sim.run(30.0)
    check(bad.get("state") == "rejected"
          and bad.get("reason") == "unknown_target", "未知目标换机拒绝")
    check(self_mig.get("state") == "rejected"
          and self_mig.get("reason") == "target_is_current",
          "向当前终端自身换机拒绝")
    check(resumed.get("accepted"), "拒绝后源终端照常可办理")
    check(coord.query_exercise("EX")["owner"] == "T2", "负责终端不变")
    # 被拒订单原编号可查明为 rejected
    check(coord.query_migration("MB")["state"] == "rejected",
          "拒绝单可按原编号查明")


# --------------------------- 14. 后台在换机 begin 阶段重启后仍办结
    sim, terms, coord, frozen = lab_cli.build_world(115)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EX", "o1", 0, 1))
    # begin 阶段链路分区，订单停在 waiting/begin
    lab_cli.partition(sim, [("coordinator", "T1")], 5.0, 12.0)
    sim.schedule(6.0, lambda: coord.migrate("MB", "EX", "T2"))
    sim.schedule(9.0, lambda: coord.reboot())
    sim.run(60.0)
    check(coord.query_migration("MB")["state"] == "done",
          "begin 阶段后台重启，恢复后凭原编号办结")
    check(terms["T2"].local_status("EX")["role"] == "owner"
          and terms["T2"].local_status("EX")["confirmed_op_count"] == 1,
          "目标端完整接手")
    # 源端已交出，重启/迟到消息不能重新接单
    check(terms["T1"].local_status("EX")["role"] == "former",
          "源端持久保持 former")


# --------------------------- 15. begin 阶段拒绝后 ABORT 解除交接
def test_abort_releases_handoff():
    sim, terms, coord, frozen = lab_cli.build_world(116)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    # 先做一个交换并交卷：交卷后换机将在 begin 阶段被后台拒绝
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EX", "o1", 0, 1))
    sim.schedule(4.0, lambda: terms["T1"].local_submit("EX", "sub"))
    sim.schedule(7.0, lambda: coord.migrate("MB", "EX", "T2"))
    released = {}
    # 拒绝单的 ABORT 送达后，源端交接中状态解除；已交卷练习本就不再接受交换，
    # 这里核验源端状态不再卡在 handing_off，且订单可查明为 rejected
    sim.schedule(20.0, lambda: released.update(
        terms["T1"].local_status("EX")))
    sim.run(30.0)
    check(coord.query_migration("MB")["state"] == "rejected",
          "交卷练习的换机单在 begin 后拒绝")
    check(released.get("handing_order") is None,
          "ABORT 后源端不再卡在交接中")
    check(released.get("submission") is not None, "交卷结果固定保留")


# --------------------------- 16. 目标端安装后重启，凭日志恢复负责权
def test_target_reboot_after_install():
    sim, terms, coord, frozen = lab_cli.build_world(117)
    init = lab_cli.initial_for(frozen)
    lab_cli.open_ex(sim, coord, frozen, "EX", "T1", init)
    sim.schedule(3.0, lambda: terms["T1"].local_swap("EX", "o1", 0, 1))
    sim.schedule(5.0, lambda: coord.migrate("MG", "EX", "T2"))
    # 安装完成后、练习推进前让 T2 重启
    sim.schedule(14.0, lambda: terms["T2"].reboot())
    recovered = {}
    sim.schedule(22.0, lambda: recovered.update(
        terms["T2"].local_status("EX")))
    cont = {}
    sim.schedule(22.4, lambda: cont.update(
        terms["T2"].local_swap("EX", "o2", 2, 3)))
    sim.run(40.0)
    check(recovered.get("role") == "owner"
          and recovered.get("confirmed_op_count") == 1,
          "目标端安装后重启，凭日志恢复 owner 与已接手操作")
    check(cont.get("accepted"), "恢复后续做交换被接受")
    check(coord.query_exercise("EX")["owner"] == "T2",
          "后台视角负责终端仍为 T2")


TESTS = [v for k, v in sorted(globals().items())
         if k.startswith("test_") and callable(v)]


def main():
    for fn in TESTS:
        print(f"-> {fn.__name__}")
        fn()
    print(f"\n通过 {PASS} 项断言，失败 {FAIL} 项")
    if FAIL:
        return 1
    print("全部换机续做约束测试通过。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
