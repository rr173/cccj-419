# -*- coding: utf-8 -*-
"""
教具预约/分窗领取可复跑断言测试（纯离散事件模拟，确定性，可重复运行）。

覆盖题目约束：
  1. 纯函数：物品校验（正整数件数）、内容指纹、贪心分配只在整套足够时出结果、
     不足时不留任何部分预留
  2. 窗口起始库存登记：同内容幂等、改内容拒绝、未登记窗口不参与预留
  3. 交卷申请登记与一份交卷只能成功预约一次
  4. 预约：整套足够才确认、各窗口留货件数正确；不足整单拒绝且不占库存，
     拒绝后库存仍可用于新预约
  5. 预约号幂等：同号同内容返回原单，同号改内容拒绝
  6. 分窗领取：整次满足才确认、不足整次拒、不超预留、分次领取累计正确，
     操作号同号幂等/改内容拒绝，结果本机固定
  7. 断联离线领取：窗口凭本机发放确认即可发放，后台滞后、恢复后补齐
  8. 取消已确认预约：已发不收、未领收回、收回后拒绝新领取、库存立即复用
  9. 部分窗口失联取消：在线窗口收回立即可用，失联窗口不推定收回，恢复后续办
 10. 窗口/后台分别重启：发放与收回结果固定、同号重送返回原结果、等待单续办
 11. 迟到/重复确认不能多预留、重复取消不能多释放库存
 12. 按预约号查询：结果、各窗口已发/已收回、待确认窗口齐全
 13. 哈希链日志完整、篡改可被发现；第三方审计 reserve_audit 通过

用法：python3 -I reserve_test.py   （退出码 0 = 全部通过）
"""
from __future__ import annotations

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import reserve as resv
import reserve_cli as cli
from engine import canonical

PASS = 0
FAIL = 0


def check(cond, msg):
    global PASS, FAIL
    if cond:
        PASS += 1
    else:
        FAIL += 1
        print(f"  [断言失败] {msg}")


# ----------------------------------------------------------- 1. 纯函数模型
def test_pure_model():
    # 正整数件数校验
    for bad in ({"a": 0}, {"a": -1}, {"a": 1.5}, {"a": True}, {}):
        try:
            resv.normalize_items(bad)
            check(False, f"非法件数应拒绝: {bad!r}")
        except ValueError:
            check(True, f"非法件数被拒绝: {bad!r}")
    try:
        resv.normalize_items({"": 1})
        check(False, "空物品名应拒绝")
    except ValueError:
        check(True, "空物品名被拒绝")
    # 同内容不同书写顺序指纹一致
    check(resv.items_fingerprint({"a": 1, "b": 2}) ==
          resv.items_fingerprint([("b", 2), ("a", 1)]),
          "物品指纹与书写顺序无关")
    # 贪心分配：整套足够
    avail = {"T1": {"x": 2}, "T2": {"x": 3}}
    alloc, gap = resv.plan_allocation(avail, {"x": 4}, ["T1", "T2"])
    check(not gap and resv.allocation_totals(alloc) == {"x": 4}
          and alloc == {"T1": {"x": 2}, "T2": {"x": 2}},
          "贪心按窗口顺序分满 4 件")
    # 不足：返回缺口且不留任何部分预留
    alloc2, gap2 = resv.plan_allocation(avail, {"x": 9}, ["T1", "T2"])
    check(alloc2 == {} and gap2 == {"x": 4}, "不足时整单不出分配、给缺口")
    # 扣减与加回
    pool = resv.copy_stock(avail)
    resv.deduct_hold(pool, alloc)
    check(pool == {"T1": {"x": 0}, "T2": {"x": 1}}, "确认预留原子扣减")
    resv.add_back(pool, "T1", {"x": 2})
    check(pool["T1"]["x"] == 2, "收回库存加回可用池")
    # 取消时未领部分 = 预留 − 已发
    check(resv.released_on_revoke({"x": 5}, {"x": 2}) == {"x": 3},
          "收回件数为预留减已发")


# ------------------------------------------------- 2. 窗口库存登记语义
def test_stock_registration():
    sim, terms, coord, members, stock = cli.build_world(201)
    cli.register_all_stock(coord, members, stock)
    sim.run(15.0)
    for t in members:
        q = coord.query_window_stock(t)
        check(q["known"] and q["acked"] and q["available"] == stock[t],
              f"窗口 {t} 登记确认且影子可用=起始库存")
        check(terms[t].window_stock_status()["initial"] == stock[t],
              f"窗口 {t} 本机持有权威起始库存")
    # 同内容重送幂等、改内容拒绝
    r1 = coord.register_window_stock("T1", stock["T1"])
    r2 = coord.register_window_stock("T1", {"glove": 999})
    check(r1["idempotent"] and r2["reason"] == "stock_redefined",
          "库存登记同内容幂等、改内容拒绝")
    # 窗口本机同样拦截改内容
    local_bad = terms["T1"].dispatch({
        "type": "WIN_STOCK_REG", "stock": {"glove": 1}})
    check(local_bad["reason"] == "stock_redefined",
          "窗口本机拒绝库存改内容")
    # 未知窗口
    check(coord.register_window_stock("NOPE", {"a": 1})["reason"]
          == "unknown_window", "未知窗口登记拒绝")


# --------------------------------------------- 3/4. 预约确认、留货与拒绝
def test_reservation_confirm_and_allocation():
    sim, terms, coord, members, stock = cli.build_world(202)
    cli.register_all_stock(coord, members, stock)
    # 手套共 11 只，约 9 只必然跨 T1(5)/T2(4)
    sim.schedule(3.0, lambda: coord.register_application(
        "A1", {"glove": 9}))
    r = {}
    sim.schedule(4.0, lambda: r.update(coord.reserve("R1", "A1")))
    sim.run(25.0)
    q = coord.query_reservation("R1")
    check(r["state"] == "waiting" and q["state"] == "confirmed",
          "预约先 waiting 后全窗口确认 confirmed")
    check(q["allocation"] == {"T1": {"glove": 5}, "T2": {"glove": 4}},
          "各窗口留货件数正确")
    check(q["pending_windows"] == [] and set(q["confirmed_windows"])
          == {"T1", "T2"}, "无待确认窗口")
    # 窗口本机预留与可用余量
    check(terms["T1"].window_stock_status()["available"]["glove"] == 0
          and terms["T2"].window_stock_status()["available"]["glove"] == 0,
          "两窗口手套可用余量均扣到 0")
    check(terms["T3"].window_stock_status()["available"]["glove"] == 2,
          "无关窗口库存不受影响")
    # 后台影子可用：T1/T2 手套为 0，T3 仍 2
    check(coord.available["T1"]["glove"] == 0
          and coord.available["T2"]["glove"] == 0
          and coord.available["T3"]["glove"] == 2,
          "后台影子余量与窗口一致")


def test_insufficient_rejects_holds_nothing():
    sim, terms, coord, members, stock = cli.build_world(203)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "BIG", {"meter": 100}))
    r = {}
    sim.schedule(4.0, lambda: r.update(coord.reserve("RBAD", "BIG")))
    sim.run(10.0)
    check(r["state"] == "rejected" and r["reason"] == "insufficient_stock",
          "库存不足同步拒绝")
    check(coord.query_reservation("RBAD")["state"] == "rejected",
          "拒绝单可按编号查明")
    # 拒绝不占任何库存：各窗口可用仍是起始值
    for t in members:
        check(coord.query_window_stock(t)["available"] == stock[t],
              f"拒绝后窗口 {t} 库存未被占用")
        check(terms[t].reservations == {}, "拒绝单未在窗口留下任何预约")
    # 紧接着的正常预约可成功
    sim.schedule(12.0, lambda: coord.register_application(
        "OK", {"meter": 2}))
    sim.schedule(13.0, lambda: coord.reserve("ROK", "OK"))
    sim.run(30.0)
    check(coord.query_reservation("ROK")["state"] == "confirmed",
          "拒绝未占库存，新预约成功")


def test_one_application_one_reservation():
    sim, terms, coord, members, stock = cli.build_world(204)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application("A", {"glove": 1}))
    sim.schedule(4.0, lambda: coord.reserve("R1", "A"))
    second = {}
    sim.schedule(5.0, lambda: second.update(coord.reserve("R2", "A")))
    sim.run(20.0)
    check(second["reason"] == "application_already_reserved",
          "一份交卷只能成功预约一次")
    # 未知申请
    check(coord.reserve("RX", "NOPE")["reason"] == "unknown_application",
          "未登记交卷申请不能预约")


# ------------------------------------------------- 5. 预约号幂等/改内容
def test_reservation_id_semantics():
    sim, terms, coord, members, stock = cli.build_world(205)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application("A", {"glove": 1}))
    sim.schedule(3.2, lambda: coord.register_application("B", {"glove": 1}))
    sim.schedule(4.0, lambda: coord.reserve("RID", "A"))
    again, conflict = {}, {}
    sim.schedule(4.5, lambda: again.update(coord.reserve("RID", "A")))
    sim.schedule(5.0, lambda: conflict.update(
        coord.reserve("RID", "B")))
    sim.run(20.0)
    check(again["idempotent"] is True, "预约同号同内容重送沿用原单")
    check(conflict["reason"] == "resv_id_content_conflict",
          "预约同号改内容拒绝")


# ------------------------------------------------- 6. 分窗领取语义
def test_claim_rules():
    sim, terms, coord, members, stock = cli.build_world(206)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "C", {"glove": 6}))
    sim.schedule(4.0, lambda: coord.reserve("RC", "C"))
    sim.run(20.0)  # T1 留 5、T2 留 1
    # 整次满足才确认：T1 预留 5，领 3 成功
    c1 = terms["T1"].local_claim("RC", "k1", "glove", 3)
    check(c1["accepted"] and c1["issued_after"] == {"glove": 3},
          "领取整次满足后确认")
    # 超过剩余：整次拒绝，不发部分
    over = terms["T1"].local_claim("RC", "k2", "glove", 5)
    check(over["reason"] == "insufficient_remaining"
          and over["remaining"] == 2, "超剩余领取整次拒绝并给剩余量")
    # 非正整数件数拒绝
    check(terms["T1"].local_claim("RC", "kb", "glove", 0)["reason"]
          == "qty_must_be_positive_int", "零件数拒绝")
    # 预约里没有的物品拒绝
    check(terms["T1"].local_claim("RC", "ki", "meter", 1)["reason"]
          == "item_not_in_reservation", "预约外物品拒绝")
    # 分次领完剩余
    terms["T1"].local_claim("RC", "k3", "glove", 2)
    check(terms["T1"].local_reservation_view("RC")["issued"]
          == {"glove": 5}, "分次领取累计到预留上限")
    # 已领满再领拒绝
    check(terms["T1"].local_claim("RC", "k4", "glove", 1)["reason"]
          == "insufficient_remaining", "领满后再领拒绝")
    # 操作号幂等与改内容
    rep = terms["T1"].local_claim("RC", "k1", "glove", 3)
    conf = terms["T1"].local_claim("RC", "k1", "glove", 2)
    check(rep["idempotent"] and rep["qty"] == 3, "同号同内容返回原确认")
    check(conf["reason"] == "op_id_content_conflict",
          "领取同号改内容拒绝")
    # 未知预约
    check(terms["T1"].local_claim("NOPE", "x", "glove", 1)["reason"]
          == "unknown_reservation", "未知预约不能领取")
    sim.run(20.0)
    # 后台幂等复制到的已发件数
    check(coord.query_reservation("RC")["issued"]["T1"] == {"glove": 5},
          "后台记录窗口已发件数")


# ------------------------------------------------- 7. 断联离线领取+补齐
def test_offline_claim_and_catchup():
    sim, terms, coord, members, stock = cli.build_world(207)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "O", {"glove": 9}))
    sim.schedule(4.0, lambda: coord.reserve("RO", "O"))
    cli.partition(sim, [("coordinator", "T2")], 10.0, 26.0)
    off = {}
    sim.schedule(13.0, lambda: off.update(
        a=terms["T2"].local_claim("RO", "o1", "glove", 2)))
    sim.schedule(15.0, lambda: off.update(
        b=terms["T2"].local_claim("RO", "o2", "glove", 2)))
    sim.schedule(18.0, lambda: off.update(
        during=coord.query_reservation("RO")["issued"].get("T2")))
    sim.run(45.0)
    check(off["a"]["accepted"] and off["b"]["accepted"],
          "断联期间窗口凭本机确认离线发放")
    check(off["during"] in (None, {}), "断联期间后台查询滞后")
    q = coord.query_reservation("RO")
    check(q["issued"]["T2"] == {"glove": 4}, "恢复后后台补齐离线领取")
    # 窗口视角与后台一致
    check(terms["T2"].local_reservation_view("RO")["issued"]
          == {"glove": 4}, "窗口本机已发件数固定")


# ------------------------------------------------- 8. 取消与库存立即复用
def test_cancel_returns_unclaimed():
    sim, terms, coord, members, stock = cli.build_world(208)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "D", {"glove": 6, "manual": 4}))
    sim.schedule(4.0, lambda: coord.reserve("RD", "D"))
    sim.schedule(12.0, lambda: terms["T1"].local_claim(
        "RD", "d1", "glove", 2))
    sim.schedule(20.0, lambda: coord.cancel_reservation("X1", "RD"))
    # 收回的库存立即可用于新预约（全部先排程，避免事件堆排空后时钟停走）
    sim.schedule(32.0, lambda: coord.register_application(
        "D2", {"glove": 6, "manual": 4}))
    sim.schedule(33.0, lambda: coord.reserve("RD2", "D2"))
    sim.schedule(34.0, lambda: check(
        terms["T1"].local_claim("RD", "late", "glove", 1)["reason"]
        == "reservation_revoked", "收回后该预约新领取被拒"))
    sim.run(55.0)
    q = coord.query_reservation("RD")
    check(q["state"] == "cancelled"
          and coord.query_cancel("X1")["state"] == "done",
          "取消办结，预约置 cancelled")
    # 已发不收、未领收回（glove 6 拆 T1:5/T2:1；T1 已发 2）
    check(q["issued"]["T1"]["glove"] == 2, "已发物品仍记原预约")
    check(q["released"]["T1"] == {"glove": 3, "manual": 3}
          and q["released"]["T2"] == {"glove": 1, "manual": 1},
          "各窗口未领部分正确收回")
    check(coord.query_reservation("RD2")["state"] == "confirmed",
          "收回库存立即支撑新预约")
    # 取消号幂等与改内容
    again = coord.cancel_reservation("X1", "RD")
    conflict = coord.cancel_reservation("X1", "RD2")
    check(again["idempotent"] is True, "取消同号同内容幂等")
    check(conflict["reason"] == "cancel_id_content_conflict",
          "取消同号改内容拒绝")


def test_cancel_waits_for_offline_window():
    sim, terms, coord, members, stock = cli.build_world(209)
    cli.register_all_stock(coord, members, stock)
    # meter 仅 T3 有，确保 T3 持预留
    sim.schedule(3.0, lambda: coord.register_application(
        "P", {"glove": 8, "meter": 2}))
    sim.schedule(4.0, lambda: coord.reserve("RP", "P"))
    cli.partition(sim, [("coordinator", "T3")], 16.0, 40.0)
    sim.schedule(18.0, lambda: coord.cancel_reservation("XP", "RP"))
    sim.schedule(20.0, lambda: coord.register_application(
        "P2", {"glove": 3, "manual": 2}))
    sim.schedule(22.0, lambda: coord.reserve("RP2", "P2"))
    # 在 T3 仍失联的时点（34）检查取消单等待、在线库存已复用
    sim.schedule(34.0, lambda: _mid_check())
    state_during = {}

    def _mid_check():
        cancel = coord.query_cancel("XP")
        state_during["cancel"] = cancel["state"]
        state_during["ack"] = list(cancel["ack_windows"])
        state_during["new"] = coord.query_reservation("RP2")["state"]

    sim.run(38.0)
    check(state_during["cancel"] == "waiting"
          and "T3" not in state_during["ack"],
          "失联窗口未 ACK，取消单保持 waiting（不推定收回）")
    check(state_during["new"] == "confirmed",
          "在线窗口收回库存立即复用，不等失联窗口")
    # T3 恢复后续办完成
    sim.run(55.0)
    check(coord.query_cancel("XP")["state"] == "done"
          and coord.query_reservation("RP")["state"] == "cancelled",
          "失联窗口恢复后取消办结")
    check(coord.query_reservation("RP")["released"]["T3"]
          == {"meter": 2}, "T3 恢复后收回其预留")


def test_cancel_requires_confirmed():
    sim, terms, coord, members, stock = cli.build_world(210)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application("W", {"manual": 10}))
    cli.partition(sim, [("coordinator", "T2")], 5.0, 22.0)
    sim.schedule(6.0, lambda: coord.reserve("RW", "W"))
    rej = {}
    sim.schedule(8.0, lambda: rej.update(
        coord.cancel_reservation("XW", "RW")))
    sim.run(40.0)
    check(rej["reason"] == "reservation_not_confirmed_yet",
          "确认未完成的等待预约不能取消")
    check(coord.query_reservation("RW")["state"] == "confirmed",
          "被拒取消不影响预约最终确认")
    check(coord.cancel_reservation("XU", "NOPE")["reason"]
          == "unknown_reservation", "取消未知预约拒绝")


# ------------------------------------------------- 10. 重启：结果固定
def test_reboot_persistence():
    sim, terms, coord, members, stock = cli.build_world(211)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "RB", {"glove": 4, "manual": 3}))
    sim.schedule(4.0, lambda: coord.reserve("RRB", "RB"))
    sim.schedule(12.0, lambda: terms["T1"].local_claim(
        "RRB", "b1", "glove", 2))
    sim.schedule(15.0, lambda: terms["T1"].reboot())
    sim.schedule(24.0, lambda: check(
        terms["T1"].local_claim("RRB", "b1", "glove", 2)["idempotent"],
        "窗口重启后同号重送返回原确认结果"))
    sim.schedule(24.5, lambda: check(
        terms["T1"].local_reservation_view("RRB")["issued"]
        == {"glove": 2}, "窗口重启后已发件数固定"))
    sim.schedule(26.0, lambda: coord.reboot())
    sim.schedule(40.0, lambda: check(
        coord.query_reservation("RRB")["state"] == "confirmed"
        and coord.query_reservation("RRB")["issued"]["T1"]
        == {"glove": 2}, "后台重启后预约与已发完整重建"))
    # 后台重启后窗口继续领取，能再次入账
    sim.schedule(42.0, lambda: terms["T1"].local_claim(
        "RRB", "b2", "manual", 1))
    sim.run(60.0)
    check(coord.query_reservation("RRB")["issued"]["T1"]
          == {"glove": 2, "manual": 1}, "重启周期后新领取正常入账")


def test_reboot_during_waiting_confirm():
    sim, terms, coord, members, stock = cli.build_world(212)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "RW2", {"manual": 10}))
    cli.partition(sim, [("coordinator", "T2")], 5.0, 20.0)
    sim.schedule(6.0, lambda: coord.reserve("RWT", "RW2"))
    sim.schedule(10.0, lambda: coord.reboot())   # 等待确认期间后台重启
    sim.run(45.0)
    q = coord.query_reservation("RWT")
    check(q["state"] == "confirmed" and q["pending_windows"] == [],
          "后台重启后等待单凭日志续办并办结")


# ------------------------------------------------- 11. 重复/迟到不重复作用
def test_window_nack_compensation():
    """分窗确认时某窗口本机拒绝：整单失败，已确认窗口被通知取消、库存归还。"""
    sim, terms, coord, members, stock = cli.build_world(216)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "N", {"glove": 9}))     # 跨 T1(5)/T2(4)
    sim.schedule(4.0, lambda: coord.reserve("RN", "N"))

    def _inject():
        # 预约确认在途时，直接让 T2 对该预约返回本机 NACK（模拟窗口侧分歧）
        order = coord.reservations["RN"]
        coord._on_resv_confirm_ack(order, "T2", {
            "decision": "nack", "reason": "injected_window_nack"})

    sim.schedule(8.0, _inject)
    sim.run(30.0)
    q = coord.query_reservation("RN")
    check(q["state"] == "rejected" and q["reason"]
          == "injected_window_nack", "窗口 NACK 后整单拒绝")
    # 后台影子库存已归还：手套可用回到起始值
    total_avail = sum(coord.available[w].get("glove", 0) for w in members)
    check(total_avail == 11, "失败补偿后影子可用库存全额归还")
    # 已确认的 T1 收到 REVOKE，本机预约被撤销（不残留有效预留）
    view = terms["T1"].local_reservation_view("RN")
    check((not view["known"]) or view["status"] == "revoked",
          "已确认窗口收到补偿取消，不留有效预留")
    # 库存未被污染：一份全新的足额预约可以成功
    sim.schedule(32.0, lambda: coord.register_application(
        "N2", {"glove": 9}))
    sim.schedule(33.0, lambda: coord.reserve("RN2", "N2"))
    sim.run(55.0)
    check(coord.query_reservation("RN2")["state"] == "confirmed",
          "补偿归还的库存可再次成功预约")


def test_duplicate_confirm_and_revoke():
    sim, terms, coord, members, stock = cli.build_world(213)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application("Q", {"glove": 2}))
    sim.schedule(4.0, lambda: coord.reserve("RQ", "Q"))
    sim.run(20.0)
    before = dict(coord.available["T1"])
    # 直接向窗口重放确认消息：幂等，不多预留
    dup = terms["T1"].dispatch({
        "type": "RESV_CONFIRM", "res_id": "RQ", "app_id": "Q",
        "items": {"glove": 2}})
    check(dup["decision"] == "confirmed" and dup.get("idempotent"),
          "重复发放确认幂等")
    check(coord.available["T1"] == before, "重复确认未多扣库存")
    # 窗口侧同号改内容确认拒绝
    bad = terms["T1"].dispatch({
        "type": "RESV_CONFIRM", "res_id": "RQ", "app_id": "Q",
        "items": {"glove": 3}})
    check(bad["decision"] == "nack"
          and bad["reason"] == "resv_id_content_conflict",
          "窗口拒绝复用预约号改内容")
    # 取消后重复取消：不重复释放
    sim.schedule(22.0, lambda: coord.cancel_reservation("XQ", "RQ"))
    sim.run(40.0)
    after_cancel = dict(coord.available["T1"])
    rev = terms["T1"].dispatch({
        "type": "RESV_REVOKE", "res_id": "RQ", "cancel_id": "XQ"})
    check(rev["idempotent"] is True, "重复取消幂等")
    check(coord.available["T1"] == after_cancel, "重复取消未多释放库存")
    # 取消后迟到的新确认不能复活预约
    late = terms["T1"].dispatch({
        "type": "RESV_CONFIRM", "res_id": "RQ", "app_id": "Q",
        "items": {"glove": 2}})
    check(late["reason"] == "reservation_revoked",
          "取消后迟到确认不能恢复领用资格")


# ------------------------------------------------- 12. 查询完整性
def test_query_shape():
    sim, terms, coord, members, stock = cli.build_world(214)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "S", {"glove": 9}))
    sim.schedule(4.0, lambda: coord.reserve("RS", "S"))
    sim.schedule(16.0, lambda: terms["T1"].local_claim(
        "RS", "s1", "glove", 1))
    sim.run(30.0)
    q = coord.query_reservation("RS")
    for key in ("state", "allocation", "confirmed_windows",
                "pending_windows", "issued", "released", "claims"):
        check(key in q, f"查询含字段 {key}")
    check(q["state"] == "confirmed" and q["issued"]["T1"]
          == {"glove": 1}, "查询反映各窗口已发件数")
    check(coord.query_reservation("NOPE")["state"] == "unknown",
          "未知预约查询返回 unknown")


# ------------------------------------------------- 13. 哈希链与第三方审计
def test_journal_and_audit():
    import verify
    import reserve_audit
    sim, terms, coord, members, stock = cli.build_world(215)
    cli.register_all_stock(coord, members, stock)
    sim.schedule(3.0, lambda: coord.register_application(
        "J", {"glove": 9, "meter": 1}))
    sim.schedule(4.0, lambda: coord.reserve("RJ", "J"))
    sim.schedule(14.0, lambda: terms["T1"].local_claim(
        "RJ", "j1", "glove", 2))
    sim.schedule(20.0, lambda: coord.cancel_reservation("XJ", "RJ"))
    sim.run(45.0)
    for actor in sim.actors.values():
        verify.check_hash_chain(actor.journal, actor.aid)
    check(True, "全部参与者哈希链完整（含预约/领取/取消事件）")
    out, _ = cli.save_run("audit_check", sim, coord, terms, members)
    report = reserve_audit.audit_scenario(out)
    check(not report["violations"], "第三方审计无库存不变量违规")
    # 篡改必被发现
    bad = [dict(e) for e in terms["T1"].journal]
    for e in bad:
        if e["type"] == "claim_confirmed_locally":
            e["detail"] = dict(e["detail"])
            e["detail"]["qty"] = 999
            break
    try:
        verify.check_hash_chain(bad, "T1-tampered")
        check(False, "篡改领取事件应被哈希链拦截")
    except verify.CheckError:
        check(True, "篡改领取事件被哈希链拦截")


TESTS = [v for k, v in sorted(globals().items())
         if k.startswith("test_") and callable(v)]


def main():
    for fn in TESTS:
        print(f"-> {fn.__name__}")
        fn()
    print(f"\n通过 {PASS} 项断言，失败 {FAIL} 项")
    if FAIL:
        return 1
    print("全部教具预约/分窗领取约束测试通过。")
    return 0


if __name__ == "__main__":
    sys.exit(main())
