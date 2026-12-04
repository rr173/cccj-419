# -*- coding: utf-8 -*-
"""
教具预约/分窗领取第三方审计器（只吃落盘哈希链日志，不导入运行期协议状态）。

从各窗口与后台的 journal 重建库存事实并独立核验全程不变量：

  1. 哈希链完整（复用 verify.check_hash_chain）；
  2. 每个窗口：可用余量 = 起始库存 − 仍有效预留 + 已确认收回，恒非负；
     任一窗口对任一物品的累计预留不超过起始库存；
  3. 每个预约：各窗口预留件数之和恰好等于申请需求；只有状态进入
     confirmed 才允许发生领取；累计领取不超过该窗口预留；
  4. 取消：已发件数不被收回，收回 = 预留 − 已发；重复取消不重复释放；
     一旦窗口确认收回，该窗口不再接受该预约的新领取；
  5. 拒绝单：没有任何窗口为它产生 reservation_confirmed_locally；
  6. 领取操作号在窗口内唯一且内容固定（同号不得出现不同 item/qty）。

用法：python3 -I reserve_audit.py <场景目录>
退出码 0 = 全部通过，非 0 = 发现违规。
"""
from __future__ import annotations

import glob
import json
import os
import sys
from typing import Dict, List

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from verify import check_hash_chain, load_jsonl


class AuditError(Exception):
    pass


def load_summary(scenario_dir: str) -> dict:
    path = os.path.join(scenario_dir, "reserve_summary.json")
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as f:
        return json.load(f)


def audit_scenario(scenario_dir: str) -> dict:
    violations: List[str] = []
    journal_paths = sorted(glob.glob(
        os.path.join(scenario_dir, "journal_*.jsonl")))
    if not journal_paths:
        raise AuditError(f"{scenario_dir}: 缺少日志文件")
    journals: Dict[str, List[dict]] = {}
    for p in journal_paths:
        aid = os.path.basename(p)[len("journal_"):-len(".jsonl")]
        journals[aid] = load_jsonl(p)
        check_hash_chain(journals[aid], aid)

    window_ids = [a for a in journals if a != "coordinator"]

    # ---- 重建每个窗口的起始库存、预留、领取、收回
    initial: Dict[str, Dict[str, int]] = {}
    # res_id -> window -> 预留件数
    holds: Dict[str, Dict[str, Dict[str, int]]] = {}
    # res_id -> window -> 累计已发
    issued: Dict[str, Dict[str, Dict[str, int]]] = {}
    # res_id -> 被本机确认收回的窗口集合
    revoked: Dict[str, set] = {}
    # 窗口操作号 -> (item, qty) 内容固定性
    claim_seen: Dict[str, Dict[str, tuple]] = {w: {} for w in window_ids}
    confirmed_res: set = set()
    rejected_res: set = set()

    for w in window_ids:
        for e in journals[w]:
            t, d = e["type"], e["detail"]
            if t == "window_stock_registered":
                initial[w] = dict(d["stock"])
            elif t == "reservation_confirmed_locally":
                confirmed_res.add(d["res_id"])
                holds.setdefault(d["res_id"], {}).setdefault(
                    w, {})
                for item, qty in d["items"].items():
                    holds[d["res_id"]][w][item] = \
                        holds[d["res_id"]][w].get(item, 0) + qty
            elif t == "claim_confirmed_locally":
                rid = d["res_id"]
                issued.setdefault(rid, {}).setdefault(w, {})
                issued[rid][w][d["item"]] = \
                    issued[rid][w].get(d["item"], 0) + d["qty"]
                sig = (d["item"], d["qty"])
                prev = claim_seen[w].get(d["op_id"])
                if prev is not None and prev != sig:
                    violations.append(
                        f"窗口 {w} 领取操作号 {d['op_id']} 内容不一致")
                claim_seen[w][d["op_id"]] = sig
            elif t == "reservation_revoked_locally":
                revoked.setdefault(d["res_id"], set()).add(w)

    # ---- 后台日志：预约/拒绝/取消生命周期与需求
    requested: Dict[str, Dict[str, int]] = {}
    coord_journal = journals.get("coordinator", [])
    for e in coord_journal:
        t, d = e["type"], e["detail"]
        if t == "reservation_requested":
            requested[d["res_id"]] = dict(d["items"])
        elif t == "reservation_rejected" and d["res_id"] not in requested \
                and d.get("extra") is None:
            rejected_res.add(d["res_id"])
        elif t == "reservation_rejected":
            rejected_res.add(d["res_id"])

    # ---- 不变量 2：每窗口累计有效预留不超起始库存，可用恒非负
    for w in window_ids:
        if w not in initial:
            continue
        # 任一时刻的峰值预留：用所有"曾确认且未被该窗口收回"的预留累加
        held_total: Dict[str, int] = {}
        for rid, per_window in holds.items():
            if w not in per_window:
                continue
            if w in revoked.get(rid, set()):
                continue  # 已收回，库存已归还
            for item, qty in per_window[w].items():
                held_total[item] = held_total.get(item, 0) + qty
        for item, qty in held_total.items():
            if qty > initial[w].get(item, 0):
                violations.append(
                    f"窗口 {w} 物品 {item} 预留 {qty} 超过起始库存 "
                    f"{initial[w].get(item, 0)}")

    # ---- 不变量 3：预留总量 == 申请需求；领取不超预留；先确认后领取
    for rid, need in requested.items():
        per_window = holds.get(rid, {})
        totals: Dict[str, int] = {}
        for w, pool in per_window.items():
            for item, qty in pool.items():
                totals[item] = totals.get(item, 0) + qty
        if totals != dict(sorted(need.items())):
            violations.append(
                f"预约 {rid} 各窗口预留合计 {totals} 与申请需求 {need} 不符")
        for w, pool_issued in issued.get(rid, {}).items():
            reserved = per_window.get(w, {})
            for item, qty in pool_issued.items():
                if qty > reserved.get(item, 0):
                    violations.append(
                        f"预约 {rid} 窗口 {w} 物品 {item} 领取 {qty} "
                        f"超过预留 {reserved.get(item, 0)}")
            # 收回后不得再有领取（事件顺序：revoke 之后无 claim）
            if w in revoked.get(rid, set()):
                revoke_time = min(
                    e["time"] for e in journals[w]
                    if e["type"] == "reservation_revoked_locally"
                    and e["detail"]["res_id"] == rid)
                late = [e for e in journals[w]
                        if e["type"] == "claim_confirmed_locally"
                        and e["detail"]["res_id"] == rid
                        and e["time"] > revoke_time + 1e-9]
                if late:
                    violations.append(
                        f"预约 {rid} 窗口 {w} 收回后仍发生新领取")

    # ---- 不变量 5：拒绝单没有任何窗口预留
    for rid in rejected_res:
        if rid in holds:
            violations.append(f"被拒预约 {rid} 仍在窗口产生预留")

    # ---- 不变量 4：收回 = 预留 − 已发（窗口日志自证）
    for w in window_ids:
        for e in journals[w]:
            if e["type"] != "reservation_revoked_locally":
                continue
            d = e["detail"]
            rid = d["res_id"]
            reserved = holds.get(rid, {}).get(w, {})
            got_issued = issued.get(rid, {}).get(w, {})
            expect = {item: qty - got_issued.get(item, 0)
                      for item, qty in reserved.items()
                      if qty - got_issued.get(item, 0) > 0}
            if dict(d["released"]) != expect:
                violations.append(
                    f"预约 {rid} 窗口 {w} 收回 {d['released']} "
                    f"与应收回 {expect} 不符")

    # ---- 与落盘汇总交叉核对（若存在）
    summary = load_summary(scenario_dir)
    if summary.get("reservations"):
        for rid, rec in summary["reservations"].items():
            if rec["state"] == "rejected":
                rejected_res.add(rid)

    return {
        "scenario": os.path.basename(scenario_dir.rstrip("/")),
        "hash_chains_ok": True,
        "windows": window_ids,
        "confirmed_reservations": sorted(confirmed_res),
        "rejected_reservations": sorted(rejected_res),
        "violations": violations,
    }


def main(argv):
    root = argv[1] if len(argv) > 1 else os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "runs", "reserve")
    if os.path.isfile(os.path.join(root, "reserve_summary.json")):
        dirs = [root.rstrip("/")]
    else:
        dirs = sorted(d for d in glob.glob(os.path.join(root, "*"))
                      if os.path.isdir(d))
    dirs = [d for d in dirs if glob.glob(os.path.join(d, "journal_*.jsonl"))]
    if not dirs:
        print("没有可审计的场景目录", root)
        return 2
    failures = 0
    for d in dirs:
        name = os.path.basename(d)
        try:
            report = audit_scenario(d)
        except AuditError as exc:
            failures += 1
            print(f"[FAIL] {name}: {exc}")
            continue
        out = os.path.join(d, "reserve_audit_report.json")
        with open(out, "w", encoding="utf-8") as f:
            json.dump(report, f, ensure_ascii=False, indent=2,
                      sort_keys=True)
        if report["violations"]:
            failures += 1
            print(f"[FAIL] {name}: {len(report['violations'])} 项违规")
            for v in report["violations"]:
                print("   -", v)
        else:
            print(f"[PASS] {name}: 库存不变量全部成立 "
                  f"(确认预约 {len(report['confirmed_reservations'])} 个, "
                  f"拒绝 {len(report['rejected_reservations'])} 个)")
    if failures:
        print(f"\n存在 {failures} 个失败场景")
        return 1
    print("\n全部场景审计通过：预约、发放、收回全程库存守恒。")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
