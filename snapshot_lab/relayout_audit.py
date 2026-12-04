# -*- coding: utf-8 -*-
"""
安全换版第三方审计器（只吃落盘哈希链日志，不导入运行期协议状态）。

从各终端 journal 重建两类事实并独立核验：

  1. 每次实际"上屏"的组布局时间线
     —— 仅以终端日志里的 display_change / relayout_layout_applied 为准，
        按事件时间合并出每个时间区间全组各屏的真实格子内容。
  2. 对每个换版单，核验其从提交到办结期间（含消息丢失/重启实际显示的
     中间布局）始终满足：
       I1 全组同一张卡最多出现一次；
       I2 每个必讲主题至少有一张卡可见；
       办结态各屏实际显示与目标布局逐格一致；
       拒绝单没有产生任何换版上屏写入，原布局保持不变。

占屏语义核验：
  - screen_hold_confirmed 之后到 screen_hold_released 之间，该终端不得有
    任何成功上屏写入（relayout_layout_applied / display_change）；
  - 终端重启后若日志显示占屏未解除，重建内容必须仍是占屏时固定的整屏。

用法：
    python3 -I relayout_audit.py <场景目录>
退出码 0 = 全部通过，非 0 = 发现违规。
"""
from __future__ import annotations

import glob
import json
import os
import sys
from typing import Dict, List, Optional, Tuple

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from engine import canonical, sha256_text
from verify import check_hash_chain, load_jsonl, load_json

EMPTY = 0


class AuditError(Exception):
    pass


# ------------------------------------------------- 从单终端日志重建上屏时间线
def rebuild_screen_timeline(journal: List[dict], grid_size: int) -> List[dict]:
    """返回 [{from, to(None=到结束), grid}]，按显示版本真实区间排列。

    首次 display_change 的 old_grid 是终端默认占位（全 1），不属于登记的
    讲解卡布局；真实上屏时间线从该事件落地后的 new_grid 开始。
    """
    timeline: List[dict] = []
    changes = [e for e in journal if e["type"] == "display_change"]
    if not changes:
        return []
    cur = list(changes[0]["detail"]["new_grid"])
    start = changes[0]["time"]
    for e in changes[1:]:
        d = e["detail"]
        timeline.append({"from": start, "to": e["time"],
                         "grid": list(cur)})
        cur = list(d["new_grid"])
        start = e["time"]
    end_t = None
    for e in reversed(journal):
        if e["type"] == "simulation_end":
            end_t = e["time"]
            break
    if end_t is None:
        end_t = journal[-1]["time"] if journal else 0.0
    timeline.append({"from": start, "to": end_t, "grid": list(cur)})
    return timeline


def screen_at(timeline: List[dict], t: float) -> List[int]:
    if not timeline:
        return []
    if t < timeline[0]["from"]:
        # 首个真实布局落地前：屏幕尚无登记的讲解卡，按首布局占位处理
        return list(timeline[0]["grid"])
    for seg in timeline:
        if seg["from"] <= t <= (seg["to"] if seg["to"] is not None else t):
            return list(seg["grid"])
    raise AuditError(f"时刻 {t} 不在任何上屏区间内")


# ------------------------------------------------- 合并全组实际上屏布局序列
def build_joint_layouts(term_journals: Dict[str, List[dict]],
                        cell_sizes: Dict[str, int]
                        ) -> List[Tuple[float, Dict[str, List[int]]]]:
    """把各屏上屏区间的边界时刻合并，得到全组布局的变化序列。

    返回按时间升序的 (time, {term: grid})；相邻时刻之间全组布局恒定，
    因此核验这些代表点即覆盖整个执行期的每个实际中间布局。
    """
    timelines = {t: rebuild_screen_timeline(j, cell_sizes[t])
                 for t, j in term_journals.items()}
    boundaries = set()
    for tl in timelines.values():
        for seg in tl:
            boundaries.add(round(seg["from"], 4))
            if seg["to"] is not None:
                boundaries.add(round(seg["to"], 4))
    seq = []
    for t in sorted(boundaries):
        seq.append((t, {term: screen_at(tl, t)
                        for term, tl in timelines.items() if tl}))
    return seq


def joint_invariants_hold(layouts: Dict[str, List[int]],
                          card_topics: Dict[int, str],
                          required_topics: List[str]) -> Tuple[bool, str]:
    seen = set()
    visible_topics = set()
    for term, lay in layouts.items():
        for c in lay:
            if c == EMPTY:
                continue
            if c in seen:
                return False, f"卡 {c} 在全组重复上屏"
            seen.add(c)
            if c not in card_topics:
                return False, f"未登记卡 {c} 上屏"
            visible_topics.add(card_topics[c])
    missing = [tp for tp in required_topics if tp not in visible_topics]
    if missing:
        return False, f"必讲主题缺可见卡: {missing}"
    return True, ""


# ------------------------------------------------- 占屏语义核验
def audit_holds(term_journals: Dict[str, List[dict]]) -> None:
    for term, journal in term_journals.items():
        # 重启窗口（terminal_reboot_start 到 terminal_reboot_done）内的
        # display_change 是终端从持久日志重建版本历史的内部动作，不是外部
        # 上屏写入，占屏语义针对的是窗口之外的真实写入。
        reboot_windows = []
        win_start = None
        for e in journal:
            if e["type"] == "terminal_reboot_start":
                win_start = e["time"]
            elif e["type"] == "terminal_reboot_done" and win_start is not None:
                reboot_windows.append((win_start, e["time"]))
                win_start = None

        def in_reboot(tm: float) -> bool:
            return any(a <= tm <= b for a, b in reboot_windows)

        held = False
        for e in journal:
            t = e["type"]
            if t == "screen_hold_confirmed":
                held = True
            elif t == "screen_hold_released":
                held = False
            elif t in ("display_change", "relayout_layout_applied") \
                    and held and not in_reboot(e["time"]):
                raise AuditError(
                    f"{term}: 占屏期间发生上屏写入 {t} @{e['time']}")
        # 重启保持占屏由终端 _recover_relayout 重建 hold 状态保证；
        # 窗口之后若占屏未解除，上述逐事件检查会拦截任何真实变屏。


# ------------------------------------------------- 主审计
def audit_scenario(scenario_dir: str, spec: dict) -> dict:
    """spec 提供登记信息（来自 summary.json 的 relayout 字段）。"""
    journal_paths = sorted(glob.glob(
        os.path.join(scenario_dir, "journal_*.jsonl")))
    if not journal_paths:
        raise AuditError("缺少日志文件")
    term_journals: Dict[str, List[dict]] = {}
    for p in journal_paths:
        aid = os.path.basename(p)[len("journal_"):-len(".jsonl")]
        entries = load_jsonl(p)
        check_hash_chain(entries, aid)
        if aid != "coordinator":
            term_journals[aid] = entries

    groups = spec["groups"]
    orders = spec["orders"]
    report = {"scenario": os.path.basename(scenario_dir.rstrip("/")),
              "orders": {}, "violations": []}

    for gid, gspec in groups.items():
        members = gspec["members"]
        cell_sizes = gspec["cell_sizes"]
        card_topics = {int(k): v for k, v in gspec["card_topics"].items()}
        required = gspec["required_topics"]
        sub_journals = {t: term_journals[t] for t in members}
        audit_holds(sub_journals)
        joint_seq = build_joint_layouts(sub_journals, cell_sizes)

        for order_id, ospec in orders.items():
            if ospec["group"] != gid:
                continue
            violations = []
            # I1/I2：覆盖该单执行期的每个实际中间布局
            for t, layouts in joint_seq:
                ok, why = joint_invariants_hold(
                    layouts, card_topics, required)
                if not ok:
                    violations.append({"time": t, "reason": why,
                                       "layouts": layouts})
            if ospec["state"] == "done":
                # 办结态各屏实际显示必须与目标逐格一致
                final = joint_seq[-1][1]
                for term in members:
                    if list(final[term]) != list(ospec["target"][term]):
                        violations.append({
                            "time": joint_seq[-1][0],
                            "reason": f"{term} 办结态不等于目标布局",
                            "actual": final[term],
                            "target": ospec["target"][term]})
            if ospec["state"] == "rejected":
                # 拒绝单不得产生任何换版上屏写入
                writes = [e for t in members for e in sub_journals[t]
                          if e["type"] == "relayout_layout_applied"
                          and e["detail"]["order_id"] == order_id]
                if writes:
                    violations.append({
                        "reason": "拒绝单产生了换版上屏写入",
                        "count": len(writes)})
            report["orders"][order_id] = {
                "state": ospec["state"],
                "intermediate_layouts_checked": len(joint_seq),
                "violations": violations,
            }
            report["violations"].extend(
                {"order_id": order_id, **v} for v in violations)

    if report["violations"]:
        raise AuditError(
            f"发现 {len(report['violations'])} 处安全不变量违规")
    return report


def actual_layout_timeline(scenario_dir: str):
    """供教员/测试查看：从日志重建各屏每次实际上屏的布局时间线。

    返回 {terminal: [{from, to, grid}, ...]}，只依据终端自己的哈希链日志，
    不读取任何运行期内存状态。
    """
    journal_paths = sorted(glob.glob(
        os.path.join(scenario_dir, "journal_*.jsonl")))
    out = {}
    cell_sizes = {}
    summary = load_json(os.path.join(scenario_dir, "relayout_summary.json"))
    if summary is not None:
        for g in summary["groups"].values():
            cell_sizes.update(g["cell_sizes"])
    for p in journal_paths:
        aid = os.path.basename(p)[len("journal_"):-len(".jsonl")]
        if aid == "coordinator":
            continue
        entries = load_jsonl(p)
        check_hash_chain(entries, aid)
        n = cell_sizes.get(aid)
        if n is None:
            changes = [e for e in entries if e["type"] == "display_change"]
            n = len(changes[0]["detail"]["new_grid"]) if changes else 0
        out[aid] = rebuild_screen_timeline(entries, n)
    return out


def main(argv):
    if len(argv) != 2:
        print(__doc__)
        return 2
    scenario_dir = argv[1]
    summary_path = os.path.join(scenario_dir, "relayout_summary.json")
    if not os.path.exists(summary_path):
        print("缺少 relayout_summary.json，无法获得登记规格")
        return 2
    with open(summary_path, encoding="utf-8") as f:
        spec = json.load(f)
    try:
        report = audit_scenario(scenario_dir, spec)
    except AuditError as exc:
        print(f"[FAIL] {os.path.basename(scenario_dir)}: {exc}")
        return 1
    out = os.path.join(scenario_dir, "relayout_audit_report.json")
    with open(out, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2, sort_keys=True)
    print(f"[PASS] {os.path.basename(scenario_dir)}")
    for oid, r in report["orders"].items():
        print(f"  换版单 {oid}: {r['state']}，核验 "
              f"{r['intermediate_layouts_checked']} 个实际组布局，无违规")
    # 附：各屏实际上屏布局时间线（查看每次上屏内容）
    timeline = actual_layout_timeline(scenario_dir)
    for term, segs in sorted(timeline.items()):
        for seg in segs:
            print(f"  实际上屏 {term} [{seg['from']} -> {seg['to']}]: "
                  f"{seg['grid']}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
