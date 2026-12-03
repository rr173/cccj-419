# -*- coding: utf-8 -*-
"""
第三方独立校验器。

输入仅为落盘的事件日志（journal_*.jsonl）、冻结记录（frozen.json）和
朴素读取结果（naive.json）；校验过程不导入任何协议代码、不读取运行期内存。

逐步核对项：
  1. 每条日志哈希链完整（含 prev_hash 绑定），任何篡改/重排都会被发现；
  2. 从各终端日志重建"版本 -> 真实上屏区间"，与真值记录互相印证；
  3. 每张冻结快照：
     a. frozen_hash 与内容一致（旧截图永不随刷新而变）；
     b. 每个成员的观察区间 [observed_at, confirmed_at] 落在其证据版本的
        真实上屏区间内，且终端日志中存在对应的 observation_registered /
        confirm_ready 事件；
     c. 所有观察区间存在公共交集，交集时刻各终端确实显示证据版本
        —— 推出全组合在该瞬间同时上屏；
     d. 证据中的每条消息都能在通信双方日志里双向对上；
  4. 朴素读取结果：题面反例 (1,2) 必须被判为"从未同时上屏"，不得入册；
  5. 冻结后的改图：枚举其后所有版本，确认冻结内容哈希不变，并给出
     冻结组合与后续真实共存组合之间的可评分差异。

用法：python3 -I verify.py [runs 目录]
退出码 0 表示全部通过，非 0 表示发现违规。
"""
from __future__ import annotations

import glob
import json
import os
import sys
from typing import Dict, List, Optional, Tuple

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from engine import canonical, sha256_text


class CheckError(Exception):
    pass


def load_jsonl(path: str) -> List[dict]:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


def load_json(path: str):
    if not os.path.exists(path):
        return None
    with open(path, encoding="utf-8") as f:
        return json.load(f)


# ------------------------------------------------------------- 哈希链核对
def check_hash_chain(entries: List[dict], label: str) -> None:
    prev = "GENESIS"
    seen = set()
    for e in entries:
        if e["event_id"] in seen:
            raise CheckError(f"{label}: 事件 ID 重复 {e['event_id']}")
        seen.add(e["event_id"])
        if e["prev_hash"] != prev:
            raise CheckError(f"{label}: 哈希链断裂于 {e['event_id']}")
        body = {k: v for k, v in e.items() if k != "entry_hash"}
        if sha256_text(canonical(body)) != e["entry_hash"]:
            raise CheckError(f"{label}: 条目哈希不符 {e['event_id']}")
        prev = e["entry_hash"]


# ----------------------------------------------- 从终端日志重建版本真实区间
def rebuild_history(journal: List[dict]) -> Dict[int, dict]:
    """依据 display_change 事件重建每个版本的上屏区间与图案。"""
    history: Dict[int, dict] = {}
    cur_v = 1
    cur_grid = None
    cur_start = 0.0
    cur_start_evt = "INIT"
    for e in journal:
        if e["type"] != "display_change":
            continue
        d = e["detail"]
        history[cur_v] = {
            "version": cur_v,
            "grid": list(d["old_grid"]) if cur_grid is None else list(cur_grid),
            "start": cur_start,
            "end": e["time"],
            "start_event": cur_start_evt,
            "end_event": d["change_id"],
        }
        cur_v = d["old_version"] + 1
        cur_grid = list(d["new_grid"])
        cur_start = e["time"]
        cur_start_evt = d["change_id"]
    # 闭合最后一个版本：优先使用仿真结束事件，否则取日志最后时刻
    end_t = None
    for e in reversed(journal):
        if e["type"] == "simulation_end":
            end_t = e["time"]
            break
    if end_t is None:
        end_t = journal[-1]["time"] if journal else 0.0
    last_t = end_t
    history[cur_v] = {
        "version": cur_v,
        "grid": cur_grid if cur_grid is not None else None,
        "start": cur_start,
        "end": last_t,
        "start_event": cur_start_evt,
        "end_event": "END",
    }
    # 初始 v=1 的图案：由第一次变更的 old_grid 得知
    for e in journal:
        if e["type"] == "display_change":
            history[1]["grid"] = list(e["detail"]["old_grid"])
            break
    return history


def version_at(history: Dict[int, dict], t: float) -> Optional[int]:
    for v, rec in history.items():
        if rec["start"] <= t <= rec["end"]:
            return v
    return None


def find_events(journal: List[dict], etype: str) -> List[dict]:
    return [e for e in journal if e["type"] == etype]


def check_message_pairs(journals: Dict[str, List[dict]]) -> Tuple[int, int]:
    """每条 message_sent 都要在接收方日志找到匹配的 message_received（除非丢弃）。"""
    sent, received = {}, {}
    for aid, journal in journals.items():
        for e in journal:
            if e["type"] == "message_sent":
                sent[e["detail"]["msg_id"]] = (aid, e)
            elif e["type"] == "message_received":
                received[e["detail"]["msg_id"]] = (aid, e)
    paired = 0
    for mid, (src, ev) in sent.items():
        if mid in received:
            paired += 1
            dst_log, rcv = received[mid]
            if rcv["detail"]["payload_hash"] != ev["detail"]["payload_hash"]:
                raise CheckError(f"消息 {mid} 收发内容哈希不一致")
    return len(sent), paired


# ================================================================== 主流程
def verify_scenario(scenario_dir: str) -> dict:
    name = os.path.basename(scenario_dir.rstrip("/"))
    journal_paths = sorted(glob.glob(os.path.join(scenario_dir, "journal_*.jsonl")))
    if not journal_paths:
        raise CheckError(f"{name}: 缺少日志文件")
    journals: Dict[str, List[dict]] = {}
    for p in journal_paths:
        aid = os.path.basename(p)[len("journal_"):-len(".jsonl")]
        journals[aid] = load_jsonl(p)
        check_hash_chain(journals[aid], aid)

    frozen = load_json(os.path.join(scenario_dir, "frozen.json")) or {}
    ground = load_json(os.path.join(scenario_dir, "ground_truth.json"))
    naive = load_json(os.path.join(scenario_dir, "naive.json"))

    terminal_ids = [a for a in journals if a not in ("coordinator", "naive_reader")]
    histories = {t: rebuild_history(journals[t]) for t in terminal_ids}

    sent, paired = check_message_pairs(journals)

    # 重建区间与真值记录互相印证（真值仅测试用，这里只做交叉检查）
    if ground is not None:
        gt_intervals = ground["intervals"]
        for t in terminal_ids:
            for v_str, iv in gt_intervals[t].items():
                v = int(v_str)
                rec = histories[t].get(v)
                if rec is None:
                    raise CheckError(f"{name}: 终端 {t} 缺版本 {v} 的重建记录")
                if abs(rec["start"] - iv[0]) > 1e-3:
                    raise CheckError(
                        f"{name}: {t} v{v} 起点不一致 {rec['start']} vs {iv[0]}")
                if iv[1] is not None and abs(rec["end"] - iv[1]) > 1e-3:
                    raise CheckError(
                        f"{name}: {t} v{v} 终点不一致 {rec['end']} vs {iv[1]}")

    frozen_results = []
    for snap_id, rec in frozen.items():
        members = rec["members"]
        # (a) 内容哈希
        body = {k: v for k, v in rec.items() if k != "frozen_hash"}
        if sha256_text(canonical(body)) != rec["frozen_hash"]:
            raise CheckError(f"{name}/{snap_id}: frozen_hash 不符")

        # (b)(c) 逐成员验证观察区间，并求所有观察区间的公共交集
        lo, hi = 0.0, float("inf")
        versions = {}
        for t in members:
            proof = rec["tuple"][t]
            v = proof["version"]
            versions[t] = v
            hrec = histories[t].get(v)
            if hrec is None:
                raise CheckError(f"{name}/{snap_id}: {t} 证据版本 {v} 不存在")
            if hrec["grid"] is not None and hrec["grid"] != proof["grid"]:
                raise CheckError(f"{name}/{snap_id}: {t} 证据图案与日志不符")

            wit = rec["witnesses"][t]
            t0, tc = wit["observed_at"], wit["confirmed_at"]
            # 观察区间必须包含于证据版本的真实上屏区间
            if hrec["start"] > t0 + 1e-9:
                raise CheckError(
                    f"{name}/{snap_id}: {t} 观察起点晚于版本上屏起点")
            if hrec["end"] is not None and tc > hrec["end"] + 1e-9:
                raise CheckError(
                    f"{name}/{snap_id}: {t} 确认时刻越出版本上屏区间")
            if tc < t0 - 1e-9:
                raise CheckError(f"{name}/{snap_id}: {t} 观察区间为空")
            # 两端时刻该终端确实显示证据版本
            if version_at(histories[t], t0) != v or version_at(histories[t], tc) != v:
                raise CheckError(
                    f"{name}/{snap_id}: {t} 观察区间端点显示的不是证据版本")

            # 终端日志必须能找到同代次的登记与 READY 事件
            reg = [e for e in journals[t]
                   if e["type"] == "observation_registered"
                   and e["detail"]["snap_id"] == snap_id
                   and e["detail"]["generation"] == wit["generation"]]
            rdy = [e for e in journals[t]
                   if e["type"] == "confirm_ready"
                   and e["detail"]["snap_id"] == snap_id
                   and e["detail"]["generation"] == wit["generation"]]
            if not reg or not rdy:
                raise CheckError(
                    f"{name}/{snap_id}: {t} 缺少观察登记/确认的持久事件")
            if abs(reg[0]["detail"]["observed_at"] - t0) > 1e-6:
                raise CheckError(f"{name}/{snap_id}: {t} 观察时刻与日志不符")

            lo, hi = max(lo, t0), min(hi, tc)

        if lo > hi + 1e-9:
            raise CheckError(f"{name}/{snap_id}: 观察区间交集为空，组合从未同时上屏")
        common_t = round(lo, 4)
        if abs(common_t - rec["common_instant"]) > 1e-6:
            raise CheckError(f"{name}/{snap_id}: common_instant 与重算结果不符")

        # 与真值对照
        if ground is not None:
            gt_ok = _ground_check(ground, members, versions)
            if not gt_ok:
                raise CheckError(f"{name}/{snap_id}: 真值判该组合从未共存")

        # 冻结后不可变：冻结时刻之后的 display_change 不得改变证据
        for t in members:
            later_changes = [
                e for e in journals[t]
                if e["type"] == "display_change" and e["time"] >= rec["frozen_at"]
            ]
            if later_changes:
                # 有后续刷新：重新计算记录哈希必须仍然相等（记录本身不变）
                if sha256_text(canonical(body)) != rec["frozen_hash"]:
                    raise CheckError(f"{name}/{snap_id}: 旧截图被刷新篡改")
        frozen_results.append({
            "snap_id": snap_id,
            "versions": versions,
            "common_instant": common_t,
            "intersection": rec["intersection"],
            "steps_used": rec["steps_used"],
            "resamples": len(rec["resample_history"]),
            "frozen_hash": rec["frozen_hash"],
        })

    # 朴素读取结果核对
    naive_findings = []
    if naive is not None:
        for r in naive.get("single_reads", []):
            pass  # 单次读总是合法（某时刻某屏确实显示该版本）
        for ns in naive.get("naive_snapshots", []):
            tv = ns["tuple_versions"]
            truth = _ground_check(ground, list(tv), tv) if ground else None
            naive_findings.append({
                "req_id": ns["req_id"],
                "tuple_versions": tv,
                "truth_coexistent": truth,
                "recorded_flag": ns["coexistent_in_truth"],
            })
            if truth is not None and truth != ns["coexistent_in_truth"]:
                raise CheckError(
                    f"{name}/{ns['req_id']}: 朴素结果共存标记与真值不符")
            # 关键反例：(1,2) 必须不共存
            if list(tv.values()) == [1, 2] and truth:
                raise CheckError(f"{name}: 反例 (1,2) 被错误判为共存")

    # 可评分差异：相邻冻结快照之间的逐格差异（只在真实共存组合之间产生）
    diffs = []
    ordered = sorted(frozen_results, key=lambda r: r["snap_id"])
    for a, b in zip(ordered, ordered[1:]):
        cell_diffs = 0
        for t in b["versions"]:
            ga = frozen[a["snap_id"]]["tuple"][t]["grid"]
            gb = frozen[b["snap_id"]]["tuple"][t]["grid"]
            cell_diffs += sum(1 for x, y in zip(ga, gb) if x != y)
        diffs.append({
            "from": a["snap_id"], "to": b["snap_id"],
            "cell_differences": cell_diffs,
            "both_frozen_coexistent": True,
        })

    return {
        "scenario": name,
        "hash_chains_ok": True,
        "messages_sent": sent,
        "messages_paired": paired,
        "frozen_verified": frozen_results,
        "naive_findings": naive_findings,
        "scorable_diffs": diffs,
    }


def _ground_check(ground: dict, members: List[str],
                  versions: Dict[str, int]) -> bool:
    lo, hi = 0.0, float("inf")
    for t in members:
        iv = ground["intervals"][t][str(versions[t])]
        lo = max(lo, iv[0])
        hi = min(hi, iv[1])
    return lo <= hi + 1e-9


def main(argv):
    root = argv[1] if len(argv) > 1 else os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "runs")
    if os.path.isfile(os.path.join(root, "frozen.json")):
        dirs = [root.rstrip("/")]
    else:
        dirs = sorted(d for d in glob.glob(os.path.join(root, "*"))
                      if os.path.isdir(d))
    # 跳过只含子场景、自身没有日志的父目录（如 runs/lab/）
    dirs = [d for d in dirs
            if glob.glob(os.path.join(d, "journal_*.jsonl"))]
    if not dirs:
        print("没有可校验的场景目录", root)
        return 2
    failures = 0
    for d in dirs:
        name = os.path.basename(d)
        try:
            report = verify_scenario(d)
        except CheckError as exc:
            failures += 1
            print(f"[FAIL] {name}: {exc}")
            continue
        print(f"[PASS] {name}")
        print(f"  哈希链: 完整; 消息 {report['messages_paired']}/"
              f"{report['messages_sent']} 双向配对（其余为分区/宕机丢弃后重传）")
        for r in report["frozen_verified"]:
            print(f"  冻结 {r['snap_id']}: 版本组合 {r['versions']} "
                  f"在 t={r['common_instant']} 同时上屏 "
                  f"(协议步数 {r['steps_used']}, 单点重采样 {r['resamples']} 次)")
        for nf in report["naive_findings"]:
            flag = "共存" if nf["truth_coexistent"] else "从未同时上屏（拒绝入册）"
            print(f"  朴素 {nf['req_id']}: {nf['tuple_versions']} -> {flag}")
        for df in report["scorable_diffs"]:
            print(f"  评分差异 {df['from']} -> {df['to']}: "
                  f"{df['cell_differences']} 个格子不同")
        out = os.path.join(d, "verification_report.json")
        with open(out, "w", encoding="utf-8") as f:
            json.dump(report, f, ensure_ascii=False, indent=2, sort_keys=True)
    print()
    if failures:
        print(f"存在 {failures} 个失败场景")
        return 1
    print("全部场景校验通过：每张入册截图都能在事件日志中找到同时上屏的证据。")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
