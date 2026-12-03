# -*- coding: utf-8 -*-
"""
逐步重放核对工具：第三方按事件时间顺序回放每个终端的哈希链日志，
逐条重建显示版本区间，并在每个观察点/确认点即时核对，
最后对冻结快照做区间求交。输出人类可读的逐步核对轨迹。

用法：python3 -I replay.py <场景目录>
"""
import glob
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from engine import canonical, sha256_text
from verify import check_hash_chain, rebuild_history, version_at, load_jsonl, load_json


def replay(scenario_dir: str) -> int:
    name = os.path.basename(scenario_dir.rstrip("/"))
    print(f"================ 逐步重放核对：{name} ================")
    journals = {}
    for p in sorted(glob.glob(os.path.join(scenario_dir, "journal_*.jsonl"))):
        aid = os.path.basename(p)[len("journal_"):-len(".jsonl")]
        entries = load_jsonl(p)
        check_hash_chain(entries, aid)
        journals[aid] = entries
        print(f"[日志] {aid}: {len(entries)} 条事件，哈希链完整")

    terminals = [a for a in journals if a not in ("coordinator", "naive_reader")]

    # ---- 第一步：按时间序回放 display_change，逐步重建区间 ----
    print("\n--- 第 1 步：回放显示变更，重建版本真实上屏区间 ---")
    for t in terminals:
        cur_v, cur_start = 1, 0.0
        for e in journals[t]:
            if e["type"] == "display_change":
                d = e["detail"]
                print(f"  {t} v{d['old_version']} 上屏 "
                      f"[{cur_start:.3f}, {e['time']:.3f}) "
                      f"格子={d['old_grid']}")
                cur_v = d["old_version"] + 1
                cur_start = e["time"]
        print(f"  {t} v{cur_v} 上屏 [{cur_start:.3f}, 结束) （末版本）")

    histories = {t: rebuild_history(journals[t]) for t in terminals}

    # ---- 第二步：回放观察点与确认事件 ----
    print("\n--- 第 2 步：回放观察登记/确认，核对观察区间自洽 ---")
    for t in terminals:
        regs = {}
        for e in journals[t]:
            if e["type"] == "observation_registered":
                d = e["detail"]
                regs[(d["snap_id"], d["generation"])] = e
                print(f"  {t} 登记 {d['snap_id']} 代次{d['generation']} "
                      f"候选 v{d['proof']['version']} @ t={d['observed_at']:.3f}")
            elif e["type"] == "confirm_ready":
                d = e["detail"]
                key = (d["snap_id"], d["generation"])
                reg = regs.get(key)
                if reg is None:
                    print(f"  [异常] {t} 确认了未登记的观察 {key}")
                    return 1
                v = d["version"]
                t0, tc = reg["detail"]["observed_at"], d["confirmed_at"]
                if version_at(histories[t], t0) != v or version_at(histories[t], tc) != v:
                    print(f"  [异常] {t} 观察区间内版本发生变化")
                    return 1
                print(f"  {t} 确认 {d['snap_id']} 代次{d['generation']} "
                      f"v{v} 在 [{t0:.3f}, {tc:.3f}] 持续显示 ✓")
            elif e["type"] == "observation_stale":
                d = e["detail"]
                print(f"  {t} 观察 {d['snap_id']} 因 {d['change_id']} 过期 "
                      f"（触发单点重采样）")

    # ---- 第三步：对每张冻结快照做区间求交 ----
    print("\n--- 第 3 步：冻结快照区间求交，定位同时上屏瞬间 ---")
    frozen = load_json(os.path.join(scenario_dir, "frozen.json")) or {}
    for sid, rec in sorted(frozen.items()):
        if sha256_text(canonical(
                {k: v for k, v in rec.items() if k != "frozen_hash"})) != rec["frozen_hash"]:
            print(f"  [异常] {sid} frozen_hash 不符")
            return 1
        lo, hi = 0.0, float("inf")
        combo = {}
        for t in terminals:
            wit = rec["witnesses"][t]
            v = rec["tuple"][t]["version"]
            combo[t] = v
            lo = max(lo, wit["observed_at"])
            hi = min(hi, wit["confirmed_at"])
        if lo > hi + 1e-9:
            print(f"  [异常] {sid} 交集为空")
            return 1
        print(f"  {sid} 组合 {combo} 公共瞬间 t={lo:.3f} "
              f"∈ 交集 [{lo:.3f}, {hi:.3f}] ✓ 哈希={rec['frozen_hash'][:12]}…")

    print(f"\n结论：{name} 的 {len(frozen)} 张截图均可逐步核对到真实同时上屏瞬间。")
    return 0


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print(__doc__)
        sys.exit(2)
    sys.exit(replay(sys.argv[1]))
