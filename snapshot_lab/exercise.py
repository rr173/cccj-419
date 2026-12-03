# -*- coding: utf-8 -*-
"""
整理练习领域模型（与具体消息协议无关的纯函数部分）。

练习题面来自一张已有的冻结截图：
  - 答题格按"截图成员顺序 + 各屏格子顺序"逐格展开成一维答题格；
  - 初始答题格与原图同形（等长、逐格可比对）；
  - 交卷时按开题截图的原始格子值，判出正确格数与错格位置。

换机续做所需的完整练习状态也在这里定义打包/校验函数，
保证目标终端拿到的是"原题 + 完整答题格 + 已确认操作结果"。
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional, Tuple

from engine import canonical, sha256_text


# ------------------------------------------------------------- 题面展开
def build_cell_order(frozen_record: dict) -> List[Tuple[str, int]]:
    """截图成员顺序 × 各屏格子顺序，逐格对应。

    返回 [(member, cell_index), ...]，第 k 个元素即第 k 个答题格
    对应的截图成员与其屏内格子下标。
    """
    order: List[Tuple[str, int]] = []
    for member in frozen_record["members"]:
        grid = frozen_record["tuple"][member]["grid"]
        for idx in range(len(grid)):
            order.append((member, idx))
    return order


def build_originals(frozen_record: dict,
                    cell_order: List[Tuple[str, int]]) -> List[int]:
    """按答题格顺序展开的截图原始格子值（交卷评分基准）。"""
    return [frozen_record["tuple"][m]["grid"][i] for (m, i) in cell_order]


def make_header(ex_id: str, frozen_record: dict,
                initial_answer: List[int]) -> Dict[str, Any]:
    """构造不可变练习题面（开题后永不改变，随换机整体搬运）。"""
    cell_order = build_cell_order(frozen_record)
    originals = build_originals(frozen_record, cell_order)
    if len(initial_answer) != len(originals):
        raise ValueError(
            f"练习 {ex_id}: 初始答题格 {len(initial_answer)} 格与截图 "
            f"{len(originals)} 格不同形")
    header = {
        "ex_id": ex_id,
        "frozen_snap_id": frozen_record["snap_id"],
        "frozen_hash": frozen_record["frozen_hash"],
        "cell_order": [[m, i] for (m, i) in cell_order],
        "originals": list(originals),
        "initial_answer": list(initial_answer),
        "cell_count": len(originals),
    }
    header["header_hash"] = sha256_text(canonical(
        {k: v for k, v in header.items() if k != "header_hash"}))
    return header


# ---------------------------------------------------------------- 评分
def grade(answer: List[int], originals: List[int]) -> Dict[str, Any]:
    """按开题截图判出正确格数与错格位置（纯函数，两端各自可算）。"""
    if len(answer) != len(originals):
        raise ValueError("答题格与题面格数不一致，无法评分")
    wrong = [i for i, (a, o) in enumerate(zip(answer, originals)) if a != o]
    return {
        "total": len(originals),
        "correct": len(originals) - len(wrong),
        "wrong_positions": wrong,
    }


def apply_swap(answer: List[int], i: int, j: int) -> List[int]:
    """返回交换两个答题格后的新答题格（不改入参）。"""
    out = list(answer)
    out[i], out[j] = out[j], out[i]
    return out


def same_term(a: Optional[dict], b: Optional[dict]) -> bool:
    """代次相等：同一练习内代次号唯一标识一个负责代次（id 仅作描述）。"""
    if a is None or b is None:
        return a is b
    return a.get("number") == b.get("number")


def replay_answer(header: dict, ops: List[dict]) -> List[int]:
    """从初始答题格开始，按确认顺序重放全部交换，得到应有的答题格。

    用于换机安装时独立核验：不信任单独搬运的 answer 字段，
    只认初始题面 + 已确认操作序列。submit 不改变答题格。
    """
    answer = list(header["initial_answer"])
    for op in ops:
        if op["kind"] == "swap":
            answer = apply_swap(answer, op["i"], op["j"])
        elif op["kind"] == "submit":
            continue
        else:
            raise ValueError(f"未知操作类型 {op.get('kind')}")
    return answer


# ------------------------------------------------- 换机状态快照打包/核验
def compact_ops(state: dict) -> List[dict]:
    """按确认顺序导出已确认操作（含当时返回的结果）。"""
    return [state["ops"][op_id]["op"] | {"result": state["ops"][op_id]["result"]}
            for op_id in state["op_order"]]


def build_handoff_state(state: dict) -> dict:
    """源终端打包：原题哈希、当前答题格、全部已确认操作与结果、交卷情况。"""
    return {
        "ex_id": state["header"]["ex_id"],
        "header_hash": state["header"]["header_hash"],
        "term": state["term"],
        "answer": list(state["answer"]),
        "ops": compact_ops(state),
        "submission": (None if state["submission"] is None
                       else dict(state["submission"])),
    }


def verify_handoff_state(header: dict, handoff: dict) -> Optional[str]:
    """目标端/后台安装前核验。返回 None 表示通过，否则给出拒绝原因。"""
    if handoff["header_hash"] != header["header_hash"]:
        return "header_mismatch"
    replay = replay_answer(header, [dict(o) for o in handoff["ops"]])
    if replay != handoff["answer"]:
        return "answer_ops_inconsistent"
    sub = handoff.get("submission")
    if sub is not None:
        if sub.get("answer") != handoff["answer"]:
            return "submission_answer_mismatch"
        expect = grade(handoff["answer"], header["originals"])
        if sub.get("result") != expect:
            return "submission_grade_mismatch"
    return None
