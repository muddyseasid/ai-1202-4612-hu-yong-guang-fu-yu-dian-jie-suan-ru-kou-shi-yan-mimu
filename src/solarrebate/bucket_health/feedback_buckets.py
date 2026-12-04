"""回执核账失败上报的分桶聚合与覆盖率门控护栏（M5 扩展）。

业务语义（与任务护栏规则一一对应）：

1. 农户凭回执上报核账失败后，失败样本**一报即计入**对应
   ``(实验层, 同批批次, 实际分组, 实验世代)`` 桶，桶内失败数实时可见；
2. ``slr_failure_reports.slr_receipt_id`` 唯一约束保证同一回执的失败上报
   （含客户端重试）只落一条样本，桶失败数绝不重复累加；
3. 同批曝光尚未报齐时（覆盖率 / 样本数 / 绝对失败数不足），即使已到达的
   样本失败率很高，也**不得自动熔断**，避免少量失败误停实验；
4. 熔断之后晚到的反馈样本仍写入台账并参与历史桶聚合，保留复盘价值；
5. 自动熔断是实验世代（``slr_experiment_generation``）的跃迁点，熔断当次
   及之后签发的回执都读取并绑定新世代。
"""

from __future__ import annotations

import json
import os
import sqlite3
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Tuple

SLR_EXPERIMENT_GEN_STATE_KEY = "slr_experiment_generation"
SLR_BREAKER_STATE_KEY = "slr_experiment_breaker"

SLR_RESULT_RECONCILE_FAILED = "SLR_RECONCILE_FAILED"

#: 反馈护栏默认阈值：失败率 5%（与双时点遥测护栏 slr_err_lim 对齐）。
SLR_DEFAULT_FAILURE_RATE_LIMIT = 0.05
#: 同批曝光反馈覆盖率下限（已上报样本 / 该批签发回执数，声明预期量时取大值）。
SLR_DEFAULT_MIN_COVERAGE_RATIO = 0.5
#: 单桶至少需要的上报样本数，防止两三条反馈驱动熔断。
SLR_DEFAULT_MIN_REPORTED_SAMPLES = 3
#: 单桶至少需要的失败条数，与样本数双保险。
SLR_DEFAULT_MIN_FAILURE_COUNT = 2

SLR_REASON_COVERAGE_INCOMPLETE = "SLR_FEEDBACK_COVERAGE_INCOMPLETE"
SLR_REASON_MIN_SAMPLES = "SLR_FEEDBACK_MIN_SAMPLES_INSUFFICIENT"
SLR_REASON_MIN_FAILURES = "SLR_FEEDBACK_MIN_FAILURES_INSUFFICIENT"
SLR_REASON_RATE_BREACH = "SLR_FEEDBACK_FAILURE_RATE_BREACH"
SLR_REASON_GUARDRAIL_BREACH = "SLR_RECEIPT_FAILURE_GUARDRAIL_BREACH"


def slr_env_float(slr_name: str, slr_default: float) -> float:
    slr_raw = os.environ.get(slr_name, "").strip()
    if not slr_raw:
        return slr_default
    try:
        return float(slr_raw)
    except ValueError:
        return slr_default


def slr_env_int(slr_name: str, slr_default: int) -> int:
    slr_raw = os.environ.get(slr_name, "").strip()
    if not slr_raw:
        return slr_default
    try:
        return int(slr_raw)
    except ValueError:
        return slr_default


@dataclass(frozen=True)
class TariffGuideFeedbackThresholds:
    """反馈驱动护栏的可配置门限（环境变量 / 请求体均可覆盖默认值）。"""

    slr_failure_rate_limit: float = SLR_DEFAULT_FAILURE_RATE_LIMIT
    slr_min_coverage_ratio: float = SLR_DEFAULT_MIN_COVERAGE_RATIO
    slr_min_reported_samples: int = SLR_DEFAULT_MIN_REPORTED_SAMPLES
    slr_min_failure_count: int = SLR_DEFAULT_MIN_FAILURE_COUNT

    def serialize_slr_thresholds(self) -> Dict[str, Any]:
        return {
            "failure_rate_limit": self.slr_failure_rate_limit,
            "min_coverage_ratio": self.slr_min_coverage_ratio,
            "min_reported_samples": self.slr_min_reported_samples,
            "min_failure_count": self.slr_min_failure_count,
        }


def slr_resolve_feedback_thresholds(slr_payload: Optional[Dict[str, Any]] = None) -> TariffGuideFeedbackThresholds:
    """按 环境变量 -> 请求体/guardrail 字段 -> 内置默认 的优先级解析门限。"""
    slr_thr = TariffGuideFeedbackThresholds(
        slr_failure_rate_limit=slr_env_float("SLR_FB_FAILURE_RATE_LIMIT", SLR_DEFAULT_FAILURE_RATE_LIMIT),
        slr_min_coverage_ratio=slr_env_float("SLR_FB_MIN_COVERAGE_RATIO", SLR_DEFAULT_MIN_COVERAGE_RATIO),
        slr_min_reported_samples=slr_env_int("SLR_FB_MIN_REPORTED_SAMPLES", SLR_DEFAULT_MIN_REPORTED_SAMPLES),
        slr_min_failure_count=slr_env_int("SLR_FB_MIN_FAILURE_COUNT", SLR_DEFAULT_MIN_FAILURE_COUNT),
    )
    if not isinstance(slr_payload, dict):
        return slr_thr
    slr_over = slr_payload.get("guardrail")
    slr_sect = slr_over if isinstance(slr_over, dict) else slr_payload

    def _pick(slr_keys: Sequence[str], slr_cur: float) -> float:
        for slr_k in slr_keys:
            if slr_k in slr_sect and slr_sect[slr_k] is not None:
                try:
                    return float(slr_sect[slr_k])
                except (TypeError, ValueError):
                    continue
        return slr_cur

    return TariffGuideFeedbackThresholds(
        slr_failure_rate_limit=_pick(
            ("failure_rate_limit", "error_rate_limit", "max_failure_rate", "slr_failure_rate_limit"),
            slr_thr.slr_failure_rate_limit,
        ),
        slr_min_coverage_ratio=_pick(
            ("min_coverage_ratio", "coverage_threshold", "min_coverage", "slr_min_coverage_ratio"),
            slr_thr.slr_min_coverage_ratio,
        ),
        slr_min_reported_samples=int(
            _pick(
                ("min_reported_samples", "min_reports", "min_samples", "slr_min_reported_samples"),
                float(slr_thr.slr_min_reported_samples),
            )
        ),
        slr_min_failure_count=int(
            _pick(
                ("min_failure_count", "min_failures", "min_failed", "slr_min_failure_count"),
                float(slr_thr.slr_min_failure_count),
            )
        ),
    )


def slr_current_experiment_generation(slr_conn: sqlite3.Connection) -> int:
    """读取当前实验世代（熔断纪元），缺省为 1。"""
    slr_row = slr_conn.execute(
        "SELECT slr_state_json FROM slr_runtime_state WHERE slr_state_key = ?",
        (SLR_EXPERIMENT_GEN_STATE_KEY,),
    ).fetchone()
    if slr_row is None:
        return 1
    try:
        slr_doc = json.loads(str(slr_row[0]))
        return max(1, int(slr_doc.get("generation", 1)))
    except (ValueError, TypeError, json.JSONDecodeError):
        return 1


def slr_advance_experiment_generation(slr_conn: sqlite3.Connection, slr_at: str) -> int:
    """实验世代单调 +1 并持久化（调用方负责事务提交）。"""
    slr_next = slr_current_experiment_generation(slr_conn) + 1
    slr_doc = json.dumps({"generation": slr_next}, ensure_ascii=False)
    slr_conn.execute(
        "INSERT INTO slr_runtime_state (slr_state_key, slr_state_json, slr_updated_at) VALUES (?, ?, ?) "
        "ON CONFLICT(slr_state_key) DO UPDATE SET slr_state_json=excluded.slr_state_json, slr_updated_at=excluded.slr_updated_at",
        (SLR_EXPERIMENT_GEN_STATE_KEY, slr_doc, slr_at),
    )
    return slr_next


@dataclass(frozen=True)
class TariffGuideFeedbackBucket:
    """单个 实验层/批次/分组/世代 桶的实时计数与门控结论。"""

    slr_layer: str
    slr_batch_id: str
    slr_arm: str
    slr_experiment_gen: int
    slr_issued_exposures: int = 0
    slr_reported_samples: int = 0
    slr_failure_count: int = 0
    slr_declared_expected: int = 0
    slr_coverage_ratio: float = 0.0
    slr_failure_rate: float = 0.0
    slr_exposure_failure_rate: float = 0.0
    slr_coverage_satisfied: bool = False
    slr_samples_satisfied: bool = False
    slr_failures_satisfied: bool = False
    slr_rate_breached: bool = False
    slr_breached: bool = False
    slr_block_reasons: Tuple[str, ...] = field(default_factory=tuple)
    slr_thresholds: TariffGuideFeedbackThresholds = field(default_factory=TariffGuideFeedbackThresholds)

    @property
    def slr_bucket_key(self) -> str:
        return f"{self.slr_layer or '-'}|{self.slr_batch_id or '-'}|{self.slr_arm or '-'}|g{self.slr_experiment_gen}"

    def serialize_slr_feedback_bucket(self) -> Dict[str, Any]:
        return {
            "layer": self.slr_layer,
            "experiment_layer": self.slr_layer,
            "batch_id": self.slr_batch_id,
            "arm": self.slr_arm,
            "assigned_arm": self.slr_arm,
            "group": self.slr_arm,
            "bucket_key": self.slr_bucket_key,
            "bucket": f"{self.slr_layer}:{self.slr_arm}",
            "experiment_generation": self.slr_experiment_gen,
            "issued_exposures": self.slr_issued_exposures,
            "reported_samples": self.slr_reported_samples,
            "failure_count": self.slr_failure_count,
            "failures": self.slr_failure_count,
            "declared_expected_exposures": self.slr_declared_expected,
            "coverage_ratio": round(self.slr_coverage_ratio, 6),
            "coverage": round(self.slr_coverage_ratio, 6),
            "failure_rate": round(self.slr_failure_rate, 6),
            "exposure_failure_rate": round(self.slr_exposure_failure_rate, 6),
            "coverage_satisfied": self.slr_coverage_satisfied,
            "samples_satisfied": self.slr_samples_satisfied,
            "failures_satisfied": self.slr_failures_satisfied,
            "rate_breached": self.slr_rate_breached,
            "breached": self.slr_breached,
            "block_reasons": list(self.slr_block_reasons),
            "breach_reason": ",".join(self.slr_block_reasons),
            "thresholds": self.slr_thresholds.serialize_slr_thresholds(),
        }


@dataclass(frozen=True)
class TariffGuideFeedbackGuardrailSummary:
    """全部受评桶的护栏汇总：任一桶满足全部门控即判定护栏突破。"""

    slr_buckets: Tuple[TariffGuideFeedbackBucket, ...] = field(default_factory=tuple)
    slr_breached: bool = False
    slr_breach_msg: str = ""
    slr_experiment_generation: Optional[int] = None

    def serialize_slr_feedback_guardrail(self) -> Dict[str, Any]:
        return {
            "buckets": [b.serialize_slr_feedback_bucket() for b in self.slr_buckets],
            "breached": self.slr_breached,
            "breach_reason": self.slr_breach_msg,
            "experiment_generation": self.slr_experiment_generation,
            "bucket_count": len(self.slr_buckets),
        }


def slr_evaluate_feedback_bucket(
    slr_layer: str,
    slr_batch_id: str,
    slr_arm: str,
    slr_exp_gen: int,
    slr_issued: int,
    slr_reported: int,
    slr_failures: int,
    slr_declared_expected: int = 0,
    slr_thresholds: Optional[TariffGuideFeedbackThresholds] = None,
) -> TariffGuideFeedbackBucket:
    """对单个桶应用覆盖率门控与失败率阈值，产出可观测结论。"""
    slr_thr = slr_thresholds or TariffGuideFeedbackThresholds()
    slr_denom = max(int(slr_issued), int(slr_declared_expected), 0)
    slr_cov = (float(slr_reported) / slr_denom) if slr_denom > 0 else 0.0
    slr_rate = (float(slr_failures) / float(slr_reported)) if slr_reported > 0 else 0.0
    slr_exp_rate = (float(slr_failures) / slr_denom) if slr_denom > 0 else 0.0

    slr_cov_ok = slr_cov + 1e-9 >= slr_thr.slr_min_coverage_ratio
    slr_samp_ok = int(slr_reported) >= slr_thr.slr_min_reported_samples
    slr_fail_ok = int(slr_failures) >= slr_thr.slr_min_failure_count
    slr_rate_ok = slr_rate > slr_thr.slr_failure_rate_limit

    slr_reasons: List[str] = []
    if not slr_cov_ok:
        slr_reasons.append(SLR_REASON_COVERAGE_INCOMPLETE)
    if not slr_samp_ok:
        slr_reasons.append(SLR_REASON_MIN_SAMPLES)
    if not slr_fail_ok:
        slr_reasons.append(SLR_REASON_MIN_FAILURES)
    if not slr_rate_ok:
        slr_reasons.append(SLR_REASON_RATE_BREACH)

    return TariffGuideFeedbackBucket(
        slr_layer=str(slr_layer or ""),
        slr_batch_id=str(slr_batch_id or ""),
        slr_arm=str(slr_arm or ""),
        slr_experiment_gen=int(slr_exp_gen or 1),
        slr_issued_exposures=int(slr_issued),
        slr_reported_samples=int(slr_reported),
        slr_failure_count=int(slr_failures),
        slr_declared_expected=int(slr_declared_expected),
        slr_coverage_ratio=slr_cov,
        slr_failure_rate=slr_rate,
        slr_exposure_failure_rate=slr_exp_rate,
        slr_coverage_satisfied=slr_cov_ok,
        slr_samples_satisfied=slr_samp_ok,
        slr_failures_satisfied=slr_fail_ok,
        slr_rate_breached=slr_rate_ok,
        slr_breached=not slr_reasons,
        slr_block_reasons=tuple(slr_reasons),
        slr_thresholds=slr_thr,
    )


def slr_collect_feedback_buckets(
    slr_conn: sqlite3.Connection,
    slr_thresholds: Optional[TariffGuideFeedbackThresholds] = None,
    slr_layer_filter: Optional[str] = None,
    slr_experiment_gen: Optional[int] = None,
) -> Tuple[TariffGuideFeedbackBucket, ...]:
    """从回执台账与失败上报台账聚合全部桶并逐桶执行门控评估。"""
    slr_thr = slr_thresholds or TariffGuideFeedbackThresholds()
    slr_rep_map: Dict[Tuple[str, str, str, int], Tuple[int, int]] = {}
    for slr_row in slr_conn.execute(
        "SELECT slr_exp_layer, slr_batch_id, slr_assigned_arm, slr_bound_exp_gen, COUNT(1), COALESCE(MAX(slr_expected_n), 0) "
        "FROM slr_failure_reports GROUP BY 1, 2, 3, 4"
    ).fetchall():
        slr_key = (str(slr_row[0] or ""), str(slr_row[1] or ""), str(slr_row[2] or ""), int(slr_row[3] or 1))
        slr_rep_map[slr_key] = (int(slr_row[4]), int(slr_row[5]))

    slr_rcp_map: Dict[Tuple[str, str, str, int], int] = {}
    for slr_row in slr_conn.execute(
        "SELECT slr_exp_layer, slr_batch_id, slr_assigned_arm, slr_experiment_gen, COUNT(1) "
        "FROM slr_issued_receipts GROUP BY 1, 2, 3, 4"
    ).fetchall():
        slr_key = (str(slr_row[0] or ""), str(slr_row[1] or ""), str(slr_row[2] or ""), int(slr_row[3] or 1))
        slr_rcp_map[slr_key] = int(slr_row[4])

    slr_keys = set(slr_rep_map) | set(slr_rcp_map)
    slr_buckets: List[TariffGuideFeedbackBucket] = []
    for slr_key in sorted(slr_keys, key=lambda k: (k[0], k[1], k[2], k[3])):
        slr_layer, slr_batch, slr_arm, slr_gen = slr_key
        if slr_layer is not None and slr_layer_filter is not None and slr_layer != slr_layer_filter:
            continue
        if slr_experiment_gen is not None and slr_gen != int(slr_experiment_gen):
            continue
        slr_reported, slr_declared = slr_rep_map.get(slr_key, (0, 0))
        slr_issued = slr_rcp_map.get(slr_key, 0)
        # 失败上报台账每行即一条去重后的核账失败样本
        slr_failures = slr_reported
        slr_buckets.append(
            slr_evaluate_feedback_bucket(
                slr_layer=slr_layer,
                slr_batch_id=slr_batch,
                slr_arm=slr_arm,
                slr_exp_gen=slr_gen,
                slr_issued=slr_issued,
                slr_reported=slr_reported,
                slr_failures=slr_failures,
                slr_declared_expected=slr_declared,
                slr_thresholds=slr_thr,
            )
        )
    return tuple(slr_buckets)


def slr_build_feedback_overview(
    slr_conn: sqlite3.Connection,
    slr_payload: Optional[Dict[str, Any]] = None,
    slr_layer: Optional[str] = None,
    slr_experiment_gen: Optional[int] = None,
) -> TariffGuideFeedbackGuardrailSummary:
    """聚合桶并给出整体护栏结论（任一桶突破即整体突破）。"""
    slr_thr = slr_resolve_feedback_thresholds(slr_payload)
    slr_buckets = slr_collect_feedback_buckets(
        slr_conn, slr_thresholds=slr_thr, slr_layer_filter=slr_layer, slr_experiment_gen=slr_experiment_gen
    )
    slr_breached_buckets = [b for b in slr_buckets if b.slr_breached]
    slr_msgs = [
        f"{SLR_REASON_GUARDRAIL_BREACH}@{b.slr_bucket_key}({','.join(b.slr_block_reasons) or SLR_REASON_RATE_BREACH})"
        for b in slr_breached_buckets
    ]
    return TariffGuideFeedbackGuardrailSummary(
        slr_buckets=slr_buckets,
        slr_breached=bool(slr_breached_buckets),
        slr_breach_msg=";".join(slr_msgs),
        slr_experiment_generation=slr_experiment_gen,
    )


class TariffGuideFeedbackBucketService:
    """供管道与 HTTP 层使用的回执失败分桶健康服务。"""

    def __init__(self, slr_conn: sqlite3.Connection) -> None:
        self._slr_conn = slr_conn

    def current_experiment_generation(self) -> int:
        return slr_current_experiment_generation(self._slr_conn)

    def list_buckets(
        self,
        slr_layer: str = "",
        slr_experiment_gen: Optional[int] = None,
        slr_payload: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        slr_summary = slr_build_feedback_overview(
            self._slr_conn,
            slr_payload=slr_payload,
            slr_layer=slr_layer.strip() or None,
            slr_experiment_gen=slr_experiment_gen,
        )
        return [b.serialize_slr_feedback_bucket() for b in slr_summary.slr_buckets]

    def overview(
        self,
        slr_layer: str = "",
        slr_experiment_gen: Optional[int] = None,
        slr_payload: Optional[Dict[str, Any]] = None,
    ) -> TariffGuideFeedbackGuardrailSummary:
        return slr_build_feedback_overview(
            self._slr_conn,
            slr_payload=slr_payload,
            slr_layer=slr_layer.strip() or None,
            slr_experiment_gen=slr_experiment_gen,
        )

    def evaluate_receipt_bucket(
        self,
        slr_layer: str,
        slr_batch_id: str,
        slr_arm: str,
        slr_exp_gen: int,
        slr_payload: Optional[Dict[str, Any]] = None,
    ) -> TariffGuideFeedbackBucket:
        """评估某张回执所属桶的当前门控状态（上报写入后调用）。"""
        slr_thr = slr_resolve_feedback_thresholds(slr_payload)
        slr_buckets = slr_collect_feedback_buckets(
            self._slr_conn, slr_thresholds=slr_thr
        )
        for slr_b in slr_buckets:
            if (
                slr_b.slr_layer == str(slr_layer or "")
                and slr_b.slr_batch_id == str(slr_batch_id or "")
                and slr_b.slr_arm == str(slr_arm or "")
                and slr_b.slr_experiment_gen == int(slr_exp_gen or 1)
            ):
                return slr_b
        # 理论上写入后必有聚合行；兜底按零计数构造一个未突破桶。
        return slr_evaluate_feedback_bucket(
            slr_layer=slr_layer,
            slr_batch_id=slr_batch_id,
            slr_arm=slr_arm,
            slr_exp_gen=slr_exp_gen,
            slr_issued=0,
            slr_reported=0,
            slr_failures=0,
            slr_thresholds=slr_thr,
        )
