"""户用光伏余电结算入口实验主业务编排管道：串联 7 个独立子包并维护四维版本同步。"""

from __future__ import annotations

import threading
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

from solarrebate.db_store import SolarGridLedger
from solarrebate.grid_query.service import TariffGuideLexiconService
from solarrebate.tariff_catalog.service import TariffGuideCatalogConflictError, TariffGuideCatalogService
from solarrebate.eligibility_fence.service import TariffGuideRestrictionService
from solarrebate.plan_recall.service import TariffGuideRecallService
from solarrebate.bucket_health.service import TariffGuideTelemetryService
from solarrebate.bucket_health.feedback_buckets import TariffGuideFeedbackBucketService
from solarrebate.traffic_splitter.service import TariffGuideRankerService
from solarrebate.experiment_audit.service import (
    TariffGuideAuditService,
    TariffGuideReceiptNotFoundError,
    TariffGuideStaleReceiptError,
)
from solarrebate.experiment_audit.failure_report import slr_detect_failure_report


class RebateRouterPipeline:
    """负责户用光伏余电结算入口实验的在线检索、暂存发布、回滚、禁售更新与回执核验。"""

    def __init__(self, store: SolarGridLedger) -> None:
        self.slr_store = store
        self.slr_lock = threading.RLock()
        conn = store.connection
        self.slr_lexicon = TariffGuideLexiconService(conn)
        self.slr_catalog = TariffGuideCatalogService(conn)
        self.slr_restriction = TariffGuideRestrictionService(conn)
        self.slr_recall = TariffGuideRecallService()
        self.slr_telemetry = TariffGuideTelemetryService(conn)
        self.slr_ranker = TariffGuideRankerService(conn)
        self.slr_audit = TariffGuideAuditService(conn)
        self.slr_feedback_buckets = TariffGuideFeedbackBucketService(conn)

    def read_slr_status(self) -> Dict[str, Any]:
        """汇总数据库模式、表记录数、四维世代、实验世代与熔断状态。"""
        with self.slr_lock:
            editions = self.slr_audit.read_slr_editions()
            breaker_state = self.slr_ranker.read_slr_breaker_state()
            return {
                "service": "solarrebate",
                "title": "户用光伏余电结算入口实验",
                "mode": "experiment",
                "db_path": str(self.slr_store.slr_db_path),
                "journal_mode": self.slr_store.read_slr_journal_mode(),
                "editions": editions.serialize_slr_editions(),
                "active_schema": self.slr_telemetry.active_slr_schema(),
                "breaker_tripped": self.slr_ranker.is_slr_breaker_tripped(),
                "breaker": breaker_state,
                "experiment_generation": self.slr_ranker.current_slr_experiment_generation(),
                "counts": self.slr_store.fetch_slr_counts(),
            }

    def execute_slr_query(
        self,
        query_text: str,
        at: str = "2026-12-02T10:00:00Z",
        zone: str = "",
        limit: int = 5,
        user_id: Optional[str] = None,
        subject_id: str = "",
        layer: str = "",
        history: Optional[Sequence[str]] = None,
        export_receipt_path: Optional[Path] = None,
        household_id: Optional[str] = None,
        batch_id: str = "",
    ) -> Dict[str, Any]:
        """执行从词典解析、禁售过滤、双路召回、双时点遥测到重排与回执签发的完整链路。

        余电结算引导始终由本现有路由（``/api/v1/rebates``）产出；回执落库户号、
        实验层、实际分组与签发时的实验世代，自动熔断当次跃迁后的新世代也会被本回执绑定。
        """
        with self.slr_lock:
            parsed = self.slr_lexicon.parse_slr_request(
                query_text,
                at,
                history,
            )
            items = self.slr_catalog.list_slr_items()
            cat_gen = self.slr_catalog.current_slr_cat_gen()
            visibility = self.slr_restriction.evaluate_slr_items(
                items,
                at,
                user_id,
            )
            recall_res = self.slr_recall.retrieve_slr_candidates(
                parsed,
                items,
                visibility,
                zone,
            )
            bundle = self.slr_telemetry.resolve_slr_bundle(items, at)
            plan = self.slr_ranker.rank_slr_candidates(
                recall_res,
                items,
                bundle,
                limit,
                subject_id,
                layer,
                at,
            )
            # 重排阶段可能刚因护栏突破触发自动熔断并推进世代；回执必须回读最新世代向量，
            # 使“自动熔断当次发出的回执”与之后所有回执一样绑定新世代。
            live_editions = self.slr_audit.read_slr_editions()
            effective_household = str(household_id or subject_id or user_id or "").strip()
            slip = self.slr_audit.issue_slr_receipt(
                parsed,
                visibility,
                plan,
                cat_gen,
                bundle.slr_tel_gen,
                at,
                export_receipt_path,
                slr_household_id=effective_household,
                slr_batch_id=str(batch_id or "").strip(),
                slr_experiment_gen=plan.slr_experiment_gen,
                slr_live_editions=live_editions,
            )
            plan_data = plan.serialize_slr_plan()
            return {
                "service": "solarrebate",
                "evaluated_at": at,
                "outcome_code": plan_data["outcome_code"],
                "settlement_guides": plan_data["settlement_guides"],
                "quota_allocation": plan_data["quota_allocation"],
                "experiment_arm": plan_data["experiment_arm"],
                "experiment_layer": plan_data["experiment_layer"],
                "experiment_generation": plan_data["experiment_generation"],
                "household_id": slip.slr_household_id,
                "breaker_tripped": plan_data["breaker_tripped"],
                "breaker_reason": plan_data["breaker_reason"],
                "grounded_answer": plan_data["grounded_answer"],
                "query_analysis": parsed.serialize_slr_query(),
                "visibility": visibility.serialize_slr_visibility(),
                "recall": recall_res.serialize_slr_recall(),
                "telemetry": bundle.serialize_slr_bundle(),
                "receipt": slip.serialize_slr_receipt(),
            }

    def upsert_slr_lexicon_rule(self, payload: Dict[str, Any], at: str) -> Dict[str, Any]:
        with self.slr_lock:
            return self.slr_lexicon.upsert_slr_rule(payload, at)

    def list_slr_lexicon_rules(self) -> List[Dict[str, Any]]:
        with self.slr_lock:
            return [r.serialize_slr_rule() for r in self.slr_lexicon.list_slr_rules()]

    def stage_slr_catalog_batch(
        self,
        batch_id: str,
        rows: Sequence[Dict[str, Any]],
        at: str,
    ) -> Dict[str, Any]:
        with self.slr_lock:
            summary = self.slr_catalog.stage_slr_batch(batch_id, rows, at)
            return summary.serialize_slr_stage()

    def publish_slr_catalog_batch(
        self,
        batch_id: str,
        expected_generation: int,
        at: str,
    ) -> Dict[str, Any]:
        with self.slr_lock:
            edition = self.slr_catalog.publish_slr_batch(batch_id, expected_generation, at)
            return edition.serialize_slr_edition()

    def restore_slr_catalog_generation(
        self,
        target_generation: int,
        expected_generation: int,
        at: str,
    ) -> Dict[str, Any]:
        with self.slr_lock:
            edition = self.slr_catalog.restore_slr_generation(target_generation, expected_generation, at)
            return edition.serialize_slr_edition()

    def list_slr_catalog_items(self) -> List[Dict[str, Any]]:
        with self.slr_lock:
            return [it.serialize_slr_item() for it in self.slr_catalog.list_slr_items()]

    def set_slr_restriction(self, payload: Dict[str, Any], at: str) -> Dict[str, Any]:
        with self.slr_lock:
            return self.slr_restriction.set_slr_restriction(payload, at)

    def upsert_slr_grant(self, payload: Dict[str, Any], at: str) -> Dict[str, Any]:
        with self.slr_lock:
            return self.slr_restriction.upsert_slr_grant(payload, at)

    def ingest_slr_telemetry(self, payload: Dict[str, Any], at: str) -> Dict[str, Any]:
        with self.slr_lock:
            return self.slr_telemetry.ingest_slr_point(payload, at)

    def trip_slr_breaker(self, reason: str, at: str) -> Dict[str, Any]:
        with self.slr_lock:
            return self.slr_ranker.trip_slr_breaker(reason, at)

    def reset_slr_breaker(self, at: str) -> Dict[str, Any]:
        with self.slr_lock:
            return self.slr_ranker.reset_slr_breaker(at)

    def verify_slr_receipt(self, receipt_id: str) -> Dict[str, Any]:
        with self.slr_lock:
            chk = self.slr_audit.verify_slr_receipt(receipt_id)
            return chk.serialize_slr_check()

    def submit_slr_feedback(self, receipt_id: str, note: str, at: str) -> Dict[str, Any]:
        with self.slr_lock:
            return self.slr_audit.submit_slr_feedback(receipt_id, note, at)

    def submit_slr_feedback_request(self, receipt_id: str, body: Dict[str, Any], at: str) -> Dict[str, Any]:
        """统一反馈入口：按请求体识别核账失败上报并转入护栏链路，其余沿用通用确认反馈。"""
        with self.slr_lock:
            failure_code = slr_detect_failure_report(body)
            if failure_code is not None:
                return self._submit_slr_receipt_failure_locked(receipt_id, body, at, failure_code)
            note = str(body.get("note", body.get("feedback", body.get("message", "verified"))) or "verified")
            return self.slr_audit.submit_slr_feedback(receipt_id, note, at)

    def submit_slr_receipt_failure(
        self,
        receipt_id: str,
        payload: Optional[Dict[str, Any]] = None,
        at: str = "2026-12-02T10:00:00Z",
        result_code: str = "SLR_RECONCILE_FAILED",
    ) -> Dict[str, Any]:
        """农户凭回执上报核账失败：幂等入桶、覆盖率门控评估、必要时自动熔断并跃迁实验世代。"""
        with self.slr_lock:
            return self._submit_slr_receipt_failure_locked(
                receipt_id, payload if isinstance(payload, dict) else {}, at, result_code
            )

    #: 多命名别名，兼容不同调用方对“失败上报”的命名习惯。
    report_slr_failure = submit_slr_receipt_failure
    submit_failure_report = submit_slr_receipt_failure
    record_slr_failure = submit_slr_receipt_failure

    def _submit_slr_receipt_failure_locked(
        self,
        receipt_id: str,
        payload: Dict[str, Any],
        at: str,
        result_code: str,
    ) -> Dict[str, Any]:
        was_tripped_before = self.slr_ranker.is_slr_breaker_tripped()
        recorded = self.slr_audit.record_slr_failure_report(receipt_id, payload, at, result_code)
        slip = recorded["receipt"]
        bucket = self.slr_feedback_buckets.evaluate_receipt_bucket(
            slr_layer=slip.slr_exp_layer or "slr_primary",
            slr_batch_id=slip.slr_batch_id,
            slr_arm=slip.slr_assigned_arm or "",
            slr_exp_gen=slip.slr_experiment_gen,
            slr_payload=payload,
        )
        auto_tripped = False
        trip_info: Dict[str, Any] = {}
        if bucket.slr_breached and not self.slr_ranker.is_slr_breaker_tripped():
            trip_info = self.slr_ranker.trip_slr_breaker(
                bucket.slr_block_reasons and ",".join(bucket.slr_block_reasons)
                or "SLR_RECEIPT_FAILURE_GUARDRAIL_BREACH",
                slr_at=at,
                slr_source="receipt_failure",
            )
            auto_tripped = bool(trip_info.get("changed", True))
        breaker_state = self.slr_ranker.read_slr_breaker_state()
        live_gen = self.slr_ranker.current_slr_experiment_generation()
        updated_slip = self.slr_audit.load_slr_receipt(receipt_id)
        return {
            "receipt_id": receipt_id,
            "accepted": True,
            "duplicate": bool(recorded["duplicate"]),
            "report_id": recorded["report_id"],
            "report_kind": result_code,
            "result_code": result_code,
            "reported_at": recorded["reported_at"],
            "household_id": slip.slr_household_id,
            "experiment_layer": slip.slr_exp_layer,
            "assigned_arm": slip.slr_assigned_arm,
            "actual_group": slip.slr_assigned_arm,
            "bucket_key": bucket.slr_bucket_key,
            "bucket": bucket.serialize_slr_feedback_bucket(),
            "bucket_health": bucket.serialize_slr_feedback_bucket(),
            "guardrail": bucket.serialize_slr_feedback_bucket(),
            "failure_count": bucket.slr_failure_count,
            "failures": bucket.slr_failure_count,
            "reported_samples": bucket.slr_reported_samples,
            "coverage_ratio": bucket.slr_coverage_ratio,
            "receipt_experiment_generation": slip.slr_experiment_gen,
            "experiment_generation": live_gen,
            "experiment_generation_after": live_gen,
            "breaker_tripped": bool(breaker_state["tripped"]),
            "breaker_reason": breaker_state.get("reason", ""),
            "breaker_source": breaker_state.get("source", ""),
            "auto_tripped": auto_tripped,
            "already_tripped": was_tripped_before,
            "late_sample": bool(was_tripped_before),
            "after_breaker": bool(was_tripped_before),
            "feedback_count": updated_slip.slr_feedback_cnt if updated_slip else 1,
        }

    def list_slr_feedback_buckets(self, layer: str = "", experiment_generation: Optional[int] = None) -> Dict[str, Any]:
        """返回回执失败分桶计数与覆盖率门控全景（运维巡检 / 复盘）。"""
        with self.slr_lock:
            overview = self.slr_feedback_buckets.overview(
                slr_layer=layer,
                slr_experiment_gen=experiment_generation,
            )
            return {
                "service": "solarrebate",
                "experiment_generation": self.slr_ranker.current_slr_experiment_generation(),
                "breaker_tripped": self.slr_ranker.is_slr_breaker_tripped(),
                "guardrail": overview.serialize_slr_feedback_guardrail(),
                "buckets": [b.serialize_slr_feedback_bucket() for b in overview.slr_buckets],
            }


TariffGuidePipelineConflictError = TariffGuideCatalogConflictError
TariffGuidePipelineStaleReceiptError = TariffGuideStaleReceiptError
TariffGuidePipelineReceiptNotFoundError = TariffGuideReceiptNotFoundError
