import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any, Dict, Optional

from solarrebate.grid_query.contracts import TariffGuideParsedQuery
from solarrebate.eligibility_fence.contracts import TariffGuideVisibilitySnapshot
from solarrebate.traffic_splitter.contracts import TariffGuideRankingPlan
from solarrebate.experiment_audit.contracts import TariffGuideEditionVector, TariffGuideReceiptCheck, SplitReceipt
from solarrebate.experiment_audit.split_receipt import (
    slr_atomic_write_json,
    slr_build_receipt_id,
    slr_compare_editions,
    slr_compute_edition_digest,
)
from solarrebate.bucket_health.feedback_buckets import SLR_RESULT_RECONCILE_FAILED, slr_current_experiment_generation


class TariffGuideStaleReceiptError(RuntimeError):
    def __init__(self, slr_chk: TariffGuideReceiptCheck) -> None:
        super().__init__(slr_chk.slr_block_reason)
        self.slr_check = slr_chk


class TariffGuideReceiptNotFoundError(RuntimeError):
    """回执不存在（农户凭回执上报核账失败的前置条件）。"""

    def __init__(self, slr_receipt_id: str) -> None:
        super().__init__("SLR_RECEIPT_NOT_FOUND")
        self.slr_receipt_id = slr_receipt_id


class TariffGuideAuditService:
    def __init__(self, slr_conn: sqlite3.Connection) -> None:
        self._slr_conn = slr_conn

    def read_slr_editions(self) -> TariffGuideEditionVector:
        slr_rows = self._slr_conn.execute("SELECT slr_domain_slot, slr_generation FROM slr_edition_ledger").fetchall()
        slr_vals = {str(sl): int(gn) for sl, gn in slr_rows}
        return TariffGuideEditionVector(
            slr_lex_g=slr_vals.get("lexicon", 1),
            slr_cat_g=slr_vals.get("catalog", 1),
            slr_res_g=slr_vals.get("restriction", 1),
            slr_tel_g=slr_vals.get("telemetry", 1),
        )

    def issue_slr_receipt(
        self,
        slr_parsed: TariffGuideParsedQuery,
        slr_vis: TariffGuideVisibilitySnapshot,
        slr_plan: TariffGuideRankingPlan,
        slr_cat_gen: int,
        slr_tel_gen: int,
        slr_at: str,
        slr_export: Optional[Path] = None,
        slr_household_id: str = "",
        slr_batch_id: str = "",
        slr_experiment_gen: Optional[int] = None,
        slr_live_editions: Optional[TariffGuideEditionVector] = None,
    ) -> SplitReceipt:
        # 熔断当次路由可能在重排阶段刚推进世代：优先使用管道在重排后回读的在线世代向量，
        # 保证“自动熔断当次发出的回执”也绑定新世代而不是评估前的旧快照。
        slr_editions = slr_live_editions or TariffGuideEditionVector(
            slr_lex_g=slr_parsed.slr_lex_gen,
            slr_cat_g=slr_cat_gen,
            slr_res_g=slr_vis.slr_rest_gen,
            slr_tel_g=slr_tel_gen,
        )
        slr_layer = str(getattr(slr_plan, "slr_exp_layer", "") or "")
        slr_assigned_arm = str(slr_plan.slr_exp_arm or "")
        slr_household_id = str(slr_household_id or "")
        slr_batch_id = str(slr_batch_id or "")
        if slr_experiment_gen is None:
            slr_experiment_gen = slr_current_experiment_generation(self._slr_conn)
        slr_experiment_gen = int(slr_experiment_gen)
        slr_iids = tuple(e.plan_id for e in slr_plan.slr_entries)
        slr_dig = slr_compute_edition_digest(slr_editions, slr_iids, slr_plan.slr_outcome_code)
        # 回执身份纳入户号/实验层/实际分组/批次/世代绑定：同一户同一请求的重试仍幂等，
        # 不同农户在同批曝光中各自持有独立回执，支撑批次覆盖率统计。
        slr_binding = "|".join(
            [slr_household_id or "anon", slr_layer or "slr_primary", slr_assigned_arm or "unknown",
             slr_batch_id or "batch-default", f"g{slr_experiment_gen}"]
        )
        slr_rid = slr_build_receipt_id(slr_at, slr_parsed.rebate_query, slr_dig, slr_binding)
        with self._slr_conn:
            self._slr_conn.execute(
                "INSERT OR REPLACE INTO slr_issued_receipts "
                "(slr_receipt_id, slr_issued_at, slr_query_text, slr_outcome_code, slr_editions_json, "
                "slr_edition_digest, slr_result_ids_json, slr_feedback_cnt, slr_household_id, slr_exp_layer, "
                "slr_assigned_arm, slr_batch_id, slr_experiment_gen) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, "
                "COALESCE((SELECT slr_feedback_cnt FROM slr_issued_receipts WHERE slr_receipt_id = ?), 0), "
                "?, ?, ?, ?, ?)",
                (
                    slr_rid,
                    slr_at,
                    slr_parsed.rebate_query,
                    slr_plan.slr_outcome_code,
                    json.dumps(slr_editions.serialize_slr_editions(), sort_keys=True),
                    slr_dig,
                    json.dumps(list(slr_iids), ensure_ascii=False),
                    slr_rid,
                    slr_household_id,
                    slr_layer,
                    slr_assigned_arm,
                    slr_batch_id,
                    slr_experiment_gen,
                ),
            )
        slr_slip = SplitReceipt(
            slr_receipt_id=slr_rid,
            slr_issued_at=slr_at,
            slr_query_text=slr_parsed.rebate_query,
            slr_outcome_code=slr_plan.slr_outcome_code,
            slr_editions=slr_editions,
            slr_edition_digest=slr_dig,
            slr_item_ids=slr_iids,
            slr_feedback_cnt=0,
            slr_household_id=slr_household_id,
            slr_exp_layer=slr_layer,
            slr_assigned_arm=slr_assigned_arm,
            slr_batch_id=slr_batch_id,
            slr_experiment_gen=slr_experiment_gen,
        )
        if slr_export is not None:
            slr_atomic_write_json(slr_export, slr_slip.serialize_slr_receipt())
        return slr_slip

    def load_slr_receipt(self, slr_receipt_id: str) -> Optional[SplitReceipt]:
        slr_row = self._slr_conn.execute(
            "SELECT slr_receipt_id, slr_issued_at, slr_query_text, slr_outcome_code, slr_editions_json, "
            "slr_edition_digest, slr_result_ids_json, slr_feedback_cnt, slr_household_id, slr_exp_layer, "
            "slr_assigned_arm, slr_batch_id, slr_experiment_gen "
            "FROM slr_issued_receipts WHERE slr_receipt_id = ?",
            (slr_receipt_id,),
        ).fetchone()
        if slr_row is None:
            return None
        slr_ed = json.loads(slr_row[4])
        return SplitReceipt(
            slr_receipt_id=slr_row[0],
            slr_issued_at=slr_row[1],
            slr_query_text=slr_row[2],
            slr_outcome_code=slr_row[3],
            slr_editions=TariffGuideEditionVector(
                slr_lex_g=int(slr_ed["lexicon"]),
                slr_cat_g=int(slr_ed["catalog"]),
                slr_res_g=int(slr_ed["restriction"]),
                slr_tel_g=int(slr_ed["telemetry"]),
            ),
            slr_edition_digest=slr_row[5],
            slr_item_ids=tuple(json.loads(slr_row[6])),
            slr_feedback_cnt=int(slr_row[7]),
            slr_household_id=str(slr_row[8] or ""),
            slr_exp_layer=str(slr_row[9] or ""),
            slr_assigned_arm=str(slr_row[10] or ""),
            slr_batch_id=str(slr_row[11] or ""),
            slr_experiment_gen=int(slr_row[12] or 1),
        )

    def verify_slr_receipt(self, slr_receipt_id: str) -> TariffGuideReceiptCheck:
        slr_slip = self.load_slr_receipt(slr_receipt_id)
        if slr_slip is None:
            return TariffGuideReceiptCheck(slr_receipt_id=slr_receipt_id, slr_valid=False, slr_block_reason="SLR_RECEIPT_NOT_FOUND")
        slr_live = self.read_slr_editions()
        return slr_compare_editions(slr_receipt_id, slr_slip.slr_editions, slr_live)

    def submit_slr_feedback(self, slr_receipt_id: str, slr_note: str, slr_at: str) -> Dict[str, Any]:
        slr_chk = self.verify_slr_receipt(slr_receipt_id)
        if not slr_chk.slr_valid:
            raise TariffGuideStaleReceiptError(slr_chk)
        with self._slr_conn:
            self._slr_conn.execute(
                "UPDATE slr_issued_receipts SET slr_feedback_cnt = slr_feedback_cnt + 1 WHERE slr_receipt_id = ?",
                (slr_receipt_id,),
            )
            self._slr_conn.execute(
                "INSERT INTO slr_runtime_state (slr_state_key, slr_state_json, slr_updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(slr_state_key) DO UPDATE SET slr_state_json=excluded.slr_state_json, slr_updated_at=excluded.slr_updated_at",
                (f"slr_fb:{slr_receipt_id}", json.dumps({"note": slr_note, "at": slr_at}, ensure_ascii=False), slr_at),
            )
        slr_upd = self.load_slr_receipt(slr_receipt_id)
        return {
            "receipt_id": slr_receipt_id,
            "accepted": True,
            "feedback_count": slr_upd.slr_feedback_cnt if slr_upd else 1,
            "live_editions": slr_chk.slr_live_ed,
        }

    def record_slr_failure_report(
        self,
        slr_receipt_id: str,
        slr_payload: Optional[Dict[str, Any]] = None,
        slr_at: str = "2026-12-02T10:00:00Z",
        slr_result_code: str = SLR_RESULT_RECONCILE_FAILED,
    ) -> Dict[str, Any]:
        """凭回执登记一条核账失败样本。

        - 回执不存在抛 ``TariffGuideReceiptNotFoundError``（HTTP 映射 404）；
        - 同一回执已有失败样本时返回 ``duplicate=True`` 且**不新增台账行、不递增桶计数**，
          从而保证客户端重试幂等；
        - 不做四维世代新鲜度拦截：熔断后或上游变更后晚到的失败样本仍落库，供复盘。
        """
        slr_payload = slr_payload if isinstance(slr_payload, dict) else {}
        slr_slip = self.load_slr_receipt(slr_receipt_id)
        if slr_slip is None:
            raise TariffGuideReceiptNotFoundError(slr_receipt_id)
        slr_note = str(slr_payload.get("note", slr_payload.get("reason", slr_payload.get("message", ""))) or "")
        try:
            slr_expected = int(
                slr_payload.get(
                    "expected_exposures",
                    slr_payload.get("batch_size", slr_payload.get("exposure_count", slr_payload.get("planned_exposures", 0))),
                )
                or 0
            )
        except (TypeError, ValueError):
            slr_expected = 0
        slr_report_id = "SFR-" + hashlib.sha256(
            f"{slr_receipt_id}|{slr_result_code}".encode("utf-8")
        ).hexdigest()[:12].upper()

        slr_existing = self._slr_conn.execute(
            "SELECT slr_report_id, slr_reported_at FROM slr_failure_reports WHERE slr_receipt_id = ?",
            (slr_receipt_id,),
        ).fetchone()
        if slr_existing is not None:
            return {
                "report_id": str(slr_existing[0]),
                "duplicate": True,
                "reported_at": str(slr_existing[1]),
                "result_code": slr_result_code,
                "receipt": slr_slip,
            }

        with self._slr_conn:
            self._slr_conn.execute(
                "INSERT INTO slr_failure_reports "
                "(slr_report_id, slr_receipt_id, slr_household_id, slr_exp_layer, slr_assigned_arm, "
                "slr_batch_id, slr_bound_exp_gen, slr_result_code, slr_note, slr_expected_n, "
                "slr_payload_json, slr_reported_at, slr_ingested_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    slr_report_id,
                    slr_receipt_id,
                    slr_slip.slr_household_id,
                    slr_slip.slr_exp_layer,
                    slr_slip.slr_assigned_arm,
                    slr_slip.slr_batch_id,
                    slr_slip.slr_experiment_gen,
                    slr_result_code,
                    slr_note,
                    slr_expected,
                    json.dumps(slr_payload, ensure_ascii=False, sort_keys=True),
                    slr_at,
                    slr_at,
                ),
            )
            # 回执反馈次数只在首次失败上报时 +1；重试走 duplicate 分支不再累加。
            self._slr_conn.execute(
                "UPDATE slr_issued_receipts SET slr_feedback_cnt = slr_feedback_cnt + 1 WHERE slr_receipt_id = ?",
                (slr_receipt_id,),
            )
        return {
            "report_id": slr_report_id,
            "duplicate": False,
            "reported_at": slr_at,
            "result_code": slr_result_code,
            "receipt": slr_slip,
        }

    #: 语义别名，便于按“提交失败上报”的命名调用。
    submit_slr_failure_report = record_slr_failure_report
    submit_slr_failure_feedback = record_slr_failure_report
    report_slr_receipt_failure = record_slr_failure_report
