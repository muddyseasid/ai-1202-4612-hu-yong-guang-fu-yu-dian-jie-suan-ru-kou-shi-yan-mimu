import json
import sqlite3
from typing import Any, Dict, List, Optional, Sequence

from solarrebate.tariff_catalog.contracts import TariffGuideCatalogItem
from solarrebate.plan_recall.contracts import TariffGuideRecallResult
from solarrebate.bucket_health.contracts import TariffGuideSignalBundle
from solarrebate.bucket_health.feedback_buckets import (
    SLR_BREAKER_STATE_KEY,
    slr_advance_experiment_generation,
    slr_current_experiment_generation,
)
from solarrebate.traffic_splitter.contracts import TariffGuideRankingPlan
from solarrebate.traffic_splitter.layer_breaker import slr_select_entries


class TariffGuideRankerService:
    def __init__(self, slr_conn: Optional[sqlite3.Connection] = None) -> None:
        self._slr_conn = slr_conn

    def is_slr_breaker_tripped(self) -> bool:
        if self._slr_conn is None:
            return False
        slr_row = self._slr_conn.execute(
            "SELECT slr_state_json FROM slr_runtime_state WHERE slr_state_key = ?",
            (SLR_BREAKER_STATE_KEY,),
        ).fetchone()
        return bool(json.loads(slr_row[0]).get("tripped", False)) if slr_row else False

    def read_slr_breaker_state(self) -> Dict[str, Any]:
        """返回熔断开关的完整持久化状态（含触发原因、来源与绑定实验世代）。"""
        if self._slr_conn is None:
            return {"tripped": False, "reason": "", "experiment_generation": 1}
        slr_row = self._slr_conn.execute(
            "SELECT slr_state_json FROM slr_runtime_state WHERE slr_state_key = ?",
            (SLR_BREAKER_STATE_KEY,),
        ).fetchone()
        if slr_row is None:
            return {
                "tripped": False,
                "reason": "",
                "source": "",
                "tripped_at": "",
                "experiment_generation": self.current_slr_experiment_generation(),
            }
        slr_doc = json.loads(slr_row[0])
        return {
            "tripped": bool(slr_doc.get("tripped", False)),
            "reason": str(slr_doc.get("reason", "")),
            "source": str(slr_doc.get("source", "")),
            "tripped_at": str(slr_doc.get("tripped_at", "")),
            "experiment_generation": int(
                slr_doc.get("experiment_generation", self.current_slr_experiment_generation())
            ),
        }

    def current_slr_experiment_generation(self) -> int:
        if self._slr_conn is None:
            return 1
        return slr_current_experiment_generation(self._slr_conn)

    def trip_slr_breaker(
        self,
        slr_rsn: str,
        slr_at: str,
        slr_source: str = "manual",
    ) -> Dict[str, Any]:
        """持久化熔断并推进实验世代；同时保留 restriction 世代传播以兼容四维台账校验。"""
        if self._slr_conn is None:
            return {"tripped": True, "reason": slr_rsn, "experiment_generation": 1, "changed": True}
        slr_prev = self.read_slr_breaker_state()
        slr_already = bool(slr_prev.get("tripped"))
        with self._slr_conn:
            slr_exp_gen = slr_advance_experiment_generation(self._slr_conn, slr_at)
            slr_doc = json.dumps(
                {
                    "tripped": True,
                    "reason": slr_rsn,
                    "source": slr_source,
                    "tripped_at": slr_at,
                    "experiment_generation": slr_exp_gen,
                    "already_tripped": slr_already,
                },
                ensure_ascii=False,
            )
            self._slr_conn.execute(
                "INSERT INTO slr_runtime_state (slr_state_key, slr_state_json, slr_updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(slr_state_key) DO UPDATE SET slr_state_json=excluded.slr_state_json, slr_updated_at=excluded.slr_updated_at",
                (SLR_BREAKER_STATE_KEY, slr_doc, slr_at),
            )
            self._slr_conn.execute(
                "UPDATE slr_edition_ledger SET slr_generation = slr_generation + 1, slr_updated_at = ? WHERE slr_domain_slot = ?",
                (slr_at, "restriction"),
            )
        return {
            "tripped": True,
            "reason": slr_rsn,
            "source": slr_source,
            "experiment_generation": slr_exp_gen,
            "changed": not slr_already,
            "already_tripped": slr_already,
        }

    def reset_slr_breaker(self, slr_at: str) -> Dict[str, Any]:
        if self._slr_conn is None:
            return {"tripped": False}
        slr_exp_gen = self.current_slr_experiment_generation()
        slr_doc = json.dumps(
            {
                "tripped": False,
                "reason": "",
                "source": "manual_reset",
                "reset_at": slr_at,
                "experiment_generation": slr_exp_gen,
            },
            ensure_ascii=False,
        )
        with self._slr_conn:
            self._slr_conn.execute(
                "INSERT INTO slr_runtime_state (slr_state_key, slr_state_json, slr_updated_at) VALUES (?, ?, ?) "
                "ON CONFLICT(slr_state_key) DO UPDATE SET slr_state_json=excluded.slr_state_json, slr_updated_at=excluded.slr_updated_at",
                (SLR_BREAKER_STATE_KEY, slr_doc, slr_at),
            )
        return {"tripped": False, "experiment_generation": slr_exp_gen}

    def rank_slr_candidates(
        self,
        slr_rec: TariffGuideRecallResult,
        tariff_plans: Sequence[TariffGuideCatalogItem],
        slr_bundle: TariffGuideSignalBundle,
        slr_limit: int = 5,
        slr_subj: str = "",
        slr_layer: str = "",
        slr_at: str = "2026-12-02T10:00:00Z",
    ) -> TariffGuideRankingPlan:
        slr_eff_layer = slr_layer or "slr_primary"
        if not slr_rec.slr_hits:
            slr_ref = "SLR_REFUSED_NO_AUTHORIZED_EVIDENCE" if "experiment" == "dialog_rag" else ""
            return TariffGuideRankingPlan(
                slr_outcome_code=slr_rec.slr_status,
                slr_entries=(),
                slr_answer=slr_ref,
                slr_exp_layer=slr_eff_layer,
                slr_experiment_gen=self.current_slr_experiment_generation(),
            )
        slr_imap = {it.plan_id: it for it in tariff_plans}
        slr_ptrip = self.is_slr_breaker_tripped()
        slr_tel_breach = bool(slr_bundle.slr_guardrail.slr_breached)
        slr_fb_grd = getattr(slr_bundle, "slr_feedback_guardrail", None)
        slr_fb_breach = bool(slr_fb_grd is not None and getattr(slr_fb_grd, "slr_breached", False))
        slr_guard_breach = slr_tel_breach or slr_fb_breach
        slr_trip = slr_ptrip or slr_guard_breach
        slr_reason_parts: List[str] = []
        if slr_tel_breach and slr_bundle.slr_guardrail.slr_breach_msg:
            slr_reason_parts.append(slr_bundle.slr_guardrail.slr_breach_msg)
        if slr_fb_breach and getattr(slr_fb_grd, "slr_breach_msg", ""):
            slr_reason_parts.append(str(slr_fb_grd.slr_breach_msg))
        if not slr_reason_parts and slr_ptrip:
            slr_reason_parts.append("SLR_PERSISTED_BREAKER")
        slr_rmsg = ",".join(slr_reason_parts)
        if slr_guard_breach and not slr_ptrip and self._slr_conn is not None:
            self.trip_slr_breaker(slr_rmsg or "SLR_GUARDRAIL_BREACH", slr_at=slr_at, slr_source="guardrail")
        slr_exp_gen = self.current_slr_experiment_generation()
        slr_ents, slr_arm = slr_select_entries(
            slr_rec.slr_hits, slr_imap, slr_bundle.slr_signals, slr_limit=slr_limit,
            slr_subj=slr_subj or "anon", slr_layer=slr_eff_layer, slr_tripped=slr_trip,
        )
        return TariffGuideRankingPlan(
            slr_outcome_code="SLR_BREAKER_FALLBACK" if slr_trip else slr_rec.slr_status,
            slr_entries=tuple(slr_ents),
            slr_exp_arm=slr_arm,
            slr_tripped=slr_trip,
            slr_trip_msg=slr_rmsg,
            slr_exp_layer=slr_eff_layer,
            slr_experiment_gen=slr_exp_gen,
        )
