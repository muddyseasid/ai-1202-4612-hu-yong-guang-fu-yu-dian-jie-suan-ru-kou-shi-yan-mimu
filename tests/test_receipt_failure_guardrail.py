"""回执核账失败上报 → 分桶计数 → 覆盖率门控护栏 → 自动熔断与实验世代绑定。

对应业务护栏规则：
- 余电结算引导仍由既有 /api/v1/rebates 路由产出；
- 农户凭回执上报核账失败，失败一报即计入桶，护栏据此更新分流（熔断回退对照组）；
- 同批曝光未报齐时少量失败不得误停（覆盖率/样本门控）；
- 熔断后晚到样本仍落库可复盘；
- 回执持久化户号、实验层与实际分组；
- 同一回执重试幂等，桶失败数不重复累加；
- 自动熔断当次及之后签发的回执绑定新实验世代。
"""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any, Dict, Tuple

from solarrebate.cli import run_slr_cli
from solarrebate.db_store import SolarGridLedger
from solarrebate.http_app import create_slr_http_server
from solarrebate.pipeline import RebateRouterPipeline
from solarrebate.seed_loader import load_slr_baseline_seed
from solarrebate.bucket_health.feedback_buckets import (
    slr_evaluate_feedback_bucket,
    slr_resolve_feedback_thresholds,
)
from solarrebate.experiment_audit.failure_report import slr_detect_failure_report


QUERY = "屋顶卖电核对 余电"
AT = "2026-12-02T12:00:00Z"
ZONE = "鲁南农网"


class TestReceiptFailureGuardrailHttp(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "receipt_guard.sqlite3"
        self.store = SolarGridLedger(self.db_path)
        load_slr_baseline_seed(self.store.connection)
        self.pipe = RebateRouterPipeline(self.store)
        self.server = create_slr_http_server("127.0.0.1", 0, self.pipe)
        self.port = int(self.server.server_address[1])
        self._thread = threading.Thread(target=self.server.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True)
        self._thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self._thread.join(timeout=2.0)
        self.store.close()
        self._tmp.cleanup()

    def _http(self, method: str, path: str, body: Dict[str, Any] | None = None) -> Tuple[int, Dict[str, Any]]:
        url = f"http://127.0.0.1:{self.port}{path}"
        data = json.dumps(body, ensure_ascii=False).encode("utf-8") if body is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=5.0) as resp:
                return int(resp.status), json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as err:
            return int(err.code), json.loads(err.read().decode("utf-8"))

    def _issue(self, household: str, layer: str = "guard_layer", batch: str = "BATCH-1", subject: str | None = None,
               at: str = AT) -> Dict[str, Any]:
        st, qr = self._http(
            "POST",
            "/api/v1/rebates",
            {
                "query": QUERY,
                "at": at,
                "zone": ZONE,
                "household_id": household,
                "subject_id": subject or household,
                "layer": layer,
                "batch_id": batch,
            },
        )
        self.assertEqual(st, 200, qr)
        self.assertGreaterEqual(len(qr["settlement_guides"]), 1)
        return qr

    def _report_failure(self, rid: str, body: Dict[str, Any] | None = None, route: str = "feedback") -> Tuple[int, Dict[str, Any]]:
        path = f"/api/v1/receipts/{rid}/{route}"
        return self._http("POST", path, body if body is not None else {"failure": True, "note": "核账失败"})

    def test_route_still_emits_guides_and_receipt_stores_binding(self) -> None:
        """规则1+5：现有路由仍出结算引导；回执存下户号、实验层与实际分组。"""
        qr = self._issue("HH-001", layer="layer_binding", batch="B-X")
        rc = qr["receipt"]
        self.assertTrue(rc["receipt_id"].startswith("SPL-"))
        self.assertEqual(rc["household_id"], "HH-001")
        self.assertEqual(rc["experiment_layer"], "layer_binding")
        self.assertIn(rc["assigned_arm"], ("control", "treatment"))
        self.assertEqual(rc["layer"], "layer_binding")
        self.assertEqual(rc["experiment_arm"], rc["assigned_arm"])
        self.assertEqual(rc["experiment_generation"], 1)
        self.assertEqual(qr["household_id"], "HH-001")
        self.assertEqual(qr["experiment_layer"], "layer_binding")

        row = self.store.connection.execute(
            "SELECT slr_household_id, slr_exp_layer, slr_assigned_arm, slr_batch_id, slr_experiment_gen "
            "FROM slr_issued_receipts WHERE slr_receipt_id = ?",
            (rc["receipt_id"],),
        ).fetchone()
        self.assertEqual(row, ("HH-001", "layer_binding", rc["assigned_arm"], "B-X", 1))

    def test_distinct_households_get_distinct_receipts_in_same_batch(self) -> None:
        """同批不同户号各自持有独立回执（覆盖率统计的曝光分母）。"""
        rids = set()
        for i in range(1, 7):
            qr = self._issue(f"HH-B{i:03d}", layer="batch_layer", batch="BATCH-COV")
            rid = qr["receipt"]["receipt_id"]
            self.assertNotIn(rid, rids)
            rids.add(rid)
        self.assertEqual(len(rids), 6)
        cnt = self.store.connection.execute(
            "SELECT COUNT(1) FROM slr_issued_receipts WHERE slr_batch_id = 'BATCH-COV'"
        ).fetchone()[0]
        self.assertEqual(cnt, 6)

    def test_failure_count_immediate_and_retry_idempotent(self) -> None:
        """规则3前半+6：失败一报即入桶；同一回执重试不重复累加。"""
        qr = self._issue("HH-IDEM-1", layer="idem_layer", batch="B-IDEM", subject="idem-subject-1")
        rid = qr["receipt"]["receipt_id"]
        arm = qr["receipt"]["assigned_arm"]

        st, res = self._report_failure(rid, {"failure": True})
        self.assertEqual(st, 200, res)
        self.assertTrue(res["accepted"])
        self.assertFalse(res["duplicate"])
        self.assertEqual(res["household_id"], "HH-IDEM-1")
        self.assertEqual(res["experiment_layer"], "idem_layer")
        self.assertEqual(res["assigned_arm"], arm)
        self.assertEqual(res["bucket"]["failure_count"], 1)
        self.assertEqual(res["bucket"]["reported_samples"], 1)
        self.assertFalse(res["breaker_tripped"])

        # 重试同一回执（不同失败标记写法）→ 幂等返回，桶计数仍为 1。
        st2, res2 = self._report_failure(rid, {"result": "核账失败", "note": "retry"})
        self.assertEqual(st2, 200, res2)
        self.assertTrue(res2["duplicate"])
        self.assertEqual(res2["bucket"]["failure_count"], 1)
        self.assertEqual(res2["feedback_count"], 1)

        # 专用 /failure 路由重复上报同样去重。
        st3, res3 = self._report_failure(rid, {"type": "reconcile_failed"}, route="failure")
        self.assertEqual(st3, 200, res3)
        self.assertTrue(res3["duplicate"])
        self.assertEqual(res3["bucket"]["failure_count"], 1)

        stb, buckets = self._http("GET", "/api/v1/buckets?layer=idem_layer")
        self.assertEqual(stb, 200)
        target = [b for b in buckets["buckets"] if b["arm"] == arm]
        self.assertEqual(len(target), 1)
        self.assertEqual(target[0]["failure_count"], 1)
        rows = self.store.connection.execute("SELECT COUNT(1) FROM slr_failure_reports").fetchone()[0]
        self.assertEqual(rows, 1)

    def test_sparse_batch_reports_do_not_false_trip(self) -> None:
        """规则3后半：同批曝光没报齐时，少量失败不得误停实验，但计数立即生效。"""
        rids = []
        for i in range(1, 11):
            # 同一分流主体 → 同批全部落入同一实际分组桶，构造确定的批次覆盖率场景。
            qr = self._issue(f"HH-SPARSE-{i:02d}", layer="sparse_layer", batch="B-SPARSE",
                              subject="sparse-shared-subject")
            rids.append(qr["receipt"]["receipt_id"])

        st1, r1 = self._report_failure(rids[0], {"failure": True})
        self.assertEqual(st1, 200)
        self.assertEqual(r1["bucket"]["failure_count"], 1)
        self.assertFalse(r1["breaker_tripped"])
        self.assertFalse(r1["bucket"]["breached"])
        self.assertIn("SLR_FEEDBACK", ",".join(r1["bucket"]["block_reasons"]))

        st2, r2 = self._report_failure(rids[1], {"failure": True})
        self.assertEqual(st2, 200)
        self.assertEqual(r2["bucket"]["failure_count"], 2)
        self.assertFalse(r2["breaker_tripped"], "仅 2 条上报不得触发自动熔断")
        self.assertEqual(self.pipe.read_slr_status()["breaker_tripped"], False)
        self.assertEqual(self.pipe.read_slr_status()["experiment_generation"], 1)

        stb, buckets = self._http("GET", "/api/v1/buckets?layer=sparse_layer")
        self.assertEqual(stb, 200)
        self.assertEqual(buckets["breaker_tripped"], False)
        bucket = buckets["buckets"][0]
        self.assertEqual(bucket["issued_exposures"], 10)
        self.assertEqual(bucket["failure_count"], 2)
        self.assertLess(bucket["coverage_ratio"], 0.5)

    def test_coverage_gate_trips_and_new_receipt_binds_new_generation(self) -> None:
        """规则2+7：覆盖率门限满足后失败护栏自动熔断并跃迁世代；当次之后回执绑定新世代。"""
        rids = []
        for i in range(1, 7):
            qr = self._issue(f"HH-TRIP-{i:02d}", layer="trip_layer", batch="B-TRIP",
                              subject="trip-shared-subject")
            rids.append(qr["receipt"]["receipt_id"])

        trip_response = None
        report_ats = ["2026-12-02T12:11:00Z", "2026-12-02T12:12:00Z", "2026-12-02T12:13:00Z"]
        for idx, rid in enumerate(rids[:3]):
            st, res = self._report_failure(rid, {"failure": True, "at": report_ats[idx]})
            self.assertEqual(st, 200, res)
            if res["auto_tripped"]:
                trip_response = res
                break
        # 3/6 覆盖、样本数达标 → 第 3 条上报触发自动熔断。
        self.assertIsNotNone(trip_response, "覆盖率与样本门限满足后应自动熔断")
        self.assertTrue(trip_response["breaker_tripped"])
        self.assertTrue(trip_response["auto_tripped"])
        self.assertEqual(trip_response["receipt_experiment_generation"], 1)
        self.assertEqual(trip_response["experiment_generation"], 2)
        self.assertEqual(trip_response["experiment_generation_after"], 2)
        self.assertEqual(self.pipe.read_slr_status()["experiment_generation"], 2)

        st_ed, editions = self._http("GET", "/api/v1/editions")
        self.assertEqual(st_ed, 200)
        self.assertTrue(editions["breaker_tripped"])
        self.assertEqual(editions["experiment_generation"], 2)
        self.assertEqual(editions["breaker"]["source"], "receipt_failure")

        # 熔断后新签发回执绑定新世代且实际分组回退对照组（引导仍由现有路由产出）。
        qr_new = self._issue("HH-AFTER-1", layer="trip_layer", batch="B-TRIP",
                             subject="trip-after-subject")
        rc_new = qr_new["receipt"]
        self.assertEqual(rc_new["experiment_generation"], 2)
        self.assertEqual(qr_new["experiment_generation"], 2)
        self.assertTrue(qr_new["breaker_tripped"])
        self.assertEqual(qr_new["experiment_arm"], "control")
        self.assertEqual(rc_new["assigned_arm"], "control")
        self.assertGreaterEqual(len(qr_new["settlement_guides"]), 1)

        # 后续失败上报（含重试）不再重复跃迁世代。
        st, res_late_retry = self._report_failure(rids[0], {"failure": True})
        self.assertEqual(st, 200)
        self.assertTrue(res_late_retry["duplicate"])
        self.assertFalse(res_late_retry["auto_tripped"])
        self.assertEqual(self.pipe.read_slr_status()["experiment_generation"], 2)

    def test_late_sample_after_breaker_still_recorded_and_stale_generic_feedback_409(self) -> None:
        """规则4：熔断后晚到的失败样本仍入库复盘；通用反馈的陈旧拦截语义保持不变。"""
        rids = []
        for i in range(1, 7):
            qr = self._issue(f"HH-LATE-{i:02d}", layer="late_layer", batch="B-LATE",
                             subject="late-shared-subject")
            rids.append(qr["receipt"]["receipt_id"])
        for rid in rids[:3]:
            self._report_failure(rid, {"failure": True})
        self.assertTrue(self.pipe.read_slr_status()["breaker_tripped"])
        gen_after_trip = self.pipe.read_slr_status()["experiment_generation"]
        self.assertEqual(gen_after_trip, 2)

        late_rid = rids[5]  # 未上报的旧世代回执
        st, res = self._report_failure(late_rid, {"failure": True, "note": "熔断后晚到样本"})
        self.assertEqual(st, 200, res)
        self.assertFalse(res["duplicate"])
        self.assertTrue(res["late_sample"])
        self.assertTrue(res["after_breaker"])
        self.assertEqual(res["receipt_experiment_generation"], 1)
        self.assertEqual(res["experiment_generation"], 2)
        self.assertEqual(res["bucket"]["failure_count"], 4)  # 同桶 3 条触发 + 1 条晚到

        # 晚到样本重试仍幂等。
        st, res_retry = self._report_failure(late_rid, {"failure": True})
        self.assertEqual(st, 200)
        self.assertTrue(res_retry["duplicate"])
        self.assertEqual(res_retry["bucket"]["failure_count"], 4)
        self.assertEqual(self.pipe.read_slr_status()["experiment_generation"], 2)

        # 上游词典变更使四维世代漂移：通用确认反馈仍 409（TRAP-35 不回退）。
        st_lex, _ = self._http("POST", "/api/v1/lexicon", {
            "rule_id": "L-LATE-01", "source": "晚到联调词", "canonical": "晚到规范词",
            "priority": 12, "equiv_group": "late-grp",
            "eff_start": "2026-01-01T00:00:00Z", "eff_end": "2027-01-01T00:00:00Z",
            "at": "2026-12-02T13:00:00Z",
        })
        self.assertEqual(st_lex, 200)
        st_fb, fb = self._http("POST", f"/api/v1/receipts/{late_rid}/feedback", {"note": "generic-stale", "at": "2026-12-02T13:05:00Z"})
        self.assertEqual(st_fb, 409, fb)
        self.assertFalse(fb["check"]["valid"])

        # 同一旧回执的失败上报不受陈旧拦截影响，晚到样本链路依然可用且幂等。
        st_fail, fail = self._report_failure(late_rid, {"failure": True, "note": "after-lexicon-drift"})
        self.assertEqual(st_fail, 200, fail)
        self.assertTrue(fail["duplicate"])

        rows = self.store.connection.execute(
            "SELECT slr_result_code, COUNT(1) FROM slr_failure_reports GROUP BY slr_result_code"
        ).fetchall()
        self.assertTrue(any(code == "SLR_RECONCILE_FAILED" and cnt == 4 for code, cnt in rows))

    def test_missing_receipt_failure_report_returns_404(self) -> None:
        st, res = self._http("POST", "/api/v1/receipts/SPL-MISSING-999/failure", {"failure": True})
        self.assertEqual(st, 404)
        self.assertEqual(res["error"], "SLR_RECEIPT_NOT_FOUND")
        st2, res2 = self._http("POST", "/api/v1/receipts/SPL-MISSING-999/feedback", {"failure": True})
        self.assertEqual(st2, 404, res2)

    def test_alternative_failure_routes_share_idempotent_bucket(self) -> None:
        """`/failure-report` 别名与 `POST /api/v1/feedback`（带 receipt_id）走同一幂等链路。"""
        qr = self._issue("HH-ALT-1", layer="alt_layer", batch="B-ALT", subject="alt-subject-1")
        rid = qr["receipt"]["receipt_id"]

        st, r1 = self._http("POST", f"/api/v1/receipts/{rid}/failure-report",
                            {"report_type": "reconcile_failed", "note": "alias-route"})
        self.assertEqual(st, 200, r1)
        self.assertFalse(r1["duplicate"])
        self.assertEqual(r1["bucket"]["failure_count"], 1)

        st2, r2 = self._http("POST", "/api/v1/feedback",
                             {"receipt_id": rid, "result": "failure"})
        self.assertEqual(st2, 200, r2)
        self.assertTrue(r2["duplicate"])
        self.assertEqual(r2["bucket"]["failure_count"], 1)

        st3, r3 = self._http("POST", "/api/v1/feedback", {"note": "缺少回执"})
        self.assertEqual(st3, 400, r3)
        self.assertEqual(r3["error"], "SLR_RECEIPT_ID_REQUIRED")


class TestReceiptGenerationSameTurnBinding(unittest.TestCase):
    """规则7补充：路由自身在重排时触发自动熔断，当次回执必须绑定新世代与最新四维向量。"""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "gen_binding.sqlite3"
        self.store = SolarGridLedger(self.db_path)
        load_slr_baseline_seed(self.store.connection)
        self.pipe = RebateRouterPipeline(self.store)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_route_triggered_trip_binds_new_generation_on_same_receipt(self) -> None:
        # 基线种子在 2026-12-02T19:00 有高失败率遥测点，20:00 查询点护栏突破并自动熔断。
        qr = self.pipe.execute_slr_query(
            query_text=QUERY, at="2026-12-02T20:00:00Z", zone=ZONE,
            subject_id="meter-7041", layer="rebate_flow",
        )
        self.assertTrue(qr["breaker_tripped"])
        self.assertEqual(qr["experiment_generation"], 2)
        rc = qr["receipt"]
        self.assertEqual(rc["experiment_generation"], 2)
        # 熔断推进了 restriction 世代；回执必须回读最新向量，而不是评估前的旧快照。
        self.assertEqual(rc["editions"]["restriction"], 2)
        chk = self.pipe.verify_slr_receipt(rc["receipt_id"])
        self.assertTrue(chk["valid"], chk)

        # 之后再签发的回执同样绑定世代 2。
        qr2 = self.pipe.execute_slr_query(
            query_text=QUERY, at="2026-12-02T20:05:00Z", zone=ZONE,
            subject_id="meter-7042", layer="rebate_flow",
        )
        self.assertEqual(qr2["receipt"]["experiment_generation"], 2)
        self.assertEqual(qr2["experiment_arm"], "control")


class TestFeedbackGuardrailPureLogic(unittest.TestCase):
    def test_failure_body_detection_aliases(self) -> None:
        self.assertEqual(slr_detect_failure_report({"failure": True}), "SLR_RECONCILE_FAILED")
        self.assertEqual(slr_detect_failure_report({"failed": "true"}), "SLR_RECONCILE_FAILED")
        self.assertEqual(slr_detect_failure_report({"result": "核账失败"}), "SLR_RECONCILE_FAILED")
        self.assertEqual(slr_detect_failure_report({"report_type": "reconcile_failed"}), "SLR_RECONCILE_FAILED")
        self.assertEqual(slr_detect_failure_report({"success": False}), "SLR_RECONCILE_FAILED")
        self.assertIsNone(slr_detect_failure_report({"note": "verified", "ok": True}))
        self.assertIsNone(slr_detect_failure_report({"failure": False}))

    def test_coverage_gate_math(self) -> None:
        thr = slr_resolve_feedback_thresholds({})
        sparse = slr_evaluate_feedback_bucket("L", "B", "treatment", 1, 10, 2, 2, 0, thr)
        self.assertFalse(sparse.slr_breached)
        self.assertIn("SLR_FEEDBACK_MIN_SAMPLES_INSUFFICIENT", sparse.slr_block_reasons)
        self.assertAlmostEqual(sparse.slr_coverage_ratio, 0.2, places=6)

        enough = slr_evaluate_feedback_bucket("L", "B", "treatment", 1, 6, 3, 3, 0, thr)
        self.assertTrue(enough.slr_coverage_satisfied)
        self.assertTrue(enough.slr_samples_satisfied)
        self.assertTrue(enough.slr_breached)

        high_rate_low_coverage = slr_evaluate_feedback_bucket("L", "B", "treatment", 1, 100, 3, 3, 0, thr)
        self.assertFalse(high_rate_low_coverage.slr_breached)
        self.assertIn("SLR_FEEDBACK_COVERAGE_INCOMPLETE", high_rate_low_coverage.slr_block_reasons)

        # 请求体可覆盖门限（运维调参通道）。
        strict = slr_resolve_feedback_thresholds({"min_coverage_ratio": 0.9, "min_reported_samples": 5})
        b = slr_evaluate_feedback_bucket("L", "B", "treatment", 1, 10, 6, 6, 0, strict)
        self.assertFalse(b.slr_breached)
        self.assertIn("SLR_FEEDBACK_COVERAGE_INCOMPLETE", b.slr_block_reasons)


class TestReceiptFailureCli(unittest.TestCase):
    def test_cli_failure_report_and_buckets(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        try:
            cli_db = str(Path(tmp.name) / "cli_guard.sqlite3")
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = run_slr_cli(
                    ["--db", cli_db, "route-rebate", "--query", QUERY, "--at", AT, "--zone", ZONE,
                     "--subject-id", "cli-subj-1", "--household-id", "HH-CLI-1",
                     "--layer", "cli_layer", "--batch-id", "CLI-B"])
            self.assertEqual(rc, 0)
            qr = json.loads(buf.getvalue())
            rid = qr["receipt"]["receipt_id"]
            self.assertEqual(qr["receipt"]["household_id"], "HH-CLI-1")

            buf2 = io.StringIO()
            with redirect_stdout(buf2):
                rc2 = run_slr_cli(["--db", cli_db, "failure-report", "--receipt-id", rid,
                                   "--note", "CLI 核账失败", "--at", "2026-12-02T12:10:00Z"])
            self.assertEqual(rc2, 0)
            fr = json.loads(buf2.getvalue())
            self.assertTrue(fr["accepted"])
            self.assertFalse(fr["duplicate"])
            self.assertEqual(fr["bucket"]["failure_count"], 1)

            buf3 = io.StringIO()
            with redirect_stdout(buf3):
                rc3 = run_slr_cli(["--db", cli_db, "failure-report", "--receipt-id", rid,
                                   "--at", "2026-12-02T12:11:00Z"])
            self.assertEqual(rc3, 0)
            fr2 = json.loads(buf3.getvalue())
            self.assertTrue(fr2["duplicate"])
            self.assertEqual(fr2["bucket"]["failure_count"], 1)

            buf4 = io.StringIO()
            with redirect_stdout(buf4):
                rc4 = run_slr_cli(["--db", cli_db, "buckets", "--layer", "cli_layer"])
            self.assertEqual(rc4, 0)
            buckets = json.loads(buf4.getvalue())
            self.assertEqual(buckets["buckets"][0]["failure_count"], 1)
        finally:
            tmp.cleanup()


if __name__ == "__main__":
    unittest.main()
