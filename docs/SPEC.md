# 户用光伏余电结算入口实验接口与数据契约规范

## 1. 服务定位

- **包名**：`solarrebate`
- **使用角色**：电网分布式能源产品运营
- **主业务对象**：户用光伏余电上网账单核对会话
- **主业务结果**：带层间互斥校验与失败归因降级的结算引导方案
- **核心指标字段**：`settle_error_rate`（标准单位 `ratio`，兼容辅助单位 `pct`，换算倍率 `0.01`）
- **业务分区字段**：`grid_county`

## 2. SQLite WAL 数据表清单

| 表名 | 角色 | 主键 / 唯一约束 |
| --- | --- | --- |
| `slr_edition_ledger` | 四维世代台账（lexicon/catalog/restriction/telemetry） | `PRIMARY KEY (slr_domain_slot)` |
| `slr_lexicon_rules` | 词典映射与生效时间窗规则 | `PRIMARY KEY (slr_rule_id)` |
| `slr_active_rebates` | 在线主目录记录 | `PRIMARY KEY (plan_id)` |
| `slr_staged_rebates` | 暂存待发布批次（坏行已隔离） | `PRIMARY KEY (slr_batch_id, plan_id)` |
| `slr_catalog_snapshots` | 历史目录世代全量快照 | `PRIMARY KEY (slr_generation)` |
| `slr_restriction_rules` | 禁售/停权独立约束表（不随目录回滚覆盖） | `PRIMARY KEY (plan_id, slr_win_start)` |
| `slr_telemetry_feed` | 双时点（采样/到达）遥测与实验观测流水 | 索引 `(plan_id, slr_sampled_at)` |
| `slr_issued_receipts` | 已签发回执与四维世代摘要台账（含户号 `slr_household_id`、实验层 `slr_exp_layer`、实际分组 `slr_assigned_arm`、批次 `slr_batch_id`、绑定实验世代 `slr_experiment_gen`） | `PRIMARY KEY (slr_receipt_id)` |
| `slr_failure_reports` | 农户凭回执上报的核账失败样本台账（同一回执唯一，重试幂等；熔断后晚到样本仍留存复盘） | `PRIMARY KEY (slr_report_id)`，`UNIQUE (slr_receipt_id)` |
| `slr_runtime_state` | 授权凭据、Schema 版本、熔断开关与实验世代 `slr_experiment_generation` | `PRIMARY KEY (slr_state_key)` |

## 3. HTTP API 端点与状态码

- `GET /healthz` → `200 OK`：返回 WAL 模式、各表计数、四维世代与熔断状态。
- `GET /routes` → `200 OK`：返回全部已注册路由清单。
- `GET /api/v1/editions` → `200 OK`：返回当前四维世代号与有效 Schema。
- `GET|POST /api/v1/rebates` → `200 OK`：执行主查询，返回 `settlement_guides`、词典解析、可见性决策、召回轨迹、遥测摘要及绑定世代的 `receipt`。
- `POST /api/v1/lexicon` → `200 OK` / `400 Bad Request`：写入或更新词典规则并递增 `lexicon` 世代。
- `POST /api/v1/catalog/stage` → `200 OK`：校验待发布批次，合法行写入暂存表，非法行原样返回至 `rejected`。
- `POST /api/v1/catalog/publish` → `200 OK` / `409 Conflict`：校验 `expected_generation` 乐观锁后签发新世代。
- `POST /api/v1/catalog/restore` → `200 OK` / `409 Conflict`：按历史快照恢复主目录并继续递增目录世代号，保留独立禁售约束。
- `POST /api/v1/restrictions` / `POST /api/v1/grants` / `POST /api/v1/telemetry` → `200 OK`：分别推进 `restriction` / `telemetry` 世代。
- `GET /api/v1/receipts/<receipt_id>` → `200 OK`（有效） / `409 Conflict`（世代已漂移） / `404 Not Found`。
- `POST /api/v1/receipts/<receipt_id>/feedback` → `200 OK` / `409 Conflict`（陈旧通用回执拦截） / `404 Not Found`。请求体携带失败标记（`failure:true`、`result:"failure"`、`report_type:"reconcile_failed"`、`success:false` 或中文“核账失败”等）时转入**核账失败上报链路**：不做四维新鲜度拦截（熔断后晚到样本仍接收），按回执唯一键幂等入桶并执行覆盖率门控护栏；其余请求保持既有通用确认反馈语义。
- `POST /api/v1/receipts/<receipt_id>/failure`（别名 `/failure-report`，以及 `POST /api/v1/feedback` 带 `receipt_id`）→ `200 OK`：显式核账失败上报，返回桶计数、覆盖率/门控结论、熔断与实验世代状态；同一回执重试返回 `duplicate:true` 且桶失败数不重复累加；回执不存在 → `404`。
- `GET /api/v1/buckets`（别名 `/api/v1/bucket-health`，可选 `layer` / `experiment_generation`）→ `200 OK`：返回按 `(实验层, 批次, 实际分组, 实验世代)` 聚合的上报数、失败数、覆盖率、门控原因与整体护栏结论。

## 3.1 回执失败护栏业务规则

1. **引导路由不变**：余电结算引导始终由 `GET|POST /api/v1/rebates` 的 `settlement_guides` 产出，失败护栏只更新分流/熔断状态，不另开引导出口。
2. **一报即计**：失败上报写入 `slr_failure_reports` 后立即计入对应桶（响应与 `/api/v1/buckets` 实时可见），使止损尽早。
3. **覆盖率门控防误停**：自动熔断需同时满足 `coverage_ratio >= min_coverage_ratio`（默认 0.5，分母为同批签发回执数与声明预期量的较大值）、`reported_samples >= min_reported_samples`（默认 3）、`failure_count >= min_failure_count`（默认 2）且已报样本失败率 `> failure_rate_limit`（默认 0.05）。门限可经请求体 `guardrail` 字段或 `SLR_FB_*` 环境变量覆盖。未满足时只累计计数，不触发熔断。
4. **晚到样本留存**：熔断后（或四维世代漂移后）到达的失败上报仍落库并参与历史桶复盘，响应标记 `late_sample/after_breaker=true`，不重复推进世代。
5. **回执绑定三要素**：签发回执持久化并回传 `household_id`（户号，别名 `household_no/huhao/meter_id`，缺省回退 `subject_id/user_id`）、`experiment_layer`（实验层）、`assigned_arm`（实际分组，熔断回退后为 `control`）与 `batch_id`。
6. **重试幂等**：`slr_failure_reports.slr_receipt_id` 唯一；同一回执的失败上报重试只返回首条结果，桶失败数与回执反馈次数均不重复累加。
7. **熔断世代绑定**：自动熔断（护栏突破的 closed→open 跃迁）单调推进 `slr_experiment_generation`（`slr_runtime_state` 键 `slr_experiment_generation`，初值 1）并在熔断文档中记录；路由在重排触发熔断后回读最新四维世代向量再签发回执，因此**自动熔断当次及之后发出的回执**均绑定新实验世代（回执字段 `experiment_generation`，别名 `experiment_gen/exp_generation`），随后路由按持久化熔断回退对照组。

## 4. CLI 子命令约定

- `python3 -m solarrebate init-db [--force]`：建表并幂等装载 `sample_data/baseline_seed.json`。
- `python3 -m solarrebate status`：打印当前数据库状态与四维世代。
- `python3 -m solarrebate route-rebate --query "..." [--at ...] [--zone ...] [--subject-id ...] [--household-id 户号] [--layer 实验层] [--batch-id 同批批次]`：执行单次查询并输出结构化 JSON，回执含户号/实验层/实际分组/实验世代。
- `python3 -m solarrebate demo-dirty`：一键演示脏查询退化、零结果轨迹与坏行隔离。
- `python3 -m solarrebate stage / publish / restore / verify-receipt / feedback`：直接从终端验证目录发布、回滚与回执防漂移。
- `python3 -m solarrebate failure-report --receipt-id ... [--note ...] [--result failure] [--expected-exposures N]`：凭回执上报核账失败（幂等入桶、覆盖率门控、自动熔断与世代跃迁）；`feedback --failure` 为等价快捷方式。
- `python3 -m solarrebate buckets [--layer ...] [--experiment-gen ...]`：查看回执失败分桶计数、覆盖率门控与熔断/实验世代全景。
