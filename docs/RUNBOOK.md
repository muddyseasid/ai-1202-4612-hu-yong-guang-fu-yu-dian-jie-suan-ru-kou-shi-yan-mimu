# 户用光伏余电结算入口实验运行与验收手册

## 1. 本地直接运行（零装包）

```bash
PYTHONPATH=src python3 -m solarrebate init-db --force
PYTHONPATH=src python3 -m solarrebate status
PYTHONPATH=src python3 -m solarrebate route-rebate --query "屋顶卖电核对 余电" --at "2026-12-02T10:00:00Z"
PYTHONPATH=src python3 -m solarrebate demo-dirty
```

## 2. 本地测试验证

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
pytest -q
```

## 3. 容器化启动与重启持久化检查

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18251/healthz
curl -s http://127.0.0.1:18251/routes
docker compose restart
curl -s http://127.0.0.1:18251/api/v1/editions
docker compose down -v --remove-orphans
```

## 4. 常见问题排查

- **409 冲突（目录发布或回滚失败）**：先请求 `GET /api/v1/editions` 获取最新 `catalog` 世代号，再填入 `expected_generation`。
- **409 陈旧回执（反馈被拒）**：词典、目录、禁售约束或遥测读数之一发生过更新，需重新调用 `/api/v1/rebates` 获取新回执。注意：`POST /api/v1/receipts/<id>/feedback` 携带失败标记（`failure:true` / `result:"failure"` 等）或调用 `/failure` 时属于**核账失败上报**，不受四维世代漂移拦截，熔断后的晚到样本也会落库。
- **SQLite 路径覆盖**：通过环境变量 `SOLARREBATE_DB_PATH` 或命令行 `--db` 指定独立数据文件路径。

## 5. 回执核账失败护栏运维

1. 农户经 `POST /api/v1/rebates` 取得回执，回执携带 `household_id`、`experiment_layer`、`assigned_arm` 与 `experiment_generation`；同批不同户号的回执 ID 互不相同。
2. 农户凭回执 `POST /api/v1/receipts/<id>/feedback`（体含失败标记）或 `POST /api/v1/receipts/<id>/failure` 上报核账失败；失败**一报即入桶**，重复提交同一回执返回 `duplicate:true` 且桶失败数不增加。
3. 护栏默认要求覆盖率 `coverage_ratio >= 0.5`、样本数 `>= 3`、失败数 `>= 2`、已报失败率 `> 0.05` 才自动熔断；同批未报齐时只计数不熔断。门限可用请求体 `guardrail` 字段或 `SLR_FB_MIN_COVERAGE_RATIO / SLR_FB_MIN_REPORTED_SAMPLES / SLR_FB_MIN_FAILURE_COUNT / SLR_FB_FAILURE_RATE_LIMIT` 调整。
4. 巡检：`GET /api/v1/buckets?layer=<实验层>` 或 CLI `buckets --layer <层>` 查看各桶计数、覆盖率与阻断原因；`GET /api/v1/editions` 查看 `experiment_generation` 与 `breaker` 文档。
5. 自动熔断会把 `experiment_generation` 单调 +1 并持久化熔断态；当次路由（重排触发熔断）与之后签发的回执均绑定新世代，分流回退 `control`。熔断后晚到的失败样本仍写入 `slr_failure_reports` 供复盘，且不会重复跃迁世代。
6. 需要恢复实验时调用 `POST /api/v1/breaker/reset`（或 CLI 无独立 reset，可经 HTTP）；重置不回退实验世代，旧世代桶样本保留在复盘台账中。
