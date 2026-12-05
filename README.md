# 桥梁结构监测数据总线服务

接收各桥址传感器上报的位移、应变与振动数据，按桥梁分段和采集周期归集，将分析批次结果推送至第三方评估平台。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 离线批量补交办理

网关离线时会把带采样序号的缓存整组留在本地；恢复后一次提交整组报文，系统生成**离线补交接收单**，每个缓存行是一个**位置**，原值与原始报文原样保留。分析员在接收单上逐条确认：合格位置可「确认可用」纳入归集，坏行（如单位缺失的 32 号）只能先「向原网关补件」；补件只恢复对应位置，同包其他报文不改写。归集确认时重新读取接收单的可用位置，成员把有效输入关联到原采样序号；采样序号只与**同一设备、同一采集周期**的原报对账，同一行重交不累加归集。归集批交付后继续补报的行仍可接收，只会另起一笔待补归集，不会改写已交付成员。

```sh
# 1) 网关恢复，整组补交 12:00 缓存（31 号合格、32 号单位缺失）
curl -X POST http://127.0.0.1:8000/api/offline-backfill/receipts \
  -H 'Content-Type: application/json' -d '{
    "package_no":"PKG-GW07-1200","gateway_id":"GW-07","cached_at":"2026-12-05 12:00:00",
    "period":"P-20261205-12","device_id":"SENS-B07",
    "rows":[
      {"采样序号":"31","采集时刻":"2026-12-05 12:05:00","数值":0.86,"单位":"mm"},
      {"采样序号":"32","采集时刻":"2026-12-05 12:10:00","数值":1.12,"单位":""}
    ]}'
# -> 接收单 BF-RCP-00001，位置 1=31 合格、位置 2=32 坏行（原因：单位缺失）

# 2) 逐条确认：32 是坏行，返回 409；31 确认可用
curl -X POST http://127.0.0.1:8000/api/offline-backfill/receipts/1/positions/32/confirm -d '{"operator":"lin"}' -H 'Content-Type: application/json'
curl -X POST http://127.0.0.1:8000/api/offline-backfill/receipts/1/positions/31/confirm -d '{"operator":"lin"}' -H 'Content-Type: application/json'

# 3a) 选入临近提交的覆盖时段归集批，生成说明“该版选择了 31”的版本凭据
curl -X POST http://127.0.0.1:8000/api/offline-backfill/agg-batches/4/select \
  -H 'Content-Type: application/json' -d '{"receipt_ref":1,"operator":"lin"}'
curl -X POST http://127.0.0.1:8000/api/agg_batch/4/actions -H 'Content-Type: application/json' \
  -d '{"action":"生成批次"}'

# 3b) 或直接由可用位置创建一笔可办的待补归集并确认
curl -X POST http://127.0.0.1:8000/api/offline-backfill/aggregations \
  -H 'Content-Type: application/json' -d '{"receipt_ref":1}'
curl -X POST http://127.0.0.1:8000/api/offline-backfill/aggregations/BF-AGG-00001/confirm \
  -H 'Content-Type: application/json' -d '{"confirmed_by":"lin"}'

# 4) 32 号向原网关补件（只恢复该位置），修复确认后经 collect 进入新的待补归集
curl -X POST http://127.0.0.1:8000/api/offline-backfill/receipts/1/positions/32/supplements \
  -H 'Content-Type: application/json' -d '{"数值":1.12,"单位":"mm"}'
curl -X POST http://127.0.0.1:8000/api/offline-backfill/receipts/1/collect \
  -H 'Content-Type: application/json' -d '{}'
```

接口目录见 `GET /api/offline-backfill/catalog`，OpenAPI 见 `/openapi.json`。同一组路由也挂在 `/api/backfill`、`/api/offline_backfill` 与 `/api/intake/offline-backfill` 前缀下；存储库由环境变量 `BACKFILL_DB` 定位（默认 `backend/runtime/offline_backfill.sqlite3`）。领域函数与场景测试见 `backend/app/offline_backfill.py`、`backend/tests/test_offline_backfill.py`，`make test` 全部通过。
