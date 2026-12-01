# 流转 · 投递中心

接收投递请求，分配可过期的执行租约并核对完成回执。

运行 `make setup` 安装依赖，`make run` 启动服务。OpenAPI 规范位于 `/openapi.json`，交互式接口文档位于 `/docs`。运行 `make test` 检查服务契约。

```sh
curl http://127.0.0.1:8000/api/health
curl -X POST http://127.0.0.1:8000/api/dispatch/jobs -H 'Content-Type: application/json' -d '{"reference":"RADIO-017","message":"发送排期"}'
curl -X POST http://127.0.0.1:8000/api/dispatch/claim -H 'Content-Type: application/json' -d '{"worker":"node-01"}'
curl http://127.0.0.1:8000/api/dispatch/jobs
```

用领取响应中的 `id` 与 `token` 向 `POST /api/dispatch/jobs/{id}/ack` 发送完成回执。租约有效期为 60 秒。重复投递相同编号及内容会返回原记录，编号冲突或租约失效返回 HTTP 409。数据保存在 `backend/runtime/`。`POST /api/intake/{模块}` 按各模块的字段契约登记资料。

## 分组投递与接管票

分组键级别的队列在 `/api/dispatch/groups` 下提供接续入口：

- `POST /api/dispatch/groups` 登记组别、执行节点与在线时限（秒）；`POST /api/dispatch/groups/{组}/heartbeat` 心跳，超过在线时限未心跳视为失联，失联只影响该分组键。
- `POST /api/dispatch/groups/{组}/jobs` 按分组键投递；`POST /api/dispatch/groups/{组}/claim` 沿用原领取方式；`POST /api/dispatch/groups/{组}/jobs/{id}/ack` 只认租约令牌，迟到的确认不恢复在线状态。
- `POST /api/dispatch/groups/{组}/takeover` 在原组失联后签发分组接管票：原组在线或已存在有效票时返回 HTTP 409（交接资格冲突）。签发时把离线前取得的有效租约（`leases`）与未领取投递（`pending`）分开登记，有效租约内的项不可被接管，两个组不会同时持有一条有效租约；无人接班的项保持原状，不凭空取消。
- `POST /api/dispatch/takeover/{票}/claim` 凭接管票领取可接管项；`GET /api/dispatch/takeover/{票}` 查询票状态及各项当前责任与最终结果。
- `POST /api/dispatch/groups/{组}/resume` 原组恢复：收回有效接管票，同步已确认结果且不重复派发，`own` 列出仍归本组办理的项。
