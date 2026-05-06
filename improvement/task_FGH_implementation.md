# 任务 F/G/H 实施方案（网关侧）

> 目标：在 2C4G 资源约束下，提高网关在连接抖动、消息洪峰、MQ 短暂故障时的韧性与可观测性。

## 一、任务 F：MQ 投递模块（异步批量 + 重试）

### 1. 设计要点
- **主线程零阻塞**：主 IO 线程仅做入队，不做任何网络 IO。
- **有界队列**：使用内存有界队列，避免 MQ 故障时无限堆积导致 OOM。
- **批量发送**：按 `max_batch_size`（数量）和 `max_batch_wait_ms`（时间窗）双阈值触发发送。
- **失败重试**：指数退避 + 抖动（jitter），限制 `max_retries`；超过阈值进入 DLQ（或失败事件流）。
- **幂等建议**：payload 增加 `event_id`，消费者去重。

### 2. worker 模型（建议）
- `producer_ingest_queue`（主线程写入）
- `producer_workers`（N 个发送 worker）
- `retry_wheel`（按下次重试时间调度）

```text
DATA_UP -> enqueue(non-blocking) -> batcher -> MQ send
                                  -> fail -> retry_wheel -> re-enqueue
                                  -> retries exhausted -> DLQ + alert
```

### 3. 关键配置（建议初值）
- `queue_capacity`: 50_000
- `worker_count`: 2~4（与 CPU 核数绑定，2C 可先用 2）
- `max_batch_size`: 200
- `max_batch_wait_ms`: 20
- `send_timeout_ms`: 500
- `max_retries`: 5
- `backoff_ms`: 100, 300, 1000, 3000, 5000（含随机抖动）

### 4. 指标（投递结果）
- `mq_produce_total{result=success|fail|retry|drop}`
- `mq_produce_latency_ms`（histogram）
- `mq_retry_inflight`
- `mq_queue_depth`
- `mq_batch_size`
- `mq_dlq_total`

### 5. 告警建议
- `mq_produce_fail_ratio_5m > 5%`
- `mq_queue_depth > 80% capacity` 持续 3 分钟
- `mq_dlq_total` 突增

---

## 二、任务 G：限流 / 背压 / 降级保护

### 1. 登录限流（全局 + IP）
- **全局令牌桶**：例如 `200 req/s`，桶容量 `400`。
- **IP 维度令牌桶**：例如 `20 req/s`，桶容量 `40`。
- 超限返回 `429`，并带 `Retry-After`。

### 2. 设备上报频控（每设备 QPS）
- 按 `device_id` 做滑动窗口或漏桶。
- 建议阈值：`5~10 qps/device`（根据业务模型微调）。
- 超限策略：
  1) 优先丢弃重复低价值上报；
  2) 保留状态变化/告警类消息。

### 3. 内存队列高水位策略
- 队列水位：
  - `low`: 60%
  - `high`: 80%
  - `critical`: 95%
- 分级动作：
  - `high`：启用轻度延迟（如 10~30ms）+ 降低单设备速率上限。
  - `critical`：拒绝非关键流量（直接 429/丢弃可重试消息）。
- **核心原则**：优先保护登录、心跳与关键告警通道。

### 4. 降级触发条件（示例）
- `CPU > 85%` 持续 2 分钟。
- `RSS 内存 > 75%` 且上升趋势明显。
- `P99` 持续超过 SLO（如 300ms）3 分钟。
- `MQ fail ratio` 连续 5 分钟异常。

### 5. 可观测性
- `rate_limit_reject_total{scope=global|ip|device}`
- `backpressure_mode{level=none|high|critical}`（gauge）
- `degrade_action_total{action=delay|reject|shed}`

---

## 三、任务 H：监控告警与运维脚本

### 1. Prometheus 指标清单
- **连接层**：
  - `gateway_conn_active`
  - `gateway_conn_churn_total`（连接创建/断开）
- **请求层**：
  - `http_requests_total{code,route}`
  - `http_request_duration_ms`（P50/P95/P99）
- **MQ 层**：
  - 任务 F 的全部指标
- **系统层**：
  - `process_cpu_seconds_total`
  - `process_resident_memory_bytes`
  - `go_gc_duration_seconds`/Python GC 指标（按语言）

### 2. Grafana Dashboard（最小可用）
- 总览：QPS、错误率、P99、CPU、内存、队列深度。
- 连接健康：活跃连接、重连速率、IP TOPN。
- MQ 面板：发送成功率、失败率、重试量、DLQ、批量大小分布。
- 降级面板：限流命中、背压等级、降级动作触发趋势。

### 3. 告警规则（建议）
- **CPU**：`avg_over_time(cpu_usage[5m]) > 85%`
- **内存**：`rss > 80% limit` 持续 5 分钟
- **延迟**：`P99 > 300ms` 持续 3 分钟
- **失败率**：`mq_produce_fail_ratio_5m > 5%`
- **连接抖动**：`conn_churn` 超过基线 3 倍

### 4. 运维脚本
- `scripts/diag_gateway.sh`：一键采集 CPU/内存/连接数/队列深度。
- `scripts/check_mq_health.sh`：探测 broker 连通性与 publish RTT。
- `scripts/export_runtime_snapshot.sh`：导出关键指标快照（用于 10 分钟内定位）。

---

## 四、验收与压测方案

### 1. 验收映射
- **F**：MQ 短抖动（30~120s）期间，网关请求线程不阻塞、无雪崩、恢复后可追平堆积。
- **G**：过载压测下保持可用（成功率与延迟在可接受范围），无进程崩溃。
- **H**：出现抖动后 10 分钟内可明确归因（连接侧 or MQ 侧）。

### 2. 压测场景
1. **重连风暴**：模拟大量设备短时断线重连。
2. **消息洪峰**：单设备与全局同时抬升 QPS。
3. **MQ 故障注入**：间歇超时、短暂不可用、吞吐下降。
4. **资源打满**：CPU/内存逼近阈值，观察降级策略是否正确触发。

### 3. 成功标准（建议）
- 无 OOM、无进程崩溃。
- 限流/背压触发日志与指标一致。
- 告警噪音可控（同一故障聚合，不刷屏）。

---

## 五、实施排期（可并行）
- **D1-D2**：任务 F（编码 + 单测 + 故障注入）。
- **D2-D3**：任务 G（限流/背压/降级 + 压测验证）。
- **D3-D4**：任务 H（指标、看板、告警、运维脚本 + 演练）。

> 若团队仅 1 个后端，可按 F -> G -> H 串行，优先保证 F/G 的稳定性闭环。

## 六、交付物清单（用于“上传该文件”验收）
- 文档文件：`improvement/task_FGH_implementation.md`
- 建议上传名：`task_FGH_implementation_v1.md`
- 建议同步对象：后端4、架构负责人、SRE
- 建议评审方式：技术评审会 + 压测演练复盘
