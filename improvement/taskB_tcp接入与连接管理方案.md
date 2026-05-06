# 任务B：TCP接入与连接管理（后端2）

## 1. 目标与范围

本任务聚焦于**连接接入层**，对上承接任务A的编解码库，对下提供稳定的会话生命周期与超时淘汰能力。

交付范围：

1. 基于 `epoll`/reactor 的 TCP server 主流程。
2. 连接生命周期状态机：`CONNECTED -> ONLINE -> OFFLINE`。
3. 连接表：`conn_id -> session`。
4. idle / 读超时 / 写超时机制。
5. 未登录消息拒绝并断链。

## 2. 架构设计

### 2.1 Reactor模型

建议单机单进程先落地以下模型（便于3~4天内完成并稳定）：

- `Acceptor`：监听端口，`accept4` 新连接，设置 non-blocking。
- `Reactor`：`epoll_wait` 事件分发。
- `Conn`：每个连接维护 fd、读写缓冲区、状态、时间戳。
- `SessionManager`：维护 `conn_id -> session` 映射。
- `TimerWheel/MinHeap`：统一管理超时事件。

> 备注：如已有线程池，可在业务处理阶段异步化；I/O事件循环保持单线程，降低竞态复杂度。

### 2.2 数据结构

```text
Session {
  conn_id: uint64
  fd: int
  state: CONNECTED | ONLINE | OFFLINE
  uid: optional<string>      # 登录后绑定
  in_buf: ringbuffer
  out_buf: ringbuffer
  last_active_at: monotonic_time
  last_read_at: monotonic_time
  last_write_at: monotonic_time
  created_at: monotonic_time
}

ConnTable: hashmap<uint64, Session*>
FdIndex:   hashmap<int, uint64>      # fd反查conn_id，便于异常清理
```

`conn_id` 推荐用全局原子递增（进程内唯一），避免复用fd导致混淆。

## 3. 状态机

### 3.1 状态定义

- `CONNECTED`：TCP建立，尚未通过登录认证。
- `ONLINE`：完成登录，允许收发业务消息。
- `OFFLINE`：已断链/清理完成，不再参与调度。

### 3.2 状态迁移

1. `accept` 成功：`CONNECTED`。
2. 收到并验证登录包成功：`CONNECTED -> ONLINE`。
3. 登录前收到非登录消息：直接拒绝并断链，进入 `OFFLINE`。
4. 对端关闭、I/O错误、超时、服务端主动踢下线：`CONNECTED/ONLINE -> OFFLINE`。

### 3.3 关键约束

- `OFFLINE` 为终态：进入后必须幂等清理（epoll del、close fd、删除映射、释放buffer）。
- 任意回调中清理连接时，必须只执行一次（CAS或标记位防重入）。

## 4. TCP Server 主流程（伪代码）

```text
init listen_fd(nonblock)
init epoll_fd
epoll_ctl ADD listen_fd (EPOLLIN)

loop:
  now = clock_monotonic()
  n = epoll_wait(timeout=next_timer_deadline)

  for ev in events:
    if ev.fd == listen_fd:
      while accept4(nonblock) success:
        conn_id = alloc_conn_id()
        session = new Session(conn_id, fd, CONNECTED)
        conn_table[conn_id] = session
        fd_index[fd] = conn_id
        epoll_ctl ADD fd (EPOLLIN|EPOLLRDHUP)
        schedule idle/login timeout

    else:
      session = find_session_by_fd(ev.fd)
      if !session or session.state == OFFLINE: continue

      if ev has (EPOLLERR|EPOLLHUP|EPOLLRDHUP):
        close_session(session, reason=peer_closed)
        continue

      if ev has EPOLLIN:
        read_to_inbuf_until_EAGAIN(session)
        decode_frames_with_taskA_codec(session)
        for msg in decoded:
          if session.state == CONNECTED and msg.type != LOGIN:
            send_reject_then_close(session, code=NOT_LOGIN)
            break
          handle_msg(session, msg)   # LOGIN成功后置ONLINE

      if ev has EPOLLOUT:
        flush_outbuf_until_EAGAIN(session)
        if outbuf_empty: disable EPOLLOUT

  process_timers(now):
    if idle_timeout or read_timeout or write_timeout:
      close_session(session, reason=timeout)
```

## 5. 超时机制

### 5.1 超时类型与建议值

- **登录超时**（CONNECTED态）：10s 未完成登录则断链。
- **读超时**：60s 无入站数据（含心跳）则断链。
- **写超时**：30s 存在待发送数据且持续无法刷出则断链。
- **空闲超时**（总活跃超时）：按业务设置，如 120s。

### 5.2 实现建议

- 采用小根堆或时间轮，元素为 `(deadline, conn_id, timer_type, generation)`。
- session中维护 `generation`，重置超时时自增；触发时校验 generation，避免“旧定时器误杀”。

## 6. 未登录消息拒绝策略

- 在 `CONNECTED` 状态仅允许 `LOGIN` / `PING`（若协议允许）。
- 收到其他消息：
  1. 回一个最小错误包（`ERR_NOT_LOGIN`）；
  2. 立即 `shutdown(SHUT_WR)` 或直接 `close`（按协议要求）；
  3. 状态置 `OFFLINE` 并回收资源。

## 7. 稳定性与防泄漏

### 7.1 fd泄漏防护

- `close_session` 单点回收，任何异常都走此路径。
- 回收顺序固定：`epoll_ctl DEL -> close(fd) -> 删除hash映射 -> 释放session`。
- 指标上报：`open_fds`、`accepted_total`、`closed_total`，应满足 `accepted_total - closed_total ≈ 当前在线连接数`。

### 7.2 内存泄漏防护

- buffer使用对象池（可选）但先保证语义正确。
- 压测时使用 `valgrind/asan` 或语言自带 profiler 观测连接波峰后是否回落。

## 8. 验收方案（对齐需求）

### 8.1 3k连接6小时稳定

- 使用压测脚本模拟 3000 持久连接：
  - 80% 仅心跳；
  - 20% 小包读写；
  - 随机抖动重连。
- 观察 6 小时：
  - 进程存活、无卡死；
  - p99 事件循环延迟稳定；
  - 在线连接数围绕目标波动。

### 8.2 fd/内存无持续泄漏

- 每10分钟采样一次：RSS、fd数量。
- 通过线性回归斜率接近0判断“无持续增长”。

### 8.3 未登录消息拒绝

- 构造未登录直接发业务包：
  - 服务端返回 `ERR_NOT_LOGIN`（若定义此响应）；
  - 连接被断开；
  - 日志记录原因 `not_login_kick`。

## 9. 3~4天实施排期

- **Day1**：Reactor主循环 + accept + conn/session表 + 基础收发。
- **Day2**：接入任务A编解码 + 登录门禁 + 状态机完整迁移。
- **Day3**：超时机制 + 异常/幂等清理 + 指标与日志。
- **Day4（缓冲）**：3k压测、泄漏排查、参数调优、验收报告。

## 10. 风险与回滚

- 风险：`EPOLLOUT`误开导致空转CPU、定时器误杀、并发清理重入。
- 预案：
  - 默认只在 `out_buf` 非空时开启 `EPOLLOUT`；
  - 定时器加 generation 校验；
  - `close_session` 增加原子状态位，确保只执行一次。
