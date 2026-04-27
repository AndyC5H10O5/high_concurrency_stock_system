# High Concurrency Stock System

高并发库存系统（GoFrame + MySQL + Redis），按阶段演进实现“可用基线 -> 高并发优化 -> 异步解耦 -> 微服务治理”。

## 项目目标

- 在高并发下保障库存扣减正确性，避免超卖。
- 逐步提升吞吐与稳定性，并保持可扩展架构演进路径。

## 当前进度

- 阶段一（已完成）：GoFrame + MySQL 同步链路 baseline。
- 阶段二（已完成）：Redis 预扣库存 + Lua 原子扣减 + 失败补偿回滚。
- 阶段三（已完成）：Kafka 异步下单（生产者直连 Kafka Async）+ 消费落库 + DLQ。
- 阶段四（规划中）：go-zero 微服务拆分与治理能力。

## 阶段成果

### 阶段一

- 核心能力：
  - `POST /stock/add`
  - `POST /order/create`
  - `DELETE /order/cancel`
- QPS基线：
  - 单商品：`300+`
  - 多商品：`1800+`

### 阶段二

- 新增/增强能力：
  - Redis 启动健康检查（`PING`）
  - Redis 预扣 + Lua 原子扣减
  - DB 失败补偿回滚
  - `POST /stock/set`（设置指定库存并同步 DB + Redis）
- 压测结果：
  - 单商品 QPS：`4728`
  - 多商品 QPS：`8000`

### 阶段三

- 新增/增强能力：
  - 生产者 Redis Lua 原子执行“扣库存 + 记录待处理订单”
  - 待处理订单设置 60s TTL，避免 pending 数据长期堆积
  - Kafka 消费端“DB 事务成功后再提交 offset”
  - 基于 order_no 幂等校验，防重复消费重复落库
  - 多 Reader 并行消费（同 group 下自动负载均衡）
- 压测结果：
  - 单商品 QPS：`9130`
  - 多商品 QPS：`7808`（单机CPU超负荷导致下跌）
- 一致性机制：
  - 生产者Redis Lua扣库存+记录订单，并通过写DB后Del和设置超时防止OOM。
  - 消费者提交DB事务后再提交Kafka offset，并实现幂等防止重复消费。

## 技术栈

- 语言与框架：Go, GoFrame v2
- 数据库：MySQL
- 缓存：Redis（Lua 原子脚本）
- 消息队列：Kafka（异步下单 + 死信队列）
- 压测：JMeter

## 系统主要结构

- `api/`：接口契约定义
- `internal/controller/`：HTTP 控制器
- `internal/service/`：业务逻辑（核心）
- `internal/dao/`：数据访问层
- `internal/model/` 数据模型层
- `manifest/config/`：本地运行配置

## 本地运行

1. 准备依赖服务：
   - MySQL（默认：`127.0.0.1:3306`）
   - Redis（默认：`127.0.0.1:6379`）
   - Kafka（默认：`127.0.0.1:9092`，需提前创建 `order.create` / `order.create.dlq` topic）
2. 检查配置：
   - `manifest/config/config.yaml`
3. 启动服务：
   - `gf run main.go`

## 运行配置说明

- DB 连接：`database.default`
- Redis 连接与连接池：`redis.default`
- Kafka 核心配置：`kafka.default.brokers/topic/dlqTopic/groupId/consumerConcurrency`
- 当前示例已包含 Redis 连接池基础参数（`maxActive`、`maxIdle`、`idleTimeout`、`wait`）。

## 下一步计划

- 进入阶段四：基于 go-zero 进行服务拆分（订单、库存、网关）并完善服务间调用链路。
- 建设治理能力：统一配置中心、服务注册发现、限流熔断与链路追踪。
- 完善异步链路运维：补充 Kafka 回放工具、对账修复任务与核心指标告警。
- 完善工程质量：补齐自动化测试、CI/CD 流水线。

