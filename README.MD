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
  - 单商品：300+
  - 多商品：1800+

### 阶段二

- 新增/增强能力：
  - Redis 启动健康检查（`PING`）
  - Redis 预扣 + Lua 原子扣减
  - DB 失败补偿回滚
  - `POST /stock/set`（设置指定库存并同步 DB + Redis）
- 压测结果：
  - 单点最高 QPS：`4728`
  - 多商品最高 QPS：`8000`

## 技术栈

- 语言与框架：Go, GoFrame v2
- 数据库：MySQL
- 缓存：Redis（Lua 原子脚本）
- 消息队列：Kafka（异步下单 + 死信队列）
- 压测：JMeter

## 系统主要结构

- `api/`：接口契约定义
- `internal/controller/`：HTTP 控制器
- `internal/service/`：业务逻辑
- `internal/dao/`：数据访问层
- `internal/model/` 数据模型层
- `manifest/config/`：本地运行配置

## 本地运行

1. 准备依赖服务：
   - MySQL（默认：`127.0.0.1:3306`）
   - Redis（默认：`127.0.0.1:6379`）
2. 检查配置：
   - `manifest/config/config.yaml`
3. 启动服务：
   - `gf run main.go`

## 运行配置说明

- DB 连接：`database.default`
- Redis 连接与连接池：`redis.default`
- Kafka 核心配置：`kafka.default.brokers/topic/dlqTopic/groupId`
- 当前示例已包含 Redis 连接池基础参数（`maxActive`、`maxIdle`、`idleTimeout`、`wait`）。

## 下一步计划

- 补充 Kafka 失败消息回放工具与可观测指标，提升异步链路可运维性。
- 补充定时对账与自动修复机制，进一步收敛 Redis/DB 最终一致性。
- 完善自动化测试、可观测性与 CI 流水线。