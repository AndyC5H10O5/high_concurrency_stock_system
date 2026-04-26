package service

import (
	"context"
	"time"

	"github.com/gogf/gf/v2/frame/g"
)

// orderKafkaConfig 定义阶段三异步链路中，生产者与消费者共用的最小 Kafka 配置集。
type orderKafkaConfig struct {
	Brokers      []string
	Topic        string
	DLQTopic     string
	GroupID      string
	QueueSize    int
	BatchSize    int
	BatchTimeout time.Duration
	MaxRetry     int
}

// getOrderKafkaConfig 统一读取 Kafka 配置，并在配置缺失时提供本地保守默认值，
// 避免开发环境因漏配导致服务无法启动。
func getOrderKafkaConfig(ctx context.Context) orderKafkaConfig {
	// brokers 使用数组形式，便于后续平滑扩展到多 broker 集群。
	brokers := g.Cfg().MustGet(ctx, "kafka.default.brokers").Strings()
	if len(brokers) == 0 {
		brokers = []string{"127.0.0.1:9092"}
	}

	// topic 默认指向下单创建事件流。
	topic := g.Cfg().MustGet(ctx, "kafka.default.topic", "order.create").String()
	if topic == "" {
		topic = "order.create"
	}

	// groupId 用于 consumer group 模式，支持后续横向扩容消费。
	groupID := g.Cfg().MustGet(ctx, "kafka.default.groupId", "order-create-consumer").String()
	if groupID == "" {
		groupID = "order-create-consumer"
	}

	// dlqTopic 用于承接处理失败消息，避免坏消息持续阻塞主消费位点。
	dlqTopic := g.Cfg().MustGet(ctx, "kafka.default.dlqTopic", "order.create.dlq").String()
	if dlqTopic == "" {
		dlqTopic = "order.create.dlq"
	}

	queueSize := g.Cfg().MustGet(ctx, "kafka.default.queueSize", 4096).Int()
	if queueSize <= 0 {
		queueSize = 4096
	}

	batchSize := g.Cfg().MustGet(ctx, "kafka.default.batchSize", 100).Int()
	if batchSize <= 0 {
		batchSize = 100
	}

	batchTimeout, parseErr := time.ParseDuration(g.Cfg().MustGet(ctx, "kafka.default.batchTimeout", "10ms").String())
	if parseErr != nil || batchTimeout <= 0 {
		batchTimeout = 10 * time.Millisecond
	}

	maxRetry := g.Cfg().MustGet(ctx, "kafka.default.maxRetry", 3).Int()
	if maxRetry < 0 {
		maxRetry = 3
	}

	// 类型收敛：brokers 是数组、topic/group 是字符串，先整理成结构体，调用方更简洁。
	return orderKafkaConfig{
		Brokers:      brokers,
		Topic:        topic,
		DLQTopic:     dlqTopic,
		GroupID:      groupID,
		QueueSize:    queueSize,
		BatchSize:    batchSize,
		BatchTimeout: batchTimeout,
		MaxRetry:     maxRetry,
	}
}
