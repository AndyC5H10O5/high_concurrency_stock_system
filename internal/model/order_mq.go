package model

type OrderCreateMessage struct {
	OrderNo   string `json:"orderNo"`
	UserID    int64  `json:"userId"`
	ProductID int64  `json:"productId"`
	Quantity  int64  `json:"quantity"`
	CreatedAt int64  `json:"createdAt"`
}

type OrderDLQMessage struct {
	SourceTopic     string `json:"sourceTopic"`
	SourcePartition int    `json:"sourcePartition"`
	SourceOffset    int64  `json:"sourceOffset"`
	SourceKey       string `json:"sourceKey"`
	PayloadBase64   string `json:"payloadBase64"`
	ErrorMessage    string `json:"errorMessage"`
	FailedAt        int64  `json:"failedAt"`
}
