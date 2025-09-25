package source

import (
	"context"

	"elasticsync/internal/config"
)

// Record 表示从源系统读取到的原始数据
type Record map[string]any

// Client 抽象不同数据源的访问方式
type Client interface {
	InitialCursor(ctx context.Context, rangeSpec string) (Cursor, error)
	NextBatch(ctx context.Context, cursor Cursor) ([]Record, Cursor, error)
}

// Cursor 用于标识批次位置
type Cursor interface {
	String() string
}

// TotalAwareCursor 允许游标提供预计总量信息
type TotalAwareCursor interface {
	Cursor
	Total() (int64, bool)
	TotalChan() <-chan int64
}

// NewElasticsearchClient 构造 Elasticsearch 源端读取器
func NewElasticsearchClient(cluster config.ClusterConfig, syncCfg config.SyncConfig, job config.IndexConfig) (Client, error) {
	return newElasticsearchClient(cluster, syncCfg, job)
}
