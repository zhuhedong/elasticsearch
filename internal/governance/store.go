package governance

import (
	"errors"
	"fmt"
	"sync"

	"elasticsync/internal/config"
)

// Batch 描述一次同步批次元数据
type Batch struct {
	ID        string
	RangeSpec string
}

// Store 抽象批次状态存储能力
type Store interface {
	CreateBatch(rangeSpec string) (*Batch, error)
	FinalizeBatch(batchID string) error
}

type memoryStore struct {
	mtx   sync.Mutex
	seq   int
	items map[string]*Batch
}

// NewTaskStore 根据配置创建持久化实现，当前默认内存实现
func NewTaskStore(cfg config.TaskStoreConfig) Store {
	return &memoryStore{items: make(map[string]*Batch)}
}

func (m *memoryStore) CreateBatch(rangeSpec string) (*Batch, error) {
	m.mtx.Lock()
	defer m.mtx.Unlock()

	m.seq++
	id := fmt.Sprintf("batch-%d", m.seq)
	batch := &Batch{ID: id, RangeSpec: rangeSpec}
	m.items[id] = batch
	return batch, nil
}

func (m *memoryStore) FinalizeBatch(batchID string) error {
	m.mtx.Lock()
	defer m.mtx.Unlock()

	if _, ok := m.items[batchID]; !ok {
		return errors.New("批次不存在")
	}
	delete(m.items, batchID)
	return nil
}
