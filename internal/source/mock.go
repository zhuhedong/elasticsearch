package source

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"elasticsync/internal/config"
)

type mockCursor struct {
	offset   int
	total    int
	totalCh  chan int64
	totalSet bool
}

func (m *mockCursor) String() string {
	return fmt.Sprintf("mock:%d", m.offset)
}

func (m *mockCursor) Total() (int64, bool) {
	if !m.totalSet {
		return 0, false
	}
	return int64(m.total), true
}

func (m *mockCursor) TotalChan() <-chan int64 {
	return m.totalCh
}

type mockClient struct {
	total     int
	fetchSize int
}

func newMockClient(syncCfg config.SyncConfig) Client {
	total := 1000
	if len(syncCfg.Indices) > 0 {
		if value, ok := syncCfg.Indices[0].Query["mockTotal"]; ok {
			if str, ok := value.(string); ok {
				if parsed, err := strconv.Atoi(str); err == nil && parsed > 0 {
					total = parsed
				}
			}
		}
	}

	fetchSize := syncCfg.BatchSize
	if fetchSize <= 0 {
		fetchSize = 500
	}

	return &mockClient{total: total, fetchSize: fetchSize}
}

func (m *mockClient) InitialCursor(ctx context.Context, rangeSpec string) (Cursor, error) {
	cursor := &mockCursor{
		offset:   0,
		total:    m.total,
		totalCh:  make(chan int64, 1),
		totalSet: true,
	}
	cursor.totalCh <- int64(m.total)
	close(cursor.totalCh)
	return cursor, nil
}

func (m *mockClient) NextBatch(ctx context.Context, cursor Cursor) ([]Record, Cursor, error) {
	handle, ok := cursor.(*mockCursor)
	if !ok {
		return nil, cursor, fmt.Errorf("cursor 类型不匹配")
	}

	if handle.offset >= m.total {
		return nil, handle, nil
	}

	end := handle.offset + m.fetchSize
	if end > m.total {
		end = m.total
	}

	records := make([]Record, 0, end-handle.offset)
	for i := handle.offset; i < end; i++ {
		records = append(records, Record{
			"_id":        fmt.Sprintf("mock-%d", i),
			"value":      i,
			"updated_at": time.Now().Add(time.Duration(-i) * time.Minute).UTC().Format(time.RFC3339),
		})
	}

	handle.offset = end
	return records, handle, nil
}
