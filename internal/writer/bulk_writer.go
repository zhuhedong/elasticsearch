package writer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"

	"elasticsync/internal/config"
)

// BulkWriter 定义批量写入接口
type BulkWriter interface {
	Enqueue(ctx context.Context, docs []Document) error
	Close() error
}

type bulkWriter struct {
	client     *elasticsearch.Client
	cluster    config.ClusterConfig
	syncCfg    config.SyncConfig
	index      string
	queue      chan []Document
	wg         sync.WaitGroup
	ctx        context.Context
	cancel     context.CancelFunc
	batchSize  int
	maxRetries int
	backoff    time.Duration
}

// NewBulkWriter 初始化批量写入器
func NewBulkWriter(cluster config.ClusterConfig, syncCfg config.SyncConfig, index string) (BulkWriter, error) {
	if len(cluster.Addresses) == 0 {
		return nil, errors.New("必须配置目标 Elasticsearch 地址")
	}
	if index == "" {
		return nil, errors.New("必须指定目标索引")
	}

	esCfg := elasticsearch.Config{Addresses: cluster.Addresses}
	if cluster.APIKey != "" {
		esCfg.APIKey = cluster.APIKey
	}
	if cluster.Username != "" {
		esCfg.Username = cluster.Username
		esCfg.Password = cluster.Password
	}

	client, err := elasticsearch.NewClient(esCfg)
	if err != nil {
		return nil, err
	}

	batchSize := syncCfg.BatchSize
	if batchSize <= 0 {
		batchSize = 1000
	}

	queueSize := syncCfg.WorkerCount * 4
	if queueSize <= 0 {
		queueSize = 16
	}

	maxRetries := syncCfg.RetryMax
	if maxRetries <= 0 {
		maxRetries = 3
	}

	backoff := time.Duration(syncCfg.RetryBackoffMs) * time.Millisecond
	if backoff <= 0 {
		backoff = time.Second
	}

	ctx, cancel := context.WithCancel(context.Background())

	writer := &bulkWriter{
		client:     client,
		cluster:    cluster,
		syncCfg:    syncCfg,
		index:      index,
		queue:      make(chan []Document, queueSize),
		ctx:        ctx,
		cancel:     cancel,
		batchSize:  batchSize,
		maxRetries: maxRetries,
		backoff:    backoff,
	}
	writer.start()
	return writer, nil
}

func (b *bulkWriter) start() {
	workers := b.syncCfg.WorkerCount
	if workers <= 0 {
		workers = 2
	}
	for i := 0; i < workers; i++ {
		b.wg.Add(1)
		go b.run()
	}
}

func (b *bulkWriter) run() {
	defer b.wg.Done()
	for {
		select {
		case <-b.ctx.Done():
			return
		case docs, ok := <-b.queue:
			if !ok {
				return
			}
			if len(docs) == 0 {
				continue
			}
			b.flushWithRetry(docs)
		}
	}
}

// Enqueue 将文档批次放入队列
func (b *bulkWriter) Enqueue(ctx context.Context, docs []Document) error {
	if len(docs) == 0 {
		return nil
	}

	for start := 0; start < len(docs); start += b.batchSize {
		end := start + b.batchSize
		if end > len(docs) {
			end = len(docs)
		}

		chunk := docs[start:end]

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-b.ctx.Done():
			return errors.New("写入器已关闭")
		case b.queue <- chunk:
		}
	}

	return nil
}

// Close 关闭写入器并等待任务结束
func (b *bulkWriter) Close() error {
	close(b.queue)
	b.wg.Wait()
	b.cancel()
	return nil
}

func (b *bulkWriter) flushWithRetry(docs []Document) {
	attempt := 1
	pending := docs

	for {
		if err := b.doFlush(pending); err != nil {
			var retryErr *retryableError
			if errors.As(err, &retryErr) {
				if attempt >= b.maxRetries {
					log.Printf("批量写入重试次数已达上限, 放弃 %d 条文档", len(retryErr.docs))
					return
				}
				attempt++
				pending = retryErr.docs
				b.sleepWithContext(time.Duration(attempt) * b.backoff)
				continue
			}

			log.Printf("批量写入失败(不可重试): %v", err)
			return
		}

		return
	}
}

func (b *bulkWriter) doFlush(docs []Document) error {
	payload, err := b.buildPayload(docs)
	if err != nil {
		// 打印更详细的错误信息
		log.Printf("构建批量请求payload失败: %v", err)
		return err
	}

	options := []func(*esapi.BulkRequest){b.client.Bulk.WithContext(b.ctx)}
	if b.syncCfg.Refresh != "" {
		options = append(options, b.client.Bulk.WithRefresh(b.syncCfg.Refresh))
	}

	timeout := b.syncCfg.TimeoutSeconds
	if timeout <= 0 {
		timeout = b.cluster.TimeoutSeconds
	}
	if timeout > 0 {
		options = append(options, b.client.Bulk.WithTimeout(time.Duration(timeout)*time.Second))
	}

	res, err := b.client.Bulk(bytes.NewReader(payload), options...)
	if err != nil {
		return err
	}
	defer res.Body.Close()

	if res.IsError() {
		body, readErr := io.ReadAll(res.Body)
		if readErr != nil {
			return fmt.Errorf("bulk 请求失败且无法读取响应: %w", readErr)
		}
		return fmt.Errorf("bulk 请求失败: %s", strings.TrimSpace(string(body)))
	}

	var response bulkResponse
	if err := json.NewDecoder(res.Body).Decode(&response); err != nil {
		return fmt.Errorf("解析批量响应失败: %w", err)
	}

	if !response.Errors {
		return nil
	}

	retryDocs := make([]Document, 0)
	for idx, item := range response.Items {
		for _, result := range item {
			if result.Error == nil {
				continue
			}

			if result.Status == 429 || result.Status >= 500 {
				retryDocs = append(retryDocs, docs[idx])
				continue
			}

			log.Printf("文档写入失败(不重试): id=%s status=%d type=%s reason=%s", docs[idx].ID, result.Status, result.Error.Type, result.Error.Reason)
		}
	}

	if len(retryDocs) > 0 {
		return &retryableError{docs: retryDocs}
	}

	return nil
}

func (b *bulkWriter) buildPayload(docs []Document) ([]byte, error) {
	// 使用新的方法处理大数字精度问题，避免JavaScript的精度丢失
	return buildPayloadWithNumberHandling(docs, b.index)
}

func (b *bulkWriter) sleepWithContext(d time.Duration) {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-b.ctx.Done():
	case <-timer.C:
	}
}

type bulkResponse struct {
	Errors bool                          `json:"errors"`
	Items  []map[string]bulkItemResponse `json:"items"`
}

type bulkItemResponse struct {
	Status int            `json:"status"`
	Error  *bulkItemError `json:"error,omitempty"`
}

type bulkItemError struct {
	Type   string `json:"type"`
	Reason string `json:"reason"`
}

type retryableError struct {
	docs []Document
}

func (r *retryableError) Error() string {
	return "bulk 返回部分可重试错误"
}
