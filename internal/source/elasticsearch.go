package source

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/elastic/go-elasticsearch/v8"
	"github.com/elastic/go-elasticsearch/v8/esapi"

	"elasticsync/internal/config"
)

// IndexNotFoundError 表示源索引缺失
type IndexNotFoundError struct {
	Index   string
	Message string
}

func (e *IndexNotFoundError) Error() string {
	msg := strings.TrimSpace(e.Message)
	if msg == "" {
		return fmt.Sprintf("索引 %s 不存在", e.Index)
	}
	return fmt.Sprintf("索引 %s 不存在: %s", e.Index, msg)
}

type esClient struct {
	client      *elasticsearch.Client
	job         config.IndexConfig
	fetchSize   int
	scroll      time.Duration
	concurrency int
}

var esCursorSeq int64

type esCursor struct {
	id          int64
	ch          chan []Record
	totalCh     chan int64
	mu          sync.Mutex
	err         error
	total       int64
	totalSet    bool
	totalClosed bool
}

func newEsCursor(buffer int) *esCursor {
	id := atomic.AddInt64(&esCursorSeq, 1)
	return &esCursor{
		id:      id,
		ch:      make(chan []Record, buffer),
		totalCh: make(chan int64, 1),
	}
}

func (c *esCursor) String() string {
	return fmt.Sprintf("es-cursor-%d", c.id)
}

func (c *esCursor) Total() (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total, c.totalSet
}

func (c *esCursor) TotalChan() <-chan int64 {
	return c.totalCh
}

func (c *esCursor) setTotal(total int64) {
	if total < 0 {
		return
	}
	c.mu.Lock()
	if c.totalSet {
		c.mu.Unlock()
		return
	}
	c.total = total
	c.totalSet = true
	ch := c.totalCh
	c.mu.Unlock()
	select {
	case ch <- total:
	default:
	}
}

func (c *esCursor) closeTotalChan() {
	c.mu.Lock()
	if c.totalClosed {
		c.mu.Unlock()
		return
	}
	c.totalClosed = true
	ch := c.totalCh
	c.mu.Unlock()
	close(ch)
}

func (c *esCursor) setError(err error) {
	if err == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.err == nil {
		c.err = err
	}
}

func (c *esCursor) error() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.err
}

func newElasticsearchClient(cluster config.ClusterConfig, syncCfg config.SyncConfig, job config.IndexConfig) (Client, error) {
	if len(cluster.Addresses) == 0 {
		return nil, errors.New("必须配置源 Elasticsearch 地址")
	}
	if job.SourceIndex == "" {
		return nil, errors.New("必须配置源索引名")
	}

	esConf := elasticsearch.Config{Addresses: cluster.Addresses}
	if cluster.APIKey != "" {
		esConf.APIKey = cluster.APIKey
	}
	if cluster.Username != "" {
		esConf.Username = cluster.Username
		esConf.Password = cluster.Password
	}

	client, err := elasticsearch.NewClient(esConf)
	if err != nil {
		return nil, fmt.Errorf("创建源 Elasticsearch 客户端失败: %w", err)
	}

	fetchSize := syncCfg.BatchSize
	if fetchSize <= 0 {
		fetchSize = 1000
	}

	concurrency := syncCfg.WorkerCount
	if concurrency <= 0 {
		concurrency = 1
	}

	scrollTTL := time.Duration(syncCfg.ScrollTimeoutSeconds) * time.Second
	if scrollTTL <= 0 {
		scrollTTL = 2 * time.Minute
	}

	return &esClient{
		client:      client,
		job:         job,
		fetchSize:   fetchSize,
		scroll:      scrollTTL,
		concurrency: concurrency,
	}, nil
}

func (c *esClient) InitialCursor(ctx context.Context, rangeSpec string) (Cursor, error) {
	total, err := c.countDocuments(ctx, rangeSpec)
	if err != nil {
		return nil, err
	}

	buffer := c.concurrency * 2
	if buffer < 8 {
		buffer = 8
	}

	cursor := newEsCursor(buffer)
	cursor.setTotal(total)
	go c.startWorkers(ctx, cursor, rangeSpec)
	return cursor, nil
}

func (c *esClient) NextBatch(ctx context.Context, cursor Cursor) ([]Record, Cursor, error) {
	handle, ok := cursor.(*esCursor)
	if !ok {
		return nil, cursor, errors.New("cursor 类型不匹配")
	}

	select {
	case <-ctx.Done():
		return nil, cursor, ctx.Err()
	case batch, ok := <-handle.ch:
		if !ok {
			if err := handle.error(); err != nil {
				return nil, cursor, err
			}
			return nil, cursor, nil
		}
		return batch, cursor, nil
	}
}

func (c *esClient) startWorkers(ctx context.Context, cur *esCursor, rangeSpec string) {
	workerCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	for i := 0; i < c.concurrency; i++ {
		sliceID := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := c.streamSlice(workerCtx, cur, rangeSpec, sliceID); err != nil {
				if errors.Is(err, context.Canceled) {
					return
				}
				cur.setError(err)
				cancel()
			}
		}()
	}

	wg.Wait()
	cur.closeTotalChan()
	close(cur.ch)
}

func (c *esClient) streamSlice(ctx context.Context, cur *esCursor, rangeSpec string, sliceID int) error {
	body, err := c.buildSearchBody(rangeSpec, sliceID)
	if err != nil {
		return err
	}

	req := esapi.SearchRequest{
		Index:  []string{c.job.SourceIndex},
		Body:   strings.NewReader(body),
		Scroll: c.scroll,
	}

	res, err := req.Do(ctx, c.client)
	if err != nil {
		return fmt.Errorf("执行初始搜索失败: %w", err)
	}

	if res.StatusCode == 404 {
		data, _ := io.ReadAll(res.Body)
		res.Body.Close()
		return &IndexNotFoundError{Index: c.job.SourceIndex, Message: string(data)}
	}

	searchResp, err := parseSearchResponse(res)
	if err != nil {
		return err
	}

	if searchResp.Hits.Total.Value > 0 {
		cur.setTotal(searchResp.Hits.Total.Value)
	}

	scrollID := searchResp.ScrollID
	defer c.clearScroll(scrollID)

	for {
		if len(searchResp.Hits.Hits) == 0 {
			return nil
		}

		batch := make([]Record, 0, len(searchResp.Hits.Hits))
		for _, hit := range searchResp.Hits.Hits {
			doc := make(Record, len(hit.Source)+1)
			if hit.Source != nil {
				// 处理map中的json.Number类型，保留为字符串避免精度丢失
				processedSource := preserveNumbersInMap(hit.Source)
				for k, v := range processedSource {
					doc[k] = v
				}
			}
			doc["_id"] = hit.ID
			batch = append(batch, doc)
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case cur.ch <- batch:
		}

		scrollReq := esapi.ScrollRequest{
			ScrollID: scrollID,
			Scroll:   c.scroll,
		}

		nextRes, err := scrollReq.Do(ctx, c.client)
		if err != nil {
			return fmt.Errorf("滚动查询失败: %w", err)
		}

		nextResp, err := parseSearchResponse(nextRes)
		if err != nil {
			return err
		}

		if nextResp.Hits.Total.Value > 0 {
			cur.setTotal(nextResp.Hits.Total.Value)
		}

		if nextResp.ScrollID != "" {
			scrollID = nextResp.ScrollID
		}

		searchResp = nextResp
	}
}

func (c *esClient) countDocuments(ctx context.Context, rangeSpec string) (int64, error) {
	query, err := c.buildQuery(rangeSpec)
	if err != nil {
		return 0, err
	}

	body := map[string]any{
		"query": query,
	}

	payload, err := json.Marshal(body)
	if err != nil {
		return 0, fmt.Errorf("序列化 count 请求失败: %w", err)
	}

	req := esapi.CountRequest{
		Index: []string{c.job.SourceIndex},
		Body:  strings.NewReader(string(payload)),
	}

	res, err := req.Do(ctx, c.client)
	if err != nil {
		return 0, fmt.Errorf("count 请求失败: %w", err)
	}

	if res.StatusCode == 404 {
		data, _ := io.ReadAll(res.Body)
		res.Body.Close()
		return 0, &IndexNotFoundError{Index: c.job.SourceIndex, Message: string(data)}
	}

	countResp, err := parseCountResponse(res)
	if err != nil {
		return 0, err
	}
	return countResp.Count, nil
}

func (c *esClient) buildSearchBody(rangeSpec string, sliceID int) (string, error) {
	query, err := c.buildQuery(rangeSpec)
	if err != nil {
		return "", err
	}

	body := map[string]any{
		"size":             c.fetchSize,
		"query":            query,
		"sort":             []map[string]any{{"_doc": map[string]any{}}},
		"track_total_hits": true,
	}

	if c.concurrency > 1 {
		body["slice"] = map[string]any{
			"id":  sliceID,
			"max": c.concurrency,
		}
	}

	payload, err := json.Marshal(body)
	if err != nil {
		return "", fmt.Errorf("序列化搜索请求失败: %w", err)
	}
	return string(payload), nil
}

func (c *esClient) buildQuery(rangeSpec string) (map[string]any, error) {
	filters := make([]map[string]any, 0, 2)

	if len(c.job.Query) > 0 {
		cloned, err := cloneMap(c.job.Query)
		if err != nil {
			return nil, fmt.Errorf("复制基础查询失败: %w", err)
		}
		if cloned != nil {
			filters = append(filters, cloned)
		}
	}

	start, end := parseRangeSpec(rangeSpec)
	if c.job.TimeField != "" && (start != "" || end != "") {
		rangeBody := make(map[string]any)
		if start != "" {
			rangeBody["gte"] = start
		}
		if end != "" {
			rangeBody["lt"] = end
		}
		filters = append(filters, map[string]any{
			"range": map[string]any{
				c.job.TimeField: rangeBody,
			},
		})
	}

	switch len(filters) {
	case 0:
		return map[string]any{"match_all": map[string]any{}}, nil
	case 1:
		return filters[0], nil
	default:
		clauses := make([]any, 0, len(filters))
		for _, f := range filters {
			clauses = append(clauses, f)
		}
		return map[string]any{
			"bool": map[string]any{
				"filter": clauses,
			},
		}, nil
	}
}

func parseRangeSpec(spec string) (string, string) {
	if spec == "" {
		return "", ""
	}
	parts := strings.Split(spec, "/")
	if len(parts) != 2 {
		return "", ""
	}
	start := strings.TrimSpace(parts[0])
	end := strings.TrimSpace(parts[1])
	return start, end
}

func cloneMap(src map[string]any) (map[string]any, error) {
	if src == nil {
		return nil, nil
	}
	raw, err := json.Marshal(src)
	if err != nil {
		return nil, err
	}
	var dst map[string]any
	if err := json.Unmarshal(raw, &dst); err != nil {
		return nil, err
	}
	return dst, nil
}

func parseSearchResponse(res *esapi.Response) (esSearchResponse, error) {
	defer res.Body.Close()
	if res.IsError() {
		data, _ := io.ReadAll(res.Body)
		return esSearchResponse{}, fmt.Errorf("Elasticsearch 响应错误: %s", strings.TrimSpace(string(data)))
	}

	var resp esSearchResponse
	// 使用自定义解码器保留数字精度，防止大数字变成科学计数法
	if err := decodeWithNumberPreservation(res.Body, &resp); err != nil {
		return esSearchResponse{}, fmt.Errorf("解析 Elasticsearch 响应失败: %w", err)
	}
	return resp, nil
}

func parseCountResponse(res *esapi.Response) (countResponse, error) {
	defer res.Body.Close()
	if res.IsError() {
		data, _ := io.ReadAll(res.Body)
		return countResponse{}, fmt.Errorf("count 请求失败: %s", strings.TrimSpace(string(data)))
	}

	var resp countResponse
	// 虽然count通常不会超过int64范围，但为了一致性也使用精度保留的解码器
	if err := decodeWithNumberPreservation(res.Body, &resp); err != nil {
		return countResponse{}, fmt.Errorf("解析 count 响应失败: %w", err)
	}
	return resp, nil
}

func (c *esClient) clearScroll(scrollID string) {
	if scrollID == "" {
		return
	}
	req := esapi.ClearScrollRequest{ScrollID: []string{scrollID}}
	res, err := req.Do(context.Background(), c.client)
	if err != nil {
		log.Printf("清理 scroll 失败: %v", err)
		return
	}
	defer res.Body.Close()

	data, _ := io.ReadAll(res.Body)
	if res.IsError() {
		log.Printf("清理 scroll 返回错误: %s", strings.TrimSpace(string(data)))
	}
}

type esSearchResponse struct {
	ScrollID string `json:"_scroll_id"`
	Hits     struct {
		Total struct {
			Value    int64  `json:"value"`
			Relation string `json:"relation"`
		} `json:"total"`
		Hits []struct {
			ID     string         `json:"_id"`
			Source map[string]any `json:"_source"`
		} `json:"hits"`
	} `json:"hits"`
}

type countResponse struct {
	Count int64 `json:"count"`
}
