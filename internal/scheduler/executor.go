package scheduler

import (
	"context"
	"log"
	"time"

	"elasticsync/internal/config"
	"elasticsync/internal/governance"
	"elasticsync/internal/pipeline"
	"elasticsync/internal/source"
	"elasticsync/internal/writer"
)

// Executor 负责协调批量调度的主流程
type Executor struct {
	cfg         config.SchedulerConfig
	source      source.Client
	transformer pipeline.Transformer
	writer      writer.BulkWriter
	tasks       governance.Store
}

// NewExecutor 构造执行器
func NewExecutor(cfg config.SchedulerConfig, src source.Client, transformer pipeline.Transformer, writer writer.BulkWriter, store governance.Store) *Executor {
	return &Executor{cfg: cfg, source: src, transformer: transformer, writer: writer, tasks: store}
}

// Run 根据配置执行一次或常驻任务
func (e *Executor) Run(ctx context.Context) error {
	if e.cfg.Mode == "oneoff" {
		return e.runOnce(ctx, e.cfg.InitialRange)
	}

	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			if err := e.runOnce(ctx, e.cfg.IncrementalSpan); err != nil {
				log.Printf("批次执行失败: %v", err)
			}
		}
	}
}

func (e *Executor) runOnce(ctx context.Context, rangeSpec string) error {
	batch, err := e.tasks.CreateBatch(rangeSpec)
	if err != nil {
		return err
	}
	defer e.tasks.FinalizeBatch(batch.ID)

	cursor, err := e.source.InitialCursor(ctx, rangeSpec)
	if err != nil {
		return err
	}

	for {
		records, nextCursor, err := e.source.NextBatch(ctx, cursor)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			return nil
		}

		docs, err := e.transformer.Transform(records)
		if err != nil {
			return err
		}
		if len(docs) == 0 {
			cursor = nextCursor
			continue
		}

		if err := e.writer.Enqueue(ctx, docs); err != nil {
			return err
		}

		cursor = nextCursor
	}
}
