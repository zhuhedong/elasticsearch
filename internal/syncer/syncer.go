package syncer

import (
	"context"

	"elasticsync/internal/pipeline"
	"elasticsync/internal/progress"
	"elasticsync/internal/source"
	"elasticsync/internal/writer"
)

// Run 负责把源端数据同步到目标端，完整消费一次滚动游标
func Run(ctx context.Context, jobName string, client source.Client, transformer pipeline.Transformer, writer writer.BulkWriter) error {
	cursor, err := client.InitialCursor(ctx, "")
	if err != nil {
		return err
	}

	reporter := progress.NewReporter(jobName)
	reporter.Start()
	defer reporter.Stop()

	if totalAware, ok := cursor.(source.TotalAwareCursor); ok {
		if total, ok := totalAware.Total(); ok {
			reporter.SetTotal(total)
		} else {
			reporter.ObserveTotal(totalAware.TotalChan())
		}
	}

	for {
		records, nextCursor, err := client.NextBatch(ctx, cursor)
		if err != nil {
			return err
		}
		if len(records) == 0 {
			return nil
		}

		docs, err := transformer.Transform(records)
		if err != nil {
			return err
		}
		if len(docs) == 0 {
			cursor = nextCursor
			continue
		}

		if err := writer.Enqueue(ctx, docs); err != nil {
			return err
		}

		reporter.Add(len(docs))

		cursor = nextCursor
	}
}
