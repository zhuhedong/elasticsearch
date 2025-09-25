package exporter

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"

	"elasticsync/internal/pipeline"
	"elasticsync/internal/progress"
	"elasticsync/internal/source"
)

// Export 将源索引的数据导出到本地文件（每行一个 Document JSON）
func Export(ctx context.Context, jobName string, client source.Client, transformer pipeline.Transformer, outputPath string) error {
	cursor, err := client.InitialCursor(ctx, "")
	if err != nil {
		return err
	}

	file, err := os.Create(outputPath)
	if err != nil {
		return fmt.Errorf("创建导出文件失败: %w", err)
	}
	defer file.Close()

	writer := bufio.NewWriter(file)
	defer writer.Flush()

	encoder := json.NewEncoder(writer)
	encoder.SetEscapeHTML(false)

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

		for _, doc := range docs {
			if err := encoder.Encode(doc); err != nil {
				return fmt.Errorf("写入导出文件失败: %w", err)
			}
		}

		reporter.Add(len(docs))
		cursor = nextCursor
	}
}
