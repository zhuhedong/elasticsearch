package importer

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"os"

	"elasticsync/internal/progress"
	"elasticsync/internal/writer"
)

// Import 从导出的文件读取文档并写入目标索引
func Import(ctx context.Context, jobName, inputPath string, batchSize int, bulk writer.BulkWriter) error {
	file, err := os.Open(inputPath)
	if err != nil {
		return fmt.Errorf("打开导入文件失败: %w", err)
	}
	defer file.Close()

	reporter := progress.NewReporter(jobName)
	reporter.Start()
	defer reporter.Stop()

	scanner := bufio.NewScanner(file)
	buf := make([]byte, 0, 1024*1024)
	scanner.Buffer(buf, 1024*1024)

	if batchSize <= 0 {
		batchSize = 1000
	}

	batch := make([]writer.Document, 0, batchSize)

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := bulk.Enqueue(ctx, batch); err != nil {
			return err
		}
		reporter.Add(len(batch))
		batch = batch[:0]
		return nil
	}

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}

		var doc writer.Document
		if err := json.Unmarshal(line, &doc); err != nil {
			return fmt.Errorf("解析导入文件失败: %w", err)
		}
		batch = append(batch, doc)

		if len(batch) >= batchSize {
			if err := flush(); err != nil {
				return err
			}
		}
	}

	if err := scanner.Err(); err != nil {
		return fmt.Errorf("读取导入文件失败: %w", err)
	}

	if err := flush(); err != nil {
		return err
	}

	return nil
}
