package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"elasticsync/internal/config"
	"elasticsync/internal/exporter"
	"elasticsync/internal/importer"
	"elasticsync/internal/monitoring"
	"elasticsync/internal/pipeline"
	"elasticsync/internal/source"
	"elasticsync/internal/syncer"
	"elasticsync/internal/writer"
)

func main() {
	flag.Usage = func() {
		var b strings.Builder
		b.WriteString("Usage: elasticsync [options]\n\n")
		b.WriteString("Options:\n")
		flag.VisitAll(func(f *flag.Flag) {
			b.WriteString(fmt.Sprintf("  -%-6s %s (default %q)\n", f.Name, f.Usage, f.DefValue))
		})
		b.WriteString("\nExamples:\n")
		b.WriteString("  # 在线同步（全部索引）\n  ./elasticsync\n")
		b.WriteString("  # 在线同步指定索引\n  ./elasticsync -mode sync -job source-index\n")
		b.WriteString("  # 导出索引为 NDJSON\n  ./elasticsync -mode export -job source-index -file export.ndjson\n")
		b.WriteString("  # 从 NDJSON 导入到目标索引\n  ./elasticsync -mode import -job target-index -file export.ndjson\n\n")
		b.WriteString("配置文件: 默认读取 configs/config.yaml，可通过 ELASTICSYNC_CONFIG 覆盖\n")
		b.WriteString("  source/target: 配置集群地址、认证、超时等信息\n")
		b.WriteString("  sync.indices: 定义 {source,target} 映射，可附加 query/timeField 控制数据范围\n")
		fmt.Fprint(os.Stderr, b.String())
	}

	mode := flag.String("mode", "sync", "运行模式: sync | export | import")
	jobFilter := flag.String("job", "", "指定要处理的索引（source 或 target 名称）")
	filePath := flag.String("file", "", "导入/导出文件路径")
	flag.Parse()

	ctx := context.Background()

	configPath := os.Getenv("ELASTICSYNC_CONFIG")
	if configPath == "" {
		configPath = "configs/config.yaml"
	}

	appConfig, err := config.Load(configPath)
	if err != nil {
		log.Fatalf("加载配置失败: %v", err)
	}

	switch *mode {
	case "sync":
		if err := runSync(ctx, appConfig, *jobFilter); err != nil {
			log.Fatalf("同步模式失败: %v", err)
		}
	case "export":
		if err := runExport(ctx, appConfig, *jobFilter, *filePath); err != nil {
			log.Fatalf("导出模式失败: %v", err)
		}
	case "import":
		if err := runImport(ctx, appConfig, *jobFilter, *filePath); err != nil {
			log.Fatalf("导入模式失败: %v", err)
		}
	default:
		log.Fatalf("未知模式: %s", *mode)
	}
}

func runSync(ctx context.Context, cfg *config.Config, jobFilter string) error {
	metrics := monitoring.NewMetricsServer(cfg.Monitoring)
	go metrics.Start(ctx)

	jobs, err := filterJobs(cfg.Sync.Indices, jobFilter)
	if err != nil {
		return err
	}
	if len(jobs) == 0 {
		return errors.New("未找到任何同步任务")
	}

	for _, job := range jobs {
		jobName := job.SourceIndex + " -> " + job.TargetIndex
		log.Printf("开始同步: %s", jobName)

		sourceClient, err := source.NewElasticsearchClient(cfg.Source, cfg.Sync, job)
		if err != nil {
			return fmt.Errorf("源端初始化失败: %w", err)
		}

		bulkWriter, err := writer.NewBulkWriter(cfg.Target, cfg.Sync, job.TargetIndex)
		if err != nil {
			return fmt.Errorf("写入器初始化失败: %w", err)
		}

		transformer := pipeline.NewTransformer()

		if err := syncer.Run(ctx, jobName, sourceClient, transformer, bulkWriter); err != nil {
			_ = bulkWriter.Close()
			var notFoundErr *source.IndexNotFoundError
			if errors.As(err, &notFoundErr) {
				log.Printf("警告: 源索引不存在，跳过任务 %s (%s)", jobName, notFoundErr.Error())
				continue
			}
			return fmt.Errorf("同步任务失败: %w", err)
		}

		if err := bulkWriter.Close(); err != nil {
			return fmt.Errorf("关闭写入器失败: %w", err)
		}

		log.Printf("同步完成: %s", jobName)
	}

	return nil
}

func runExport(ctx context.Context, cfg *config.Config, jobFilter, output string) error {
	if output == "" {
		return errors.New("导出模式需要指定 --file")
	}

	job, err := pickSingleJob(cfg.Sync.Indices, jobFilter)
	if err != nil {
		return err
	}

	if err := os.MkdirAll(filepath.Dir(output), 0o755); err != nil {
		return fmt.Errorf("创建导出目录失败: %w", err)
	}

	sourceClient, err := source.NewElasticsearchClient(cfg.Source, cfg.Sync, job)
	if err != nil {
		return fmt.Errorf("源端初始化失败: %w", err)
	}

	transformer := pipeline.NewTransformer()
	jobName := job.SourceIndex + " (export)"

	if err := exporter.Export(ctx, jobName, sourceClient, transformer, output); err != nil {
		return err
	}

	log.Printf("导出完成: %s -> %s", job.SourceIndex, output)
	return nil
}

func runImport(ctx context.Context, cfg *config.Config, jobFilter, input string) error {
	if input == "" {
		return errors.New("导入模式需要指定 --file")
	}

	if _, err := os.Stat(input); err != nil {
		return fmt.Errorf("无法访问导入文件: %w", err)
	}

	job, err := pickSingleJob(cfg.Sync.Indices, jobFilter)
	if err != nil {
		return err
	}

	bulkWriter, err := writer.NewBulkWriter(cfg.Target, cfg.Sync, job.TargetIndex)
	if err != nil {
		return fmt.Errorf("写入器初始化失败: %w", err)
	}
	defer bulkWriter.Close()

	jobName := job.TargetIndex + " (import)"

	if err := importer.Import(ctx, jobName, input, cfg.Sync.BatchSize, bulkWriter); err != nil {
		return err
	}

	log.Printf("导入完成: %s -> %s", input, job.TargetIndex)
	return nil
}

func filterJobs(jobs []config.IndexConfig, jobFilter string) ([]config.IndexConfig, error) {
	if jobFilter == "" {
		return jobs, nil
	}
	for _, job := range jobs {
		if job.SourceIndex == jobFilter || job.TargetIndex == jobFilter {
			return []config.IndexConfig{job}, nil
		}
	}
	return nil, fmt.Errorf("未找到索引任务: %s", jobFilter)
}

func pickSingleJob(jobs []config.IndexConfig, jobFilter string) (config.IndexConfig, error) {
	if jobFilter == "" {
		if len(jobs) != 1 {
			return config.IndexConfig{}, errors.New("未指定 --job，且配置中存在多个索引，无法确定要导入/导出的索引")
		}
		return jobs[0], nil
	}

	filtered, err := filterJobs(jobs, jobFilter)
	if err != nil {
		return config.IndexConfig{}, err
	}
	return filtered[0], nil
}
