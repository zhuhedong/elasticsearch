package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

// Config 描述全局配置入口
type Config struct {
	Source     ClusterConfig    `yaml:"source"`
	Target     ClusterConfig    `yaml:"target"`
	Sync       SyncConfig       `yaml:"sync"`
	Monitoring MonitoringConfig `yaml:"monitoring"`
}

// ClusterConfig 描述一个 Elasticsearch 集群连接信息
type ClusterConfig struct {
	Addresses      []string `yaml:"addresses"`
	APIKey         string   `yaml:"apiKey"`
	Username       string   `yaml:"username"`
	Password       string   `yaml:"password"`
	TimeoutSeconds int      `yaml:"timeoutSeconds"`
}

// SyncConfig 控制同步的全局策略
type SyncConfig struct {
	BatchSize            int           `yaml:"batchSize"`
	WorkerCount          int           `yaml:"workerCount"`
	RetryMax             int           `yaml:"retryMax"`
	RetryBackoffMs       int           `yaml:"retryBackoffMs"`
	TimeoutSeconds       int           `yaml:"timeoutSeconds"`
	Refresh              string        `yaml:"refresh"`
	ScrollTimeoutSeconds int           `yaml:"scrollTimeoutSeconds"`
	Indices              []IndexConfig `yaml:"indices"`
}

// IndexConfig 描述单个索引同步任务
type IndexConfig struct {
	SourceIndex string         `yaml:"source"`
	TargetIndex string         `yaml:"target"`
	Query       map[string]any `yaml:"query"`
	TimeField   string         `yaml:"timeField"`
}

// MonitoringConfig 控制指标与日志输出
type MonitoringConfig struct {
	ListenAddress string `yaml:"listenAddress"`
	Enabled       bool   `yaml:"enabled"`
}

// Load 负责加载 YAML 配置
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("读取配置文件失败: %w", err)
	}

	cfg := &Config{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("解析配置文件失败: %w", err)
	}
	return cfg, nil
}
