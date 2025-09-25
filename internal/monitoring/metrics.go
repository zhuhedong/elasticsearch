package monitoring

import (
	"context"
	"log"
	"net/http"

	"elasticsync/internal/config"
)

// MetricsServer 负责暴露监控指标
type MetricsServer struct {
	cfg config.MonitoringConfig
}

// NewMetricsServer 创建指标服务
func NewMetricsServer(cfg config.MonitoringConfig) *MetricsServer {
	return &MetricsServer{cfg: cfg}
}

// Start 启动 HTTP 服务，当前为占位实现
func (m *MetricsServer) Start(ctx context.Context) {
	if !m.cfg.Enabled {
		return
	}

	srv := &http.Server{Addr: m.cfg.ListenAddress}
	go func() {
		<-ctx.Done()
		_ = srv.Shutdown(context.Background())
	}()

	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Printf("监控服务启动失败: %v", err)
	}
}
