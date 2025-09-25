package progress

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Reporter 负责打印同步进度条
type Reporter struct {
	name       string
	start      time.Time
	processed  int64
	total      int64
	totalSet   int32
	stopCh     chan struct{}
	doneCh     chan struct{}
	once       sync.Once
	ticker     *time.Ticker
	spinnerPos int32
}

// NewReporter 创建进度条实例
func NewReporter(name string) *Reporter {
	return &Reporter{
		name:   name,
		start:  time.Now(),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
}

// Start 启动渲染协程
func (r *Reporter) Start() {
	r.ticker = time.NewTicker(500 * time.Millisecond)
	go func() {
		defer close(r.doneCh)
		for {
			select {
			case <-r.ticker.C:
				r.render(false)
			case <-r.stopCh:
				r.ticker.Stop()
				r.render(true)
				return
			}
		}
	}()
}

// Stop 停止渲染并补齐换行
func (r *Reporter) Stop() {
	r.once.Do(func() {
		close(r.stopCh)
		<-r.doneCh
	})
}

// SetTotal 设置总量
func (r *Reporter) SetTotal(total int64) {
	if total < 0 {
		return
	}
	if atomic.CompareAndSwapInt32(&r.totalSet, 0, 1) {
		atomic.StoreInt64(&r.total, total)
	}
}

// ObserveTotal 监听异步总量更新
func (r *Reporter) ObserveTotal(totalCh <-chan int64) {
	if totalCh == nil {
		return
	}
	go func() {
		select {
		case total, ok := <-totalCh:
			if ok {
				r.SetTotal(total)
			}
		case <-r.stopCh:
		}
	}()
}

// Add 累加处理数量
func (r *Reporter) Add(n int) {
	if n <= 0 {
		return
	}
	atomic.AddInt64(&r.processed, int64(n))
}

func (r *Reporter) render(final bool) {
	processed := atomic.LoadInt64(&r.processed)
	elapsed := time.Since(r.start).Seconds()
	if elapsed <= 0 {
		elapsed = 1
	}
	rate := float64(processed) / elapsed

	if atomic.LoadInt32(&r.totalSet) == 1 {
		total := atomic.LoadInt64(&r.total)
		percent := 0.0
		if total > 0 {
			percent = math.Min(float64(processed)/float64(total), 1)
		}
		barWidth := 30
		filled := int(percent * float64(barWidth))
		if filled > barWidth {
			filled = barWidth
		}
		bar := strings.Repeat("#", filled) + strings.Repeat("-", barWidth-filled)
		fmt.Printf("\r[%s] %6.2f%% %d/%d docs (%.1f docs/s) - %s", bar, percent*100, processed, total, rate, r.name)
	} else {
		spinner := []rune{'|', '/', '-', '\\'}
		idx := atomic.AddInt32(&r.spinnerPos, 1)
		symbol := spinner[int(idx)%len(spinner)]
		fmt.Printf("\r%c processed %d docs (%.1f docs/s) - %s", symbol, processed, rate, r.name)
	}

	if final {
		fmt.Printf("\n")
	}
}
