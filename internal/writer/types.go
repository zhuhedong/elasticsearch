package writer

// Document 表示待写入 ES 的文档
type Document struct {
	ID   string
	Body map[string]any
}
