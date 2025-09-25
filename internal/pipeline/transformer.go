package pipeline

import (
	"errors"
	"fmt"

	"elasticsync/internal/source"
	"elasticsync/internal/writer"
)

// Transformer 负责将源数据转换为 ES 文档
type Transformer interface {
	Transform(records []source.Record) ([]writer.Document, error)
}

type defaultTransformer struct{}

// NewTransformer 返回默认转换器实现
func NewTransformer() Transformer {
	return &defaultTransformer{}
}

func (d *defaultTransformer) Transform(records []source.Record) ([]writer.Document, error) {
	if len(records) == 0 {
		return nil, nil
	}

	docs := make([]writer.Document, 0, len(records))
	for _, record := range records {
		id, ok := record["_id"]
		if !ok {
			return nil, errors.New("缺少 _id 字段")
		}

		body := make(map[string]any, len(record))
		for k, v := range record {
			if k == "_id" {
				continue
			}
			body[k] = v
		}

		doc := writer.Document{ID: fmt.Sprint(id), Body: body}
		docs = append(docs, doc)
	}
	return docs, nil
}
