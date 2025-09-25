package source

import (
	"encoding/json"
	"io"
)

// decodeWithNumberPreservation 解析JSON时保留大数字精度
// 专门处理大数字精度问题，避免转换为float64时丢失精度
func decodeWithNumberPreservation(data io.Reader, v interface{}) error {
	decoder := json.NewDecoder(data)
	// 使用Number类型保留数字原始字符串，避免精度丢失
	decoder.UseNumber()
	return decoder.Decode(v)
}

// preserveNumbersInMap 递归处理map中的json.Number类型
// 将json.Number保留为字符串，确保精度不丢失
func preserveNumbersInMap(m map[string]any) map[string]any {
	for k, v := range m {
		switch val := v.(type) {
		case json.Number:
			// 对于大数字，保留原始字符串形式
			// 注意：这里不要尝试转换成int64或float64，会丢失精度
			m[k] = string(val)
		case map[string]any:
			// 递归处理嵌套的map
			m[k] = preserveNumbersInMap(val)
		case []any:
			// 处理数组中的元素
			for i, item := range val {
				if subMap, ok := item.(map[string]any); ok {
					val[i] = preserveNumbersInMap(subMap)
				} else if num, ok := item.(json.Number); ok {
					val[i] = string(num)
				}
			}
		}
	}
	return m
}

// marshalWithNumberPreservation 序列化时保留数字精度
// 将字符串形式的数字直接写入JSON，避免转换
func marshalWithNumberPreservation(v interface{}) ([]byte, error) {
	// 先用标准json.Marshal序列化
	data, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	
	// 如果需要更精确的控制，可以使用自定义编码器
	// 但目前保留字符串形式已经足够
	return data, nil
}