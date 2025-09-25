package writer

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
)

var bigIntPattern = regexp.MustCompile(`^\-?\d{16,}$`)

// buildPayloadWithNumberHandling 构建批量请求payload，处理大数字精度
// 专门处理JavaScript数字精度问题，避免超过MAX_SAFE_INTEGER的数字丢失精度
func buildPayloadWithNumberHandling(docs []Document, index string) ([]byte, error) {
	var buf bytes.Buffer

	for idx, doc := range docs {
		if len(doc.Body) == 0 {
			return nil, fmt.Errorf("文档 %s 缺少内容", doc.ID)
		}

		meta := map[string]any{
			"index": map[string]any{
				"_index": index,
			},
		}

		if doc.ID != "" {
			meta["index"].(map[string]any)["_id"] = doc.ID
		}

		metaLine, err := json.Marshal(meta)
		if err != nil {
			return nil, fmt.Errorf("序列化批量元数据失败: %w", err)
		}
		buf.Write(metaLine)
		buf.WriteByte('\n')

		// 处理文档body，确保大数字保持原样
		processedBody := processDocumentForSerialization(doc.Body)
		bodyLine, err := json.Marshal(processedBody)
		if err != nil {
			// 打印导致错误的具体数据，方便调试
			debugData, _ := json.MarshalIndent(doc.Body, "", "  ")
			return nil, fmt.Errorf("序列化文档失败 (索引=%d, ID=%s): %w\n原始数据:\n%s", 
				idx, doc.ID, err, string(debugData))
		}
		buf.Write(bodyLine)
		buf.WriteByte('\n')
	}

	return buf.Bytes(), nil
}

// processDocumentForSerialization 处理文档以保留数字精度
func processDocumentForSerialization(doc map[string]any) map[string]any {
	result := make(map[string]any, len(doc))
	for k, v := range doc {
		result[k] = processValueForSerialization(v)
	}
	return result
}

// BigNumberString 包装大数字字符串，实现自定义JSON序列化
type BigNumberString string

// MarshalJSON 实现json.Marshaler接口，将字符串作为数字输出
func (b BigNumberString) MarshalJSON() ([]byte, error) {
	// 验证字符串是否是有效的JSON数字
	s := strings.TrimSpace(string(b))
	original := string(b)
	
	// 检查是否是有效的数字格式
	if s == "" {
		return []byte("null"), nil
	}
	
	// 验证是否是有效的JSON数字格式（不实际转换，避免精度丢失）
	if !isValidJSONNumber(s) {
		// 如果不是有效数字，作为字符串返回
		// 记录日志以便调试
		if s != original {
			// 有前后空格的情况
			fmt.Printf("警告: BigNumberString值包含空格，将作为字符串处理: '%s' (去空格后: '%s')\n", original, s)
		}
		return json.Marshal(original)
	}
	
	// 是有效数字，直接返回（不加引号）
	return []byte(s), nil
}

// isValidJSONNumber 检查字符串是否是有效的JSON数字格式
func isValidJSONNumber(s string) bool {
	// JSON数字正则：可选负号 + 整数部分 + 可选小数部分 + 可选指数部分
	// 整数部分：0 或 非零数字开头的数字序列
	// 小数部分：. 后跟一个或多个数字
	// 指数部分：e或E，可选的+或-，一个或多个数字
	jsonNumberPattern := regexp.MustCompile(`^-?(0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?$`)
	return jsonNumberPattern.MatchString(s)
}

// processValueForSerialization 递归处理值，确保大数字不丢失精度
func processValueForSerialization(v any) any {
	switch val := v.(type) {
	case string:
		// 如果是数字字符串且是大数字，使用自定义类型
		if isBigNumber(val) {
			// 使用自定义类型，序列化时输出为数字而非字符串
			return BigNumberString(val)
		}
		return val
	case map[string]any:
		// 递归处理嵌套map
		result := make(map[string]any, len(val))
		for k, subVal := range val {
			result[k] = processValueForSerialization(subVal)
		}
		return result
	case []any:
		// 递归处理数组
		result := make([]any, len(val))
		for i, item := range val {
			result[i] = processValueForSerialization(item)
		}
		return result
	default:
		return v
	}
}

// isBigNumber 检查字符串是否是大数字
func isBigNumber(s string) bool {
	// 先去除前后空格
	trimmed := strings.TrimSpace(s)
	
	// 检查是否是数字字符串（16位以上的整数）
	if !bigIntPattern.MatchString(trimmed) {
		return false
	}
	
	// 检查是否超过JavaScript的安全整数范围
	num, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		// 数字太大无法解析为int64，肯定需要特殊处理
		// 记录调试信息
		if trimmed != s {
			fmt.Printf("调试: 检测到超大数字(含空格): '%s' (去空格后: '%s')\n", s, trimmed)
		}
		return true
	}
	
	// JavaScript的MAX_SAFE_INTEGER是2^53-1
	const maxSafeInteger = 9007199254740991
	const minSafeInteger = -9007199254740991
	
	needsSpecialHandling := num > maxSafeInteger || num < minSafeInteger
	if needsSpecialHandling && trimmed != s {
		fmt.Printf("调试: 检测到大数字(含空格): '%s' (去空格后: '%s', 值: %d)\n", s, trimmed, num)
	}
	
	return needsSpecialHandling
}