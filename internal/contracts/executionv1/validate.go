package executionv1

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"stack-atlas-engine/internal/execution"
)

var (
	uuidPattern        = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-8][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$`)
	occurredAtPattern  = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$`)
	traceparentPattern = regexp.MustCompile(`^00-([0-9a-f]{32})-([0-9a-f]{16})-[0-9a-f]{2}$`)
)

func decodeStrictObject(raw []byte, required []string, optional []string) (map[string]json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return nil, fmt.Errorf("expected JSON object")
	}

	requiredSet := make(map[string]struct{}, len(required))
	for _, key := range required {
		requiredSet[key] = struct{}{}
	}
	optionalSet := make(map[string]struct{}, len(optional))
	for _, key := range optional {
		optionalSet[key] = struct{}{}
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("invalid JSON object: %w", err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil, fmt.Errorf("expected JSON object")
	}

	fields := make(map[string]json.RawMessage, len(required)+len(optional))
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("invalid JSON object key: %w", err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, fmt.Errorf("expected string key in JSON object")
		}
		_, isReq := requiredSet[key]
		_, isOpt := optionalSet[key]
		if !isReq && !isOpt {
			return nil, fmt.Errorf("unknown field %q", key)
		}
		if _, dup := fields[key]; dup {
			return nil, fmt.Errorf("duplicate field %q", key)
		}

		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, fmt.Errorf("invalid value for field %q: %w", key, err)
		}
		if bytes.Equal(bytes.TrimSpace(val), []byte("null")) {
			return nil, fmt.Errorf("field %q must not be null", key)
		}
		fields[key] = val
	}

	endTok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("invalid JSON object termination: %w", err)
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
		return nil, fmt.Errorf("expected closing brace in JSON object")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("unexpected trailing JSON data")
	}

	for _, key := range required {
		if _, present := fields[key]; !present {
			return nil, fmt.Errorf("missing required field %q", key)
		}
	}
	return fields, nil
}

func decodeStrictArray(raw []byte) ([]json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return nil, fmt.Errorf("expected JSON array")
	}

	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("invalid JSON array: %w", err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '[' {
		return nil, fmt.Errorf("expected JSON array")
	}

	var items []json.RawMessage
	for dec.More() {
		var item json.RawMessage
		if err := dec.Decode(&item); err != nil {
			return nil, fmt.Errorf("invalid JSON array element: %w", err)
		}
		if bytes.Equal(bytes.TrimSpace(item), []byte("null")) {
			return nil, fmt.Errorf("array element must not be null")
		}
		items = append(items, item)
	}

	endTok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("invalid JSON array termination: %w", err)
	}
	if delim, ok := endTok.(json.Delim); !ok || delim != ']' {
		return nil, fmt.Errorf("expected closing bracket in JSON array")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("unexpected trailing JSON data")
	}
	return items, nil
}

func parseStrictString(field string, raw json.RawMessage) (string, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || trimmed[0] != '"' {
		return "", fmt.Errorf("field %q must be a string", field)
	}
	var value string
	if err := json.Unmarshal(trimmed, &value); err != nil {
		return "", fmt.Errorf("field %q must be a valid JSON string: %w", field, err)
	}
	if !utf8.ValidString(value) {
		return "", fmt.Errorf("field %q must be valid UTF-8", field)
	}
	return value, nil
}

func parseStrictInt(field string, raw json.RawMessage) (int, error) {
	v, err := parseStrictInt64(field, raw)
	if err != nil {
		return 0, err
	}
	const maxSafeInt = 9007199254740991
	if v < -maxSafeInt || v > maxSafeInt {
		return 0, fmt.Errorf("field %q is out of safe integer range", field)
	}
	return int(v), nil
}

func parseStrictInt64(field string, raw json.RawMessage) (int64, error) {
	trimmed := string(bytes.TrimSpace(raw))
	if trimmed == "" || trimmed[0] == '"' || trimmed[0] == '{' || trimmed[0] == '[' {
		return 0, fmt.Errorf("field %q must be an integer", field)
	}
	v, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("field %q must be an integer: %w", field, err)
	}
	const maxSafeInt = 9007199254740991
	if v < -maxSafeInt || v > maxSafeInt {
		return 0, fmt.Errorf("field %q is out of safe integer range", field)
	}
	return v, nil
}

func parseStrictBool(field string, raw json.RawMessage) (bool, error) {
	trimmed := bytes.TrimSpace(raw)
	switch {
	case bytes.Equal(trimmed, []byte("true")):
		return true, nil
	case bytes.Equal(trimmed, []byte("false")):
		return false, nil
	default:
		return false, fmt.Errorf("field %q must be a boolean", field)
	}
}

func validateUUID(field, value string) error {
	if !uuidPattern.MatchString(value) {
		return fmt.Errorf("field %q must be a valid RFC 4122 UUID", field)
	}
	return nil
}

func validateOccurredAt(value string) error {
	if !occurredAtPattern.MatchString(value) {
		return fmt.Errorf("field %q must be an ISO-8601 UTC timestamp ending in Z", "occurred_at")
	}
	if _, err := time.Parse(time.RFC3339Nano, value); err != nil {
		return fmt.Errorf("field %q is not a valid calendar timestamp: %w", "occurred_at", err)
	}
	return nil
}

func validateBoundedID(field, value string, maxChars int) error {
	count := utf8.RuneCountInString(value)
	if count < 1 || count > maxChars {
		return fmt.Errorf("field %q must be 1..%d characters", field, maxChars)
	}
	for _, r := range value {
		if unicode.IsSpace(r) || r < 0x20 || r == 0x7f || unicode.IsControl(r) {
			return fmt.Errorf("field %q must not contain whitespace or control characters", field)
		}
	}
	return nil
}

func validateTraceparent(value string) error {
	matches := traceparentPattern.FindStringSubmatch(value)
	if len(matches) != 3 {
		return fmt.Errorf("field %q must be a valid W3C traceparent", "traceparent")
	}
	if matches[1] == "00000000000000000000000000000000" {
		return fmt.Errorf("field %q must have a non-zero trace ID", "traceparent")
	}
	if matches[2] == "0000000000000000" {
		return fmt.Errorf("field %q must have a non-zero parent ID", "traceparent")
	}
	return nil
}

func validateRelativePath(path string) error {
	if !utf8.ValidString(path) {
		return fmt.Errorf("file path must be valid UTF-8")
	}
	runeCount := utf8.RuneCountInString(path)
	if len(path) < 1 || len(path) > MaxPathLength || runeCount < 1 || runeCount > MaxPathLength {
		return fmt.Errorf("file path must be 1..%d UTF-8 bytes/characters", MaxPathLength)
	}
	if strings.HasPrefix(path, "/") || strings.HasSuffix(path, "/") {
		return fmt.Errorf("file path %q must be a relative path without leading or trailing slash", path)
	}
	for _, r := range path {
		if r == '\\' || r == ':' || r == 0 || r < 0x20 || r == 0x7f || unicode.IsControl(r) {
			return fmt.Errorf("file path %q contains forbidden character", path)
		}
	}
	for _, seg := range strings.Split(path, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("file path %q contains forbidden segment %q", path, seg)
		}
	}
	return nil
}

func validateEntryPackage(pkg string) error {
	if !utf8.ValidString(pkg) {
		return fmt.Errorf("entry_package must be valid UTF-8")
	}
	runeCount := utf8.RuneCountInString(pkg)
	if len(pkg) < 1 || len(pkg) > MaxPathLength || runeCount < 1 || runeCount > MaxPathLength {
		return fmt.Errorf("entry_package must be 1..%d UTF-8 bytes/characters", MaxPathLength)
	}
	if strings.HasPrefix(pkg, "/") || strings.HasPrefix(pkg, "-") || strings.HasSuffix(pkg, "/") {
		return fmt.Errorf("entry_package %q must not start with '/' or '-' or end with '/'", pkg)
	}
	for _, r := range pkg {
		if unicode.IsSpace(r) || r == '\\' || r == ':' || r == 0 || r < 0x20 || r == 0x7f || unicode.IsControl(r) {
			return fmt.Errorf("entry_package %q contains forbidden character", pkg)
		}
	}
	segments := strings.Split(pkg, "/")
	for i, seg := range segments {
		if seg == "" {
			return fmt.Errorf("entry_package %q must not contain empty path segments", pkg)
		}
		if seg == ".." {
			return fmt.Errorf("entry_package %q must not contain '..' traversal segments", pkg)
		}
		if seg == "." && i > 0 {
			return fmt.Errorf("entry_package %q must not contain interior '.' segments", pkg)
		}
	}
	return nil
}

func parseFileEntries(field string, raw json.RawMessage) ([]execution.SourceFile, error) {
	return parseFileEntriesAllowEmpty(field, raw, false)
}

func parseFileEntriesAllowEmpty(field string, raw json.RawMessage, allowEmpty bool) ([]execution.SourceFile, error) {
	items, err := decodeStrictArray(raw)
	if err != nil {
		return nil, fmt.Errorf("field %q: %w", field, err)
	}
	minEntries := 1
	if allowEmpty {
		minEntries = 0
	}
	if len(items) < minEntries || len(items) > MaxFilesPerSet {
		return nil, fmt.Errorf("field %q must contain %d..%d entries", field, minEntries, MaxFilesPerSet)
	}

	files := make([]execution.SourceFile, 0, len(items))
	seen := make(map[string]struct{}, len(items))
	for i, item := range items {
		obj, err := decodeStrictObject(item, []string{"path", "content"}, nil)
		if err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", field, i, err)
		}
		path, err := parseStrictString("path", obj["path"])
		if err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", field, i, err)
		}
		if err := validateRelativePath(path); err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", field, i, err)
		}
		if _, dup := seen[path]; dup {
			return nil, fmt.Errorf("%s[%d]: duplicate path %q", field, i, path)
		}
		seen[path] = struct{}{}

		content, err := parseStrictString("content", obj["content"])
		if err != nil {
			return nil, fmt.Errorf("%s[%d]: %w", field, i, err)
		}
		if len(content) > MaxFileBytes {
			return nil, fmt.Errorf("%s[%d]: content exceeds %d UTF-8 bytes", field, i, MaxFileBytes)
		}
		files = append(files, execution.SourceFile{Path: path, Content: content})
	}
	return files, nil
}

func parseBoundedInt(field string, raw json.RawMessage, minVal, maxVal int) (int, error) {
	v, err := parseStrictInt(field, raw)
	if err != nil {
		return 0, err
	}
	if v < minVal || v > maxVal {
		return 0, fmt.Errorf("field %q must be between %d and %d", field, minVal, maxVal)
	}
	return v, nil
}
