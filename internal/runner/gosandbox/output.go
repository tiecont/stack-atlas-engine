package gosandbox

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"unicode/utf8"

	"stack-atlas-engine/internal/execution"
)

const (
	maxJSONLineBytes = 256 << 10 // 256 KiB cap per raw JSON line while draining oversized streams.
	stderrChunkBytes = 32 << 10
)

type boundedUTF8Buffer struct {
	limit     int
	buf       []byte
	truncated bool
}

func newBoundedUTF8Buffer(limit int) *boundedUTF8Buffer {
	if limit < 0 {
		limit = 0
	}
	return &boundedUTF8Buffer{limit: limit}
}

func (b *boundedUTF8Buffer) Write(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if len(b.buf) >= b.limit {
		b.truncated = true
		return len(p), nil
	}
	remaining := b.limit - len(b.buf)
	if len(p) > remaining {
		b.buf = append(b.buf, p[:remaining]...)
		b.truncated = true
		return len(p), nil
	}
	b.buf = append(b.buf, p...)
	return len(p), nil
}

func (b *boundedUTF8Buffer) WriteString(s string) {
	_, _ = b.Write([]byte(s))
}

func (b *boundedUTF8Buffer) MarkTruncated() {
	b.truncated = true
}

func (b *boundedUTF8Buffer) Result() (string, bool) {
	if len(b.buf) == 0 {
		return "", b.truncated
	}
	data := b.buf
	if b.truncated {
		// Drop trailing incomplete multi-byte UTF-8 sequence created by byte slicing.
		for len(data) > 0 && !utf8.Valid(data) {
			if utf8.FullRune(data) {
				break
			}
			// Trim at most 3 trailing continuation/start bytes.
			if len(b.buf)-len(data) >= 3 {
				break
			}
			data = data[:len(data)-1]
		}
	}
	out := string(data)
	if !utf8.ValidString(out) {
		out = strings.ToValidUTF8(out, "\uFFFD")
		if len(out) > b.limit && b.limit >= 0 {
			out = trimToValidUTF8Bytes(out, b.limit)
			b.truncated = true
		}
	}
	return out, b.truncated
}

func trimToValidUTF8Bytes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

type goTestEvent struct {
	Action      string `json:"Action"`
	Package     string `json:"Package"`
	Test        string `json:"Test"`
	Output      string `json:"Output"`
	FailedBuild string `json:"FailedBuild"`
}

type testRunAccumulator struct {
	stdout          *boundedUTF8Buffer
	testStates      map[string]string
	buildFailed     bool
	packageFailed   bool
	sawPanicOrFatal bool
}

func newTestRunAccumulator(maxOutputBytes int) *testRunAccumulator {
	return &testRunAccumulator{
		stdout:     newBoundedUTF8Buffer(maxOutputBytes),
		testStates: make(map[string]string),
	}
}

func (a *testRunAccumulator) consumeStdout(r io.Reader) {
	br := bufio.NewReaderSize(r, 32<<10)
	for {
		line, lineTruncated, err := readLineBounded(br, maxJSONLineBytes)
		if lineTruncated {
			a.stdout.MarkTruncated()
		}
		if len(line) > 0 {
			a.processLine(line)
		}
		if err != nil {
			break
		}
	}
}

func (a *testRunAccumulator) processLine(line []byte) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) > 0 && trimmed[0] == '{' {
		var ev goTestEvent
		if err := json.Unmarshal(trimmed, &ev); err == nil && ev.Action != "" {
			switch ev.Action {
			case "build-fail":
				a.buildFailed = true
			case "build-output", "output":
				if ev.Output != "" {
					a.stdout.WriteString(ev.Output)
					if looksLikeRuntimeCrash(ev.Output) {
						a.sawPanicOrFatal = true
					}
				}
			case "pass", "fail", "skip":
				if ev.FailedBuild != "" {
					a.buildFailed = true
				}
				if ev.Test == "" {
					if ev.Action == "fail" {
						a.packageFailed = true
					}
				} else if !strings.Contains(ev.Test, "/") {
					a.testStates[ev.Test] = ev.Action
				}
			}
			return
		}
	}

	raw := string(line)
	a.stdout.WriteString(raw)
	if looksLikeRuntimeCrash(raw) {
		a.sawPanicOrFatal = true
	}
}

func (a *testRunAccumulator) summary() execution.TestSummary {
	var s execution.TestSummary
	s.Total = len(a.testStates)
	for _, state := range a.testStates {
		switch state {
		case "pass":
			s.Passed++
		case "fail":
			s.Failed++
		}
	}
	return s
}

func looksLikeRuntimeCrash(text string) bool {
	return strings.Contains(text, "panic: ") ||
		strings.Contains(text, "fatal error:") ||
		strings.Contains(text, "runtime error:") ||
		strings.Contains(text, "SIGSEGV:") ||
		strings.Contains(text, "SIGABRT:")
}

func consumeStderr(r io.Reader, maxOutputBytes int) (string, bool, bool) {
	buf := newBoundedUTF8Buffer(maxOutputBytes)
	tmp := make([]byte, stderrChunkBytes)
	var sawCrash bool
	for {
		n, err := r.Read(tmp)
		if n > 0 {
			chunk := tmp[:n]
			_, _ = buf.Write(chunk)
			if !sawCrash && looksLikeRuntimeCrash(string(chunk)) {
				sawCrash = true
			}
		}
		if err != nil {
			break
		}
	}
	text, truncated := buf.Result()
	return text, truncated, sawCrash
}

// readLineBounded reads a single '\n'-terminated line up to maxBytes without
// buffering unbounded memory if a line lacks newlines.
func readLineBounded(br *bufio.Reader, maxBytes int) ([]byte, bool, error) {
	var line []byte
	truncated := false
	for {
		frag, err := br.ReadSlice('\n')
		if len(frag) > 0 {
			if len(line) < maxBytes {
				remain := maxBytes - len(line)
				if len(frag) > remain {
					line = append(line, frag[:remain]...)
					truncated = true
				} else {
					line = append(line, frag...)
				}
			} else {
				truncated = true
			}
		}
		if !errors.Is(err, bufio.ErrBufferFull) {
			return line, truncated, err
		}
	}
}

func classifyStatus(
	exitCode int,
	timedOut bool,
	acc *testRunAccumulator,
	stderrText string,
	stderrCrash bool,
	summary execution.TestSummary,
) (execution.Outcome, execution.Status) {
	if timedOut {
		return execution.OutcomeFailed, execution.StatusTimeout
	}
	if exitCode == 0 && !acc.buildFailed && !acc.packageFailed && summary.Failed == 0 {
		return execution.OutcomeSucceeded, execution.StatusPassed
	}
	if acc.buildFailed {
		return execution.OutcomeFailed, execution.StatusCompileError
	}
	if acc.sawPanicOrFatal || stderrCrash {
		return execution.OutcomeFailed, execution.StatusRuntimeError
	}
	// Go testing exits 1 on normal test failures, whereas Go runtime aborts/signals
	// exit >= 2 or negative (-1). If no tests ran and exit != 0, treat Go toolchain
	// setup/module errors as COMPILE_ERROR and crashes/signals as RUNTIME_ERROR.
	if summary.Total == 0 {
		if looksLikeCompileOrModuleError(stderrText) || exitCode == 1 {
			return execution.OutcomeFailed, execution.StatusCompileError
		}
		return execution.OutcomeFailed, execution.StatusRuntimeError
	}
	if summary.Failed > 0 || acc.packageFailed || exitCode == 1 {
		return execution.OutcomeFailed, execution.StatusFailed
	}
	return execution.OutcomeFailed, execution.StatusRuntimeError
}

func looksLikeCompileOrModuleError(stderrText string) bool {
	return strings.Contains(stderrText, "go.mod") ||
		strings.Contains(stderrText, "cannot find") ||
		strings.Contains(stderrText, "GOPROXY=off") ||
		strings.Contains(stderrText, "build failed") ||
		strings.Contains(stderrText, "syntax error") ||
		strings.Contains(stderrText, "no Go files")
}
