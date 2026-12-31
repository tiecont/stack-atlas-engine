package gosandbox

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/runner/isolation"
)

const (
	maxOutputLineBytes = 256 << 10 // 256 KiB cap per raw line while draining oversized streams.
	test2jsonFrameByte = 0x16      // ASCII SYN (^V) emitted by Go testing under -test.v=test2json.
)

type goTestEvent struct {
	Action      string `json:"Action"`
	Package     string `json:"Package"`
	Test        string `json:"Test"`
	Output      string `json:"Output"`
	FailedBuild string `json:"FailedBuild"`
}

// goHarnessVerdict is written by the trusted engine-generated TestMain harness
// to out-of-band fd=3 after testing.M.Run() completes.
type goHarnessVerdict struct {
	Nonce     string `json:"nonce"`
	Pkg       string `json:"pkg"`
	Completed bool   `json:"completed"`
	ExitCode  int    `json:"exit_code"`
}

func parseGoHarnessVerdict(raw []byte, expectedNonce, expectedPkg string) (goHarnessVerdict, bool) {
	for _, line := range bytes.Split(raw, []byte("\n")) {
		trimmed := bytes.TrimSpace(line)
		if len(trimmed) == 0 || trimmed[0] != '{' {
			continue
		}
		var v goHarnessVerdict
		if err := json.Unmarshal(trimmed, &v); err != nil {
			continue
		}
		if v.Completed && v.Nonce != "" && v.Nonce == expectedNonce && (expectedPkg == "" || v.Pkg == expectedPkg) {
			return v, true
		}
	}
	return goHarnessVerdict{}, false
}

// testRunAccumulator consumes framed -test.v=test2json output from compiled
// Go test binaries with package-qualified test keys so multi-package runs
// cannot collide and spoofed unframed lines cannot transition test state.
type testRunAccumulator struct {
	stdout         *isolation.BoundedUTF8Buffer
	currentPkg     string
	expectedTests  map[string]struct{}
	testStates     map[string]string
	buildFailed    bool
	packageFailed  bool
	sawPackagePass bool
	framedMode     bool
}

func newTestRunAccumulator(maxOutputBytes int) *testRunAccumulator {
	return &testRunAccumulator{
		stdout:     isolation.NewBoundedUTF8Buffer(maxOutputBytes),
		testStates: make(map[string]string),
	}
}

func newFramedTestAccumulator(maxOutputBytes int, expectedTests map[string]struct{}) *testRunAccumulator {
	return &testRunAccumulator{
		stdout:        isolation.NewBoundedUTF8Buffer(maxOutputBytes),
		expectedTests: expectedTests,
		testStates:    make(map[string]string),
		framedMode:    true,
	}
}

func (a *testRunAccumulator) setCurrentPackage(pkgKey string) {
	a.currentPkg = pkgKey
}

func (a *testRunAccumulator) consumeStdout(r io.Reader) {
	br := bufio.NewReaderSize(r, 32<<10)
	for {
		line, lineTruncated, err := isolation.ReadLineBounded(br, maxOutputLineBytes)
		if lineTruncated {
			a.stdout.MarkTruncated()
		}
		if len(line) > 0 {
			if a.framedMode {
				a.processFramedLine(line)
			} else {
				a.processLine(line)
			}
		}
		if err != nil {
			break
		}
	}
}

func stripTest2JSONControlChars(s string) string {
	return strings.NewReplacer("\x16", "", "\x0f", "", "\x0e", "").Replace(s)
}

func (a *testRunAccumulator) processFramedLine(line []byte) {
	if len(line) > 0 && line[0] == test2jsonFrameByte {
		clean := stripTest2JSONControlChars(string(line[1:]))
		a.stdout.WriteString(clean)
		trimmed := strings.TrimSpace(clean)
		switch {
		case strings.HasPrefix(trimmed, "--- PASS: "):
			if name := parseFramedTestName(strings.TrimPrefix(trimmed, "--- PASS: ")); name != "" {
				a.recordTestState(name, "pass")
			}
		case strings.HasPrefix(trimmed, "--- FAIL: "):
			if name := parseFramedTestName(strings.TrimPrefix(trimmed, "--- FAIL: ")); name != "" {
				a.recordTestState(name, "fail")
			}
		case strings.HasPrefix(trimmed, "--- SKIP: "):
			if name := parseFramedTestName(strings.TrimPrefix(trimmed, "--- SKIP: ")); name != "" {
				a.recordTestState(name, "skip")
			}
		case trimmed == "PASS":
			a.sawPackagePass = true
		case trimmed == "FAIL":
			a.packageFailed = true
		}
		return
	}

	// Unframed line: learner stdout. Strip test2json framing control bytes so
	// human-readable output stays clean, and NEVER alter test states.
	a.stdout.WriteString(stripTest2JSONControlChars(string(line)))
}

func parseFramedTestName(rest string) string {
	fields := strings.Fields(rest)
	if len(fields) == 0 {
		return ""
	}
	return fields[0]
}

func qualifyTestKey(pkgKey, testName string) string {
	if pkgKey == "" || pkgKey == "." {
		return testName
	}
	return pkgKey + "::" + testName
}

func (a *testRunAccumulator) recordTestState(testName, state string) {
	// Count top-level tests only (ignore subtests like TestFoo/case1).
	if strings.Contains(testName, "/") {
		return
	}
	key := qualifyTestKey(a.currentPkg, testName)
	if len(a.expectedTests) > 0 {
		if _, allowed := a.expectedTests[key]; !allowed {
			return
		}
	}
	a.testStates[key] = state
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
				}
			case "pass", "fail", "skip":
				if ev.FailedBuild != "" {
					a.buildFailed = true
				}
				if ev.Test == "" {
					if ev.Action == "fail" {
						a.packageFailed = true
					} else if ev.Action == "pass" {
						a.sawPackagePass = true
					}
				} else {
					a.recordTestState(ev.Test, ev.Action)
				}
			}
			return
		}
	}

	a.stdout.WriteString(string(line))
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

// classifyStatus classifies Go test binary execution using exit code, OS signal
// status, build phase outcome, authenticated fd=3 harness verdict verification,
// and strict Total > 0 && Failed == 0 && Passed == Total (zero skips allowed).
func classifyStatus(
	exitCode int,
	signaled bool,
	timedOut bool,
	verdictVerified bool,
	acc *testRunAccumulator,
	summary execution.TestSummary,
) (execution.Outcome, execution.Status, string) {
	if timedOut {
		return execution.OutcomeFailed, execution.StatusTimeout, ""
	}
	if acc.buildFailed {
		return execution.OutcomeFailed, execution.StatusCompileError, ""
	}
	if signaled || exitCode < 0 || exitCode >= 2 {
		return execution.OutcomeFailed, execution.StatusRuntimeError, ""
	}
	if exitCode == 0 {
		if !verdictVerified {
			return execution.OutcomeFailed, execution.StatusFailed, "grader error: missing nonce-authenticated TestMain verdict on result pipe (possible early os.Exit(0) bypass)"
		}
		if acc.packageFailed || summary.Failed > 0 {
			return execution.OutcomeFailed, execution.StatusFailed, ""
		}
		if summary.Total == 0 {
			return execution.OutcomeFailed, execution.StatusFailed, "grader error: 0 tests executed (passing requires at least one verified grader test)"
		}
		if summary.Passed < summary.Total {
			return execution.OutcomeFailed, execution.StatusFailed, fmt.Sprintf("grader error: %d of %d tests were skipped (zero skipped tests allowed for PASS)", summary.Total-summary.Passed, summary.Total)
		}
		if acc.framedMode && !acc.sawPackagePass {
			return execution.OutcomeFailed, execution.StatusFailed, "grader error: test binary exited 0 without emitting package PASS framing"
		}
		if len(acc.expectedTests) > 0 && summary.Total < len(acc.expectedTests) {
			return execution.OutcomeFailed, execution.StatusFailed, "grader error: not all expected grader tests executed"
		}
		return execution.OutcomeSucceeded, execution.StatusPassed, ""
	}
	if summary.Failed > 0 || acc.packageFailed {
		return execution.OutcomeFailed, execution.StatusFailed, ""
	}
	if summary.Total == 0 {
		return execution.OutcomeFailed, execution.StatusRuntimeError, ""
	}
	return execution.OutcomeFailed, execution.StatusFailed, ""
}

type graderPackageMeta struct {
	pkgName     string
	hasTestMain bool
	testNames   []string
}

// inspectGraderTestPackages parses trusted grader *_test.go files using go/parser,
// grouped by workspace-relative package directory ("." or "sub/pkg").
func inspectGraderTestPackages(testFiles []execution.SourceFile) map[string]*graderPackageMeta {
	byDir := make(map[string]*graderPackageMeta)
	fset := token.NewFileSet()
	for _, tf := range testFiles {
		if !strings.HasSuffix(tf.Path, "_test.go") {
			continue
		}
		if hasBuildConstraint(tf.Content) {
			continue
		}
		parsed, err := parser.ParseFile(fset, tf.Path, tf.Content, 0)
		if err != nil {
			continue
		}
		dir := filepath.ToSlash(filepath.Dir(tf.Path))
		if dir == "" {
			dir = "."
		}
		meta, ok := byDir[dir]
		if !ok {
			meta = &graderPackageMeta{pkgName: parsed.Name.Name}
			byDir[dir] = meta
		}
		for _, decl := range parsed.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil || fn.Name == nil {
				continue
			}
			if fn.Name.Name == "TestMain" {
				meta.hasTestMain = true
				continue
			}
			if isGoTestFunc(fn) {
				meta.testNames = append(meta.testNames, fn.Name.Name)
			}
		}
	}
	return byDir
}

func hasBuildConstraint(src string) bool {
	for _, line := range strings.Split(src, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "package ") {
			return false
		}
		if strings.HasPrefix(trimmed, "//go:build ") || strings.HasPrefix(trimmed, "// +build ") {
			return true
		}
	}
	return false
}

func isGoTestFunc(fn *ast.FuncDecl) bool {
	name := fn.Name.Name
	if !strings.HasPrefix(name, "Test") || name == "TestMain" {
		return false
	}
	if len(name) > 4 {
		r, _ := utf8.DecodeRuneInString(name[4:])
		if unicode.IsLower(r) {
			return false
		}
	}
	if fn.Type == nil || fn.Type.Params == nil || len(fn.Type.Params.List) != 1 {
		return false
	}
	param := fn.Type.Params.List[0]
	if len(param.Names) > 1 {
		return false
	}
	star, ok := param.Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	sel, ok := star.X.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	return sel.Sel != nil && sel.Sel.Name == "T"
}

func renderGoHarnessTestSource(pkgName, pkgKey, nonce string) string {
	return fmt.Sprintf(`package %s

import (
	"encoding/json"
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	code := m.Run()
	type stackAtlasVerdict struct {
		Nonce     string `+"`json:\"nonce\"`"+`
		Pkg       string `+"`json:\"pkg\"`"+`
		Completed bool   `+"`json:\"completed\"`"+`
		ExitCode  int    `+"`json:\"exit_code\"`"+`
	}
	if f := os.NewFile(3, "stackatlas-verdict"); f != nil {
		payload, _ := json.Marshal(stackAtlasVerdict{
			Nonce:     %q,
			Pkg:       %q,
			Completed: true,
			ExitCode:  code,
		})
		_, _ = f.Write(append(payload, '\n'))
		_ = f.Close()
	}
	os.Exit(code)
}
`, pkgName, nonce, pkgKey)
}
