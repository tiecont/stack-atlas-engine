package sqlsandbox

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"time"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/platform/observability"
	"stack-atlas-engine/internal/runner/isolation"
)

// RunnerName identifies the SQLite SQL sandbox runner in normalized results.
const RunnerName = "sqlsandbox"

const minSQLiteASMB = 512

// Option configures a sqlsandbox Runner.
type Option func(*Runner)

// WithSQLiteBinary overrides the sqlite3 binary path (defaults to "sqlite3").
func WithSQLiteBinary(path string) Option {
	return func(r *Runner) {
		if path != "" {
			r.sqliteBinary = path
		}
	}
}

// WithTempDirRoot overrides the parent directory used for ephemeral per-job workspaces.
func WithTempDirRoot(dir string) Option {
	return func(r *Runner) {
		r.tempDirRoot = dir
	}
}

// WithCgroupRoot enables optional per-job cgroups v2 sub-cgroup enforcement.
func WithCgroupRoot(dir string) Option {
	return func(r *Runner) {
		r.cgroupRoot = dir
	}
}

// WithAllowHostProcessFallback permits non-namespaced process-group fallback
// only when the host kernel blocks unprivileged user namespaces.
func WithAllowHostProcessFallback(allow bool) Option {
	return func(r *Runner) {
		r.allowHostProcessFallback = allow
	}
}

// WithMetrics attaches an observability Metrics collector.
func WithMetrics(metrics *observability.Metrics) Option {
	return func(r *Runner) {
		r.metrics = metrics
	}
}

// WithLogger attaches a structured logger.
func WithLogger(logger *slog.Logger) Option {
	return func(r *Runner) {
		r.logger = logger
	}
}

// Runner executes SQL exercises inside an ephemeral isolated SQLite database
// (trusted grader schema.sql/seed.sql -> dot-command-checked learner solution.sql ->
// grader assertions.json / tests.sql) under hardened Linux namespace, mount,
// seccomp, and rlimit isolation with `sqlite3 -safe -bail -batch -noinit -nofollow`.
type Runner struct {
	sqliteBinary             string
	tempDirRoot              string
	cgroupRoot               string
	allowHostProcessFallback bool
	metrics                  *observability.Metrics
	logger                   *slog.Logger

	probeOnce   sync.Once
	nsSupported bool
	nsProbeErr  error
	warnOnce    sync.Once
}

// New constructs a hardened SQL sandbox runner.
func New(opts ...Option) *Runner {
	r := &Runner{sqliteBinary: "sqlite3"}
	for _, opt := range opts {
		if opt != nil {
			opt(r)
		}
	}
	return r
}

func (r *Runner) checkNamespaces() (bool, error) {
	r.probeOnce.Do(func() {
		r.nsSupported, r.nsProbeErr = isolation.ProbeNamespaceSupport()
	})
	return r.nsSupported, r.nsProbeErr
}

// Ready verifies that sqlite3, namespace isolation, and optional cgroups are ready.
func (r *Runner) Ready(_ context.Context) error {
	if _, err := exec.LookPath(r.sqliteBinary); err != nil {
		return fmt.Errorf("sqlite3 binary %q unavailable: %w", r.sqliteBinary, err)
	}
	useNS, probeErr := r.checkNamespaces()
	if !useNS && !r.allowHostProcessFallback {
		return fmt.Errorf("sandbox namespace isolation unavailable: %w", probeErr)
	}
	return isolation.CheckCgroupRoot(r.cgroupRoot)
}

type sqlAssertion struct {
	Name             string           `json:"name"`
	Query            string           `json:"query,omitempty"`
	ExpectedRows     []map[string]any `json:"-"`
	HasExpectedRows  bool             `json:"-"`
	ExpectedRowCount *int             `json:"expected_row_count,omitempty"`
	ExpectedColumns  []string         `json:"expected_columns,omitempty"`
	ExpectedScalar   any              `json:"expected_scalar,omitempty"`
	HasScalar        bool             `json:"-"`
	Ordered          *bool            `json:"ordered,omitempty"`
}

func (a *sqlAssertion) UnmarshalJSON(data []byte) error {
	type alias struct {
		Name             string          `json:"name"`
		Query            string          `json:"query,omitempty"`
		ExpectedRowsRaw  json.RawMessage `json:"expected_rows,omitempty"`
		ExpectedRowCount *int            `json:"expected_row_count,omitempty"`
		ExpectedColumns  []string        `json:"expected_columns,omitempty"`
		ExpectedScalar   any             `json:"expected_scalar,omitempty"`
		Ordered          *bool           `json:"ordered,omitempty"`
	}
	var aux alias
	if err := json.Unmarshal(data, &aux); err != nil {
		return err
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}

	out := sqlAssertion{
		Name:             aux.Name,
		Query:            aux.Query,
		ExpectedRowCount: aux.ExpectedRowCount,
		ExpectedColumns:  aux.ExpectedColumns,
		ExpectedScalar:   aux.ExpectedScalar,
		Ordered:          aux.Ordered,
	}
	_, out.HasScalar = raw["expected_scalar"]

	if rawRows, present := raw["expected_rows"]; present {
		trimmed := bytes.TrimSpace(rawRows)
		if !bytes.Equal(trimmed, []byte("null")) {
			rows, err := decodeExpectedRows(trimmed, aux.ExpectedColumns)
			if err != nil {
				return fmt.Errorf("expected_rows: %w", err)
			}
			out.ExpectedRows = rows
			out.HasExpectedRows = true
		}
	}

	*a = out
	return nil
}

// decodeExpectedRows accepts both canonical object rows `[{"col": val}]` and
// positional tuple rows `[[val1, val2]]` (zipped with expected_columns).
func decodeExpectedRows(raw []byte, expectedCols []string) ([]map[string]any, error) {
	var rawItems []json.RawMessage
	if err := json.Unmarshal(raw, &rawItems); err != nil {
		return nil, err
	}
	rows := make([]map[string]any, 0, len(rawItems))
	for i, item := range rawItems {
		trimmed := bytes.TrimSpace(item)
		if len(trimmed) == 0 {
			return nil, fmt.Errorf("row[%d] is empty", i)
		}
		if trimmed[0] == '{' {
			var obj map[string]any
			if err := json.Unmarshal(trimmed, &obj); err != nil {
				return nil, fmt.Errorf("row[%d]: %w", i, err)
			}
			rows = append(rows, obj)
			continue
		}
		if trimmed[0] == '[' {
			if len(expectedCols) == 0 {
				return nil, fmt.Errorf("row[%d]: positional array row requires expected_columns", i)
			}
			var tuple []any
			if err := json.Unmarshal(trimmed, &tuple); err != nil {
				return nil, fmt.Errorf("row[%d]: %w", i, err)
			}
			if len(tuple) != len(expectedCols) {
				return nil, fmt.Errorf("row[%d]: tuple length %d != expected_columns length %d", i, len(tuple), len(expectedCols))
			}
			obj := make(map[string]any, len(expectedCols))
			for idx, col := range expectedCols {
				obj[col] = tuple[idx]
			}
			rows = append(rows, obj)
			continue
		}
		return nil, fmt.Errorf("row[%d]: expected JSON object or array", i)
	}
	return rows, nil
}

func (a sqlAssertion) hasAnyExpectation() bool {
	return a.HasExpectedRows || a.ExpectedRowCount != nil || len(a.ExpectedColumns) > 0 || a.HasScalar
}

type assertionsDoc struct {
	Assertions []sqlAssertion `json:"assertions"`
}

// Run executes a SQL job against an ephemeral SQLite database inside a fresh sandbox.
func (r *Runner) Run(ctx context.Context, job execution.Job) (execution.Result, error) {
	if err := ctx.Err(); err != nil {
		return execution.Result{}, isolation.TransientPlatformErr(err)
	}
	entryPkg, limits, err := validateJobForSQL(job)
	if err != nil {
		return execution.Result{}, err
	}

	useNamespaces, probeErr := r.checkNamespaces()
	if !useNamespaces {
		if !r.allowHostProcessFallback {
			return execution.Result{}, isolation.PermanentPlatformErr(
				fmt.Errorf("sandbox namespace isolation unavailable and host fallback disabled: %w", probeErr),
			)
		}
		r.warnOnce.Do(func() {
			if r.logger != nil {
				r.logger.Warn("sqlsandbox running without Linux namespaces (host fallback active)", "error", probeErr)
			}
		})
	}

	sqliteBin, err := exec.LookPath(r.sqliteBinary)
	if err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("resolve sqlite3 binary %q: %w", r.sqliteBinary, err))
	}

	// Pre-validate assertions.json contract before spinning up SQLite (graded mode only).
	var parsedAssertions []sqlAssertion
	if !job.IsScratchpad() {
		if rawAssertions, hasJSON := findSingleFile(job.GraderSpec.TestFiles, "assertions.json"); hasJSON {
			var parseErr error
			parsedAssertions, parseErr = parseAssertionsJSON(rawAssertions)
			if parseErr != nil {
				return execution.Result{}, isolation.InvalidContractErr(fmt.Errorf("invalid assertions.json: %w", parseErr))
			}
		}
	}

	solutionSQL, ok := findLearnerSolution(job.SourceFiles, entryPkg)
	if !ok {
		return execution.Result{}, isolation.InvalidContractErr(fmt.Errorf("missing learner SQL source file (expected solution.sql)"))
	}

	// Block all SQLite CLI dot-commands (.print, .mode, .quit, .open, .bail, .shell, etc.)
	// in learner SQL and optional scratchpad stdin BEFORE invoking sqlite3!
	if err := rejectSQLiteDotCommands(solutionSQL); err != nil {
		return r.buildResult(job, execution.OutcomeFailed, execution.StatusCompileError, 1, "", err.Error()+"\n", false, false, 0, execution.TestSummary{})
	}
	if job.IsScratchpad() && job.Stdin != "" {
		if err := rejectSQLiteDotCommands(job.Stdin); err != nil {
			return r.buildResult(job, execution.OutcomeFailed, execution.StatusCompileError, 1, "", err.Error()+"\n", false, false, 0, execution.TestSummary{})
		}
	}

	setupStart := time.Now()
	// Materialize ONLY learner SourceFiles into ws.WorkDir (never write grader
	// schema.sql / seed.sql / assertions.json / tests.sql into learner workspace!).
	ws, err := isolation.MaterializeWorkspace(r.tempDirRoot, job.SourceFiles, nil)
	if err != nil {
		if _, ok := execution.FailureClassOf(err); ok {
			return execution.Result{}, err
		}
		return execution.Result{}, isolation.PermanentPlatformErr(err)
	}
	defer func() {
		if cleanErr := ws.Cleanup(); cleanErr != nil {
			r.metrics.IncCleanupFailures()
			if r.logger != nil {
				r.logger.Error("sqlsandbox workspace cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
			}
		}
	}()

	onCleanupErr := func(cleanErr error) {
		r.metrics.IncCleanupFailures()
		if r.logger != nil {
			r.logger.Error("sqlsandbox cgroup cleanup failed", "execution_id", job.ExecutionID, "error", cleanErr)
		}
	}

	dbPath := filepath.Join(ws.TmpDir, "exercise.db")
	// sqlite3 -safe intentionally disables creating new database files; pre-create
	// the empty per-job database file inside the isolated tmp directory so sqlite3
	// can open only this exact path without ever creating arbitrary files.
	if err := os.WriteFile(dbPath, nil, 0o600); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("initialize ephemeral sqlite database: %w", err))
	}
	cpuCount := (limits.CPUMillicores + 999) / 1000
	if cpuCount < 1 {
		cpuCount = 1
	}
	rlimits := isolation.ComputeRLimits(limits, cpuCount, minSQLiteASMB)
	env := isolation.SanitizedBaseEnv(sqliteBin, ws.HomeDir, ws.TmpDir)
	deadline := time.Now().Add(time.Duration(limits.TimeoutMS) * time.Millisecond)

	r.metrics.ObserveSandboxStartup(time.Since(setupStart))
	execStart := time.Now()

	runSQL := func(sqlText string, jsonMode bool) (isolation.ExecuteResult, error) {
		rem := time.Until(deadline)
		if rem <= 0 {
			return isolation.ExecuteResult{ExitCode: -1, TimedOut: true, Signaled: true, SignalName: "SIGKILL"}, nil
		}
		args := []string{"-safe", "-bail", "-batch", "-init", "/dev/null", "-nofollow"}
		if jsonMode {
			args = append(args, "-json")
		} else {
			args = append(args, "-separator", "|")
		}
		args = append(args, dbPath)
		return isolation.Execute(ctx, isolation.ExecuteRequest{
			Binary:         sqliteBin,
			Args:           args,
			WorkDir:        ws.WorkDir,
			SessionDir:     ws.SessionDir,
			BaseTempDir:    r.tempDirRoot,
			Env:            env,
			Stdin:          []byte(sqlText + "\n"),
			Limits:         limits,
			RLimits:        rlimits,
			Timeout:        rem,
			UseNamespaces:  useNamespaces,
			ROBindPaths:    []string{ws.WorkDir},
			CgroupRoot:     r.cgroupRoot,
			OnCleanupError: onCleanupErr,
		})
	}

	// Step 1: Run trusted grader schema.sql and seed.sql ONLY from GraderSpec.TestFiles
	// (NEVER fall back to learner SourceFiles!).
	if schemaSQL, hasSchema := findSingleFile(job.GraderSpec.TestFiles, "schema.sql"); hasSchema && strings.TrimSpace(schemaSQL) != "" {
		res, err := runSQL(schemaSQL, false)
		if err != nil {
			return execution.Result{}, err
		}
		if res.TimedOut {
			return r.buildResult(job, execution.OutcomeFailed, execution.StatusTimeout, res.ExitCode, res.Stdout, res.Stderr, res.StdoutTruncated, res.StderrTruncated, time.Since(execStart), execution.TestSummary{})
		}
		if res.ExitCode != 0 {
			return r.buildResult(job, execution.OutcomeFailed, classifySQLFailure(res), res.ExitCode, res.Stdout, res.Stderr, res.StdoutTruncated, res.StderrTruncated, time.Since(execStart), execution.TestSummary{})
		}
	}
	if seedSQL, hasSeed := findSingleFile(job.GraderSpec.TestFiles, "seed.sql"); hasSeed && strings.TrimSpace(seedSQL) != "" {
		res, err := runSQL(seedSQL, false)
		if err != nil {
			return execution.Result{}, err
		}
		if res.TimedOut {
			return r.buildResult(job, execution.OutcomeFailed, execution.StatusTimeout, res.ExitCode, res.Stdout, res.Stderr, res.StdoutTruncated, res.StderrTruncated, time.Since(execStart), execution.TestSummary{})
		}
		if res.ExitCode != 0 {
			return r.buildResult(job, execution.OutcomeFailed, classifySQLFailure(res), res.ExitCode, res.Stdout, res.Stderr, res.StdoutTruncated, res.StderrTruncated, time.Since(execStart), execution.TestSummary{})
		}
	}

	// Step 2: Execute learner query (solution.sql).
	if job.IsScratchpad() {
		stdoutBuf := isolation.NewBoundedUTF8Buffer(limits.MaxOutputBytes)
		stderrBuf := isolation.NewBoundedUTF8Buffer(limits.MaxOutputBytes)

		runScratchpadStep := func(sqlText string) (execution.Result, bool, error) {
			if strings.TrimSpace(sqlText) == "" {
				return execution.Result{}, false, nil
			}
			stepRes, stepErr := runSQL(sqlText, true)
			if stepErr != nil {
				return execution.Result{}, true, stepErr
			}
			if stepRes.Stdout != "" {
				stdoutBuf.WriteString(stepRes.Stdout)
			}
			if stepRes.StdoutTruncated {
				stdoutBuf.MarkTruncated()
			}
			if stepRes.Stderr != "" {
				stderrBuf.WriteString(stepRes.Stderr)
			}
			if stepRes.StderrTruncated {
				stderrBuf.MarkTruncated()
			}
			if stepRes.TimedOut {
				outText, outTrunc := stdoutBuf.Result()
				errText, errTrunc := stderrBuf.Result()
				finalRes, buildErr := r.buildResult(job, execution.OutcomeFailed, execution.StatusTimeout, stepRes.ExitCode, outText, errText, outTrunc, errTrunc, time.Since(execStart), execution.TestSummary{})
				return finalRes, true, buildErr
			}
			if stepRes.ExitCode != 0 {
				outText, outTrunc := stdoutBuf.Result()
				errText, errTrunc := stderrBuf.Result()
				finalRes, buildErr := r.buildResult(job, execution.OutcomeFailed, classifySQLFailure(stepRes), stepRes.ExitCode, outText, errText, outTrunc, errTrunc, time.Since(execStart), execution.TestSummary{})
				return finalRes, true, buildErr
			}
			return execution.Result{}, false, nil
		}

		if res, done, stepErr := runScratchpadStep(solutionSQL); done {
			return res, stepErr
		}
		if res, done, stepErr := runScratchpadStep(job.Stdin); done {
			return res, stepErr
		}

		outText, outTrunc := stdoutBuf.Result()
		errText, errTrunc := stderrBuf.Result()
		return r.buildResult(job, execution.OutcomeSucceeded, execution.StatusPassed, 0, outText, errText, outTrunc, errTrunc, time.Since(execStart), execution.TestSummary{})
	}

	solRes, err := runSQL(solutionSQL, true)
	if err != nil {
		return execution.Result{}, err
	}
	if solRes.TimedOut {
		return r.buildResult(job, execution.OutcomeFailed, execution.StatusTimeout, solRes.ExitCode, solRes.Stdout, solRes.Stderr, solRes.StdoutTruncated, solRes.StderrTruncated, time.Since(execStart), execution.TestSummary{})
	}
	if solRes.ExitCode != 0 {
		return r.buildResult(job, execution.OutcomeFailed, classifySQLFailure(solRes), solRes.ExitCode, solRes.Stdout, solRes.Stderr, solRes.StdoutTruncated, solRes.StderrTruncated, time.Since(execStart), execution.TestSummary{})
	}

	learnerRows, learnerCols, parseJSONErr := parseSQLiteJSONResult(solRes.Stdout)
	if parseJSONErr != nil {
		stderr := solRes.Stderr
		if stderr != "" && !strings.HasSuffix(stderr, "\n") {
			stderr += "\n"
		}
		stderr += fmt.Sprintf("invalid SQL query JSON output: %v\n", parseJSONErr)
		return r.buildResult(job, execution.OutcomeFailed, execution.StatusRuntimeError, 1, solRes.Stdout, stderr, solRes.StdoutTruncated, solRes.StderrTruncated, time.Since(execStart), execution.TestSummary{})
	}

	// Step 3: Evaluate grader assertions (assertions.json and/or tests.sql).
	stdoutBuf := isolation.NewBoundedUTF8Buffer(limits.MaxOutputBytes)
	stderrBuf := isolation.NewBoundedUTF8Buffer(limits.MaxOutputBytes)
	if solRes.Stderr != "" {
		stderrBuf.WriteString(solRes.Stderr)
	}

	var summary execution.TestSummary

	for i, a := range parsedAssertions {
		name := a.Name
		if strings.TrimSpace(name) == "" {
			name = fmt.Sprintf("assertion_%d", i+1)
		}
		summary.Total++
		rows := learnerRows
		cols := learnerCols
		if strings.TrimSpace(a.Query) != "" {
			qRes, qErr := runSQL(a.Query, true)
			if qErr != nil {
				return execution.Result{}, qErr
			}
			if qRes.TimedOut {
				return r.buildResult(job, execution.OutcomeFailed, execution.StatusTimeout, -1, qRes.Stdout, qRes.Stderr, qRes.StdoutTruncated, qRes.StderrTruncated, time.Since(execStart), summary)
			}
			if qRes.ExitCode != 0 {
				summary.Failed++
				stdoutBuf.WriteString(fmt.Sprintf("FAIL: %s (query error)\n", name))
				stderrBuf.WriteString(qRes.Stderr)
				continue
			}
			var qParseErr error
			rows, cols, qParseErr = parseSQLiteJSONResult(qRes.Stdout)
			if qParseErr != nil {
				summary.Failed++
				stdoutBuf.WriteString(fmt.Sprintf("FAIL: %s (invalid query JSON output: %v)\n", name, qParseErr))
				continue
			}
		}

		if failMsg := evaluateSQLAssertion(a, rows, cols); failMsg != "" {
			summary.Failed++
			stdoutBuf.WriteString(fmt.Sprintf("FAIL: %s (%s)\n", name, failMsg))
		} else {
			summary.Passed++
			stdoutBuf.WriteString(fmt.Sprintf("PASS: %s\n", name))
		}
	}

	testSQLFiles := findGraderTestSQLFiles(job.GraderSpec.TestFiles)
	for _, tf := range testSQLFiles {
		tRes, tErr := runSQL(tf.Content, false)
		if tErr != nil {
			return execution.Result{}, tErr
		}
		if tRes.TimedOut {
			return r.buildResult(job, execution.OutcomeFailed, execution.StatusTimeout, -1, tRes.Stdout, tRes.Stderr, tRes.StdoutTruncated, tRes.StderrTruncated, time.Since(execStart), summary)
		}
		if tRes.Stdout != "" {
			stdoutBuf.WriteString(tRes.Stdout)
		}
		if tRes.Stderr != "" {
			stderrBuf.WriteString(tRes.Stderr)
		}
		scriptSummary := parseSQLTestScriptOutput(tRes.Stdout, tRes.ExitCode)
		summary.Total += scriptSummary.Total
		summary.Passed += scriptSummary.Passed
		summary.Failed += scriptSummary.Failed
	}

	stdoutText, stdoutTrunc := stdoutBuf.Result()
	stderrText, stderrTrunc := stderrBuf.Result()

	if summary.Total == 0 {
		if stderrText != "" && !strings.HasSuffix(stderrText, "\n") {
			stderrText += "\n"
		}
		stderrText += "grader error: 0 SQL assertions executed\n"
		return r.buildResult(job, execution.OutcomeFailed, execution.StatusFailed, 1, stdoutText, stderrText, stdoutTrunc, stderrTrunc, time.Since(execStart), summary)
	}
	if summary.Failed > 0 || summary.Passed < summary.Total {
		return r.buildResult(job, execution.OutcomeFailed, execution.StatusFailed, 1, stdoutText, stderrText, stdoutTrunc, stderrTrunc, time.Since(execStart), summary)
	}
	return r.buildResult(job, execution.OutcomeSucceeded, execution.StatusPassed, 0, stdoutText, stderrText, stdoutTrunc, stderrTrunc, time.Since(execStart), summary)
}

func (r *Runner) buildResult(
	job execution.Job,
	outcome execution.Outcome,
	status execution.Status,
	exitCode int,
	stdoutText string,
	stderrText string,
	stdoutTrunc bool,
	stderrTrunc bool,
	elapsed time.Duration,
	summary execution.TestSummary,
) (execution.Result, error) {
	durationMS := elapsed.Milliseconds()
	if durationMS < 0 {
		durationMS = 0
	}
	res := execution.Result{
		ExecutionID:     job.ExecutionID,
		SubmissionID:    job.SubmissionID,
		Runner:          RunnerName,
		Runtime:         job.Runtime,
		Outcome:         outcome,
		Status:          status,
		ExitCode:        exitCode,
		Stdout:          stdoutText,
		Stderr:          stderrText,
		StdoutTruncated: stdoutTrunc,
		StderrTruncated: stderrTrunc,
		DurationMS:      durationMS,
		TestSummary:     summary,
	}
	if err := res.Validate(); err != nil {
		return execution.Result{}, isolation.PermanentPlatformErr(fmt.Errorf("invalid sqlsandbox result: %w", err))
	}
	return res, nil
}

func validateJobForSQL(job execution.Job) (string, execution.Limits, error) {
	if err := job.Validate(); err != nil {
		return "", execution.Limits{}, isolation.InvalidContractErr(err)
	}
	if job.Runtime != execution.RuntimeSQL {
		return "", execution.Limits{}, isolation.InvalidContractErr(fmt.Errorf("unsupported runtime %q for sqlsandbox", job.Runtime))
	}
	if job.GraderSpec.Mode != "" && job.GraderSpec.Mode != execution.GraderModeSQLAssert {
		return "", execution.Limits{}, isolation.InvalidContractErr(fmt.Errorf("unsupported grader mode %q for sqlsandbox", job.GraderSpec.Mode))
	}
	if err := isolation.ValidateJobFiles(job.SourceFiles, job.GraderSpec.TestFiles); err != nil {
		return "", execution.Limits{}, err
	}
	entryPkg := job.GraderSpec.EntryPackage
	if entryPkg == "" {
		entryPkg = "."
	}
	if err := isolation.ValidateEntryPackage(entryPkg); err != nil {
		return "", execution.Limits{}, isolation.InvalidContractErr(err)
	}
	return entryPkg, isolation.NormalizeLimits(job.Limits), nil
}

// rejectSQLiteDotCommands rejects any line beginning with '.' (after trimming
// leading horizontal whitespace) so learner SQL cannot execute SQLite CLI
// dot-commands such as .print, .mode, .quit, .exit, .open, .bail, or .shell.
func rejectSQLiteDotCommands(sqlText string) error {
	for idx, rawLine := range strings.Split(sqlText, "\n") {
		trimmed := strings.TrimLeft(rawLine, " \t\r")
		if strings.HasPrefix(trimmed, ".") {
			return fmt.Errorf("line %d: SQLite CLI dot-commands are forbidden in learner SQL", idx+1)
		}
	}
	return nil
}

// parseSQLiteJSONResult strictly decodes SQLite `-json` output into normalized
// non-nil row maps and preserves the exact ordered column list from the first row.
func parseSQLiteJSONResult(stdout string) ([]map[string]any, []string, error) {
	trimmed := strings.TrimSpace(stdout)
	if trimmed == "" {
		return []map[string]any{}, nil, nil
	}
	var rows []map[string]any
	if err := json.Unmarshal([]byte(trimmed), &rows); err != nil {
		return nil, nil, err
	}
	if rows == nil {
		rows = []map[string]any{}
	}
	cols := extractOrderedFirstRowColumns([]byte(trimmed))
	return rows, cols, nil
}

func extractOrderedFirstRowColumns(raw []byte) []string {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil
	}
	if d, ok := tok.(json.Delim); !ok || d != '[' {
		return nil
	}
	if !dec.More() {
		return nil
	}
	tok, err = dec.Token()
	if err != nil {
		return nil
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil
	}
	var cols []string
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return cols
		}
		if key, ok := keyTok.(string); ok {
			cols = append(cols, key)
		}
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return cols
		}
	}
	return cols
}

func findSingleFile(files []execution.SourceFile, baseName string) (string, bool) {
	for _, f := range files {
		if filepath.Base(f.Path) == baseName {
			return f.Content, true
		}
	}
	return "", false
}

func findLearnerSolution(sourceFiles []execution.SourceFile, entryPkg string) (string, bool) {
	if strings.HasSuffix(strings.ToLower(entryPkg), ".sql") {
		for _, f := range sourceFiles {
			if f.Path == entryPkg {
				return f.Content, true
			}
		}
	}
	if content, ok := findSingleFile(sourceFiles, "solution.sql"); ok {
		return content, true
	}
	for _, f := range sourceFiles {
		base := filepath.Base(f.Path)
		if strings.HasSuffix(strings.ToLower(base), ".sql") && base != "schema.sql" && base != "seed.sql" {
			return f.Content, true
		}
	}
	return "", false
}

func findGraderTestSQLFiles(testFiles []execution.SourceFile) []execution.SourceFile {
	var out []execution.SourceFile
	for _, f := range testFiles {
		base := filepath.Base(f.Path)
		if strings.HasSuffix(strings.ToLower(base), ".sql") && base != "schema.sql" && base != "seed.sql" {
			out = append(out, f)
		}
	}
	return out
}

func parseAssertionsJSON(raw string) ([]sqlAssertion, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("empty assertions.json")
	}

	var list []sqlAssertion
	if strings.HasPrefix(trimmed, "[") {
		if err := json.Unmarshal([]byte(trimmed), &list); err != nil {
			return nil, err
		}
	} else {
		var probe map[string]json.RawMessage
		if err := json.Unmarshal([]byte(trimmed), &probe); err != nil {
			return nil, err
		}
		if _, hasWrapped := probe["assertions"]; hasWrapped {
			var doc assertionsDoc
			if err := json.Unmarshal([]byte(trimmed), &doc); err != nil {
				return nil, err
			}
			list = doc.Assertions
		} else {
			// Support single top-level assertion object (e.g. {"expected_columns": [...], "expected_rows": [...]}).
			var single sqlAssertion
			if err := json.Unmarshal([]byte(trimmed), &single); err != nil {
				return nil, err
			}
			if single.hasAnyExpectation() {
				list = []sqlAssertion{single}
			}
		}
	}

	if len(list) == 0 {
		return nil, fmt.Errorf("assertions.json must contain at least one assertion")
	}
	for i, a := range list {
		if !a.hasAnyExpectation() {
			return nil, fmt.Errorf("assertions[%d]: must define at least one expectation field", i)
		}
	}
	return list, nil
}

func evaluateSQLAssertion(a sqlAssertion, rows []map[string]any, cols []string) string {
	if rows == nil {
		rows = []map[string]any{}
	}
	if a.ExpectedRowCount != nil && len(rows) != *a.ExpectedRowCount {
		return fmt.Sprintf("row count = %d, want %d", len(rows), *a.ExpectedRowCount)
	}
	if len(a.ExpectedColumns) > 0 {
		if len(rows) == 0 {
			// When expected_rows is explicitly empty (`[]`), SQLite `-json` emits no column headers.
			if !a.HasExpectedRows || len(a.ExpectedRows) > 0 {
				return "no rows returned to verify expected_columns"
			}
		} else {
			gotCols := cols
			if len(gotCols) == 0 {
				for k := range rows[0] {
					gotCols = append(gotCols, k)
				}
				sort.Strings(gotCols)
			}
			if len(gotCols) != len(a.ExpectedColumns) {
				return fmt.Sprintf("columns = %v, want exact columns %v", gotCols, a.ExpectedColumns)
			}
			ordered := true
			if a.Ordered != nil {
				ordered = *a.Ordered
			}
			if ordered && len(cols) > 0 {
				if !reflect.DeepEqual(gotCols, a.ExpectedColumns) {
					return fmt.Sprintf("column order/names = %v, want %v", gotCols, a.ExpectedColumns)
				}
			} else {
				gotSet := append([]string(nil), gotCols...)
				wantSet := append([]string(nil), a.ExpectedColumns...)
				sort.Strings(gotSet)
				sort.Strings(wantSet)
				if !reflect.DeepEqual(gotSet, wantSet) {
					return fmt.Sprintf("column set = %v, want %v", gotSet, wantSet)
				}
			}
		}
	}
	if a.HasScalar {
		if len(rows) != 1 || len(rows[0]) != 1 {
			return fmt.Sprintf("expected single scalar row/column, got %d rows", len(rows))
		}
		for _, got := range rows[0] {
			if !reflect.DeepEqual(got, a.ExpectedScalar) {
				return fmt.Sprintf("scalar = %v, want %v", got, a.ExpectedScalar)
			}
		}
	}
	if a.HasExpectedRows {
		wantRows := a.ExpectedRows
		if wantRows == nil {
			wantRows = []map[string]any{}
		}
		ordered := true
		if a.Ordered != nil {
			ordered = *a.Ordered
		}
		if ordered {
			if !reflect.DeepEqual(rows, wantRows) {
				return fmt.Sprintf("rows mismatch: got %v, want %v", rows, wantRows)
			}
		} else {
			gotSorted := canonicalSortRows(rows)
			wantSorted := canonicalSortRows(wantRows)
			if !reflect.DeepEqual(gotSorted, wantSorted) {
				return fmt.Sprintf("unordered rows mismatch: got %v, want %v", rows, wantRows)
			}
		}
	}
	return ""
}

func canonicalSortRows(rows []map[string]any) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		b, _ := json.Marshal(r)
		out = append(out, string(b))
	}
	sort.Strings(out)
	return out
}

// parseSQLTestScriptOutput counts explicit PASS/FAIL markers from tests.sql.
// Zero emitted markers with exitCode == 0 returns Total=0 (fails closed; never
// synthesizes Passed=1 for empty or assertion-free SQL scripts).
func parseSQLTestScriptOutput(stdout string, exitCode int) execution.TestSummary {
	var summary execution.TestSummary
	for _, rawLine := range strings.Split(stdout, "\n") {
		line := strings.TrimSpace(rawLine)
		if line == "" {
			continue
		}
		switch {
		case strings.HasPrefix(line, "PASS:") || strings.HasPrefix(line, "PASS|") || strings.HasSuffix(line, "|PASS") || line == "PASS":
			summary.Total++
			summary.Passed++
		case strings.HasPrefix(line, "FAIL:") || strings.HasPrefix(line, "FAIL|") || strings.HasSuffix(line, "|FAIL") || line == "FAIL":
			summary.Total++
			summary.Failed++
		}
	}
	if exitCode != 0 && summary.Failed == 0 {
		summary.Total++
		summary.Failed++
	}
	return summary
}

func classifySQLFailure(res isolation.ExecuteResult) execution.Status {
	if res.TimedOut {
		return execution.StatusTimeout
	}
	if res.Signaled {
		return execution.StatusRuntimeError
	}
	lower := strings.ToLower(res.Stderr)
	if strings.Contains(lower, "syntax error") || strings.Contains(lower, "parse error") {
		return execution.StatusCompileError
	}
	return execution.StatusRuntimeError
}
