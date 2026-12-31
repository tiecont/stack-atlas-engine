package sqlsandbox

import (
	"context"
	"os/exec"
	"strings"
	"testing"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/runner/isolation"
)

var _ execution.Runner = (*Runner)(nil)

func TestSQLSandboxEndToEndAndExploitRegressions(t *testing.T) {
	if _, err := exec.LookPath("sqlite3"); err != nil {
		t.Skip("sqlite3 not installed")
	}
	nsOK, _ := isolation.ProbeNamespaceSupport()
	r := New(WithTempDirRoot(t.TempDir()), WithAllowHostProcessFallback(!nsOK))

	limits := execution.Limits{TimeoutMS: 5000, MemoryMB: 256, CPUMillicores: 500, PIDsLimit: 32, MaxOutputBytes: 16384}

	t.Run("canonical assertions.json object rows passing", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "sql-exec-1",
			SubmissionID: "sql-sub-1",
			Runtime:      execution.RuntimeSQL,
			SourceFiles: []execution.SourceFile{
				{Path: "solution.sql", Content: "SELECT name, score FROM learners WHERE score >= 90 ORDER BY score DESC;"},
			},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeSQLAssert,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{
					{Path: "schema.sql", Content: "CREATE TABLE learners (id INTEGER PRIMARY KEY, name TEXT NOT NULL, score INTEGER NOT NULL);"},
					{Path: "seed.sql", Content: "INSERT INTO learners (name, score) VALUES ('Alice', 95), ('Bob', 72), ('Cara', 91);"},
					{Path: "assertions.json", Content: `{
						"assertions": [
							{
								"name": "returns top scorers in order",
								"expected_row_count": 2,
								"expected_columns": ["name", "score"],
								"expected_rows": [
									{"name": "Alice", "score": 95},
									{"name": "Cara", "score": 91}
								]
							},
							{
								"name": "database table intact",
								"query": "SELECT COUNT(*) AS cnt FROM learners;",
								"expected_scalar": 3
							}
						]
					}`},
				},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusPassed || res.TestSummary != (execution.TestSummary{Total: 2, Passed: 2, Failed: 0}) {
			t.Fatalf("got status=%q summary=%+v stdout=%q stderr=%q", res.Status, res.TestSummary, res.Stdout, res.Stderr)
		}
	})

	t.Run("P0-05 compat: top-level positional expected_rows format works", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "sql-compat-1",
			SubmissionID: "sql-compat-1",
			Runtime:      execution.RuntimeSQL,
			SourceFiles:  []execution.SourceFile{{Path: "solution.sql", Content: "SELECT region, account_name, revenue FROM accounts ORDER BY region ASC, revenue DESC;"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeSQLAssert,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{
					{Path: "schema.sql", Content: "CREATE TABLE accounts (id INTEGER PRIMARY KEY, region TEXT, account_name TEXT, revenue INTEGER); INSERT INTO accounts VALUES (1,'APAC','Atlas',900),(2,'APAC','Boreal',1200);"},
					{Path: "assertions.json", Content: `{"expected_columns":["region","account_name","revenue"],"expected_rows":[["APAC","Boreal",1200],["APAC","Atlas",900]]}`},
				},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusPassed || res.TestSummary != (execution.TestSummary{Total: 1, Passed: 1, Failed: 0}) {
			t.Fatalf("got status=%q summary=%+v stdout=%q stderr=%q", res.Status, res.TestSummary, res.Stdout, res.Stderr)
		}
	})

	t.Run("P1-06: expected_rows empty array matches 0 returned rows and exact column mismatch fails", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "sql-empty-rows",
			SubmissionID: "sql-empty-rows",
			Runtime:      execution.RuntimeSQL,
			SourceFiles:  []execution.SourceFile{{Path: "solution.sql", Content: "SELECT id FROM t WHERE 1 = 0;"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeSQLAssert,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{
					{Path: "schema.sql", Content: "CREATE TABLE t (id INTEGER);"},
					{Path: "assertions.json", Content: `{"assertions":[{"name":"empty result","expected_columns":["id"],"expected_rows":[]}]}`},
				},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusPassed {
			t.Fatalf("expected_rows=[] got status=%q stdout=%q stderr=%q", res.Status, res.Stdout, res.Stderr)
		}

		// Extra column in result must fail expected_columns exact check!
		resExtra, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "sql-extra-col",
			SubmissionID: "sql-extra-col",
			Runtime:      execution.RuntimeSQL,
			SourceFiles:  []execution.SourceFile{{Path: "solution.sql", Content: "SELECT 1 AS a, 2 AS b;"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeSQLAssert,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{
					{Path: "assertions.json", Content: `{"assertions":[{"name":"only a","expected_columns":["a"]}]}`},
				},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run(extra col) error = %v", err)
		}
		if resExtra.Status != execution.StatusFailed {
			t.Fatalf("extra column got status=%q, want FAILED", resExtra.Status)
		}
	})

	t.Run("EXPLOIT P0-06: .print dot-command spoofing blocked", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "sql-exploit-dotprint",
			SubmissionID: "sql-exploit-dotprint",
			Runtime:      execution.RuntimeSQL,
			SourceFiles: []execution.SourceFile{
				{Path: "solution.sql", Content: `  .print [{"cohort_month":"2026-01","active_users":1}]`},
			},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeSQLAssert,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{
					{Path: "assertions.json", Content: `{"assertions":[{"name":"cohort","expected_columns":["cohort_month","active_users"],"expected_rows":[{"cohort_month":"2026-01","active_users":1}]}]}`},
				},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusCompileError || !strings.Contains(res.Stderr, "dot-commands are forbidden") {
			t.Fatalf(".print spoof got status=%q stderr=%q, want COMPILE_ERROR", res.Status, res.Stderr)
		}
	})

	t.Run("EXPLOIT P0-06: empty tests.sql fails closed with 0 assertions", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "sql-exploit-empty-tests",
			SubmissionID: "sql-exploit-empty-tests",
			Runtime:      execution.RuntimeSQL,
			SourceFiles:  []execution.SourceFile{{Path: "solution.sql", Content: "-- empty"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeSQLAssert,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "tests.sql", Content: "-- no PASS/FAIL assertions"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusFailed || res.TestSummary.Total != 0 {
			t.Fatalf("empty tests.sql got status=%q summary=%+v, want FAILED Total=0", res.Status, res.TestSummary)
		}
	})

	t.Run("EXPLOIT P0-06: learner seed.sql rejected as invalid_contract", func(t *testing.T) {
		_, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "sql-exploit-seed",
			SubmissionID: "sql-exploit-seed",
			Runtime:      execution.RuntimeSQL,
			SourceFiles: []execution.SourceFile{
				{Path: "seed.sql", Content: "INSERT INTO t VALUES (999);"},
				{Path: "solution.sql", Content: "SELECT 1;"},
			},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeSQLAssert,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "tests.sql", Content: "SELECT 'ok', 'PASS';"}},
			},
			Limits: limits,
		})
		if err == nil {
			t.Fatal("expected learner seed.sql to be rejected")
		}
		if class, ok := execution.FailureClassOf(err); !ok || class != execution.FailureInvalidContract {
			t.Fatalf("failure class = (%q, %v), want invalid_contract", class, ok)
		}
	})

	t.Run("empty assertions.json rejected as invalid_contract", func(t *testing.T) {
		_, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "sql-bad-assertions",
			SubmissionID: "sql-bad-assertions",
			Runtime:      execution.RuntimeSQL,
			SourceFiles:  []execution.SourceFile{{Path: "solution.sql", Content: "SELECT 1;"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeSQLAssert,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "assertions.json", Content: `{"assertions": []}`}},
			},
			Limits: limits,
		})
		if err == nil {
			t.Fatal("expected empty assertions.json to fail as invalid_contract")
		}
		if class, ok := execution.FailureClassOf(err); !ok || class != execution.FailureInvalidContract {
			t.Fatalf("failure class = (%q, %v), want invalid_contract", class, ok)
		}
	})
}

func TestSQLSandboxScratchpadModeAndStdin(t *testing.T) {
	if _, err := exec.LookPath("sqlite3"); err != nil {
		t.Skip("sqlite3 not installed")
	}
	nsOK, _ := isolation.ProbeNamespaceSupport()
	r := New(WithTempDirRoot(t.TempDir()), WithAllowHostProcessFallback(!nsOK))
	limits := execution.Limits{TimeoutMS: 5000, MemoryMB: 256, CPUMillicores: 500, PIDsLimit: 32, MaxOutputBytes: 16384}

	t.Run("standalone scratchpad with empty test_files and JSON output", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "sql-sp-1",
			SubmissionID:  "sql-sp-sub-1",
			Runtime:       execution.RuntimeSQL,
			ExecutionMode: execution.ExecutionModeScratchpad,
			SourceFiles: []execution.SourceFile{{
				Path:    "solution.sql",
				Content: "CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT); INSERT INTO items VALUES (1, 'alpha'); SELECT id, label FROM items;",
			}},
			GraderSpec: execution.GraderSpec{Mode: execution.GraderModeSQLAssert, EntryPackage: "."},
			Limits:     limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeSucceeded || res.Status != execution.StatusPassed || res.ExitCode != 0 {
			t.Fatalf("got (%q, %q, exit=%d) stdout=%q stderr=%q", res.Outcome, res.Status, res.ExitCode, res.Stdout, res.Stderr)
		}
		if !strings.Contains(res.Stdout, `"label":"alpha"`) {
			t.Fatalf("Stdout = %q, want JSON row with alpha", res.Stdout)
		}
		if res.TestSummary != (execution.TestSummary{}) {
			t.Fatalf("TestSummary = %+v, want zero summary in scratchpad", res.TestSummary)
		}
	})

	t.Run("server-injected schema.sql and seed.sql via grader_spec.test_files plus optional stdin", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "sql-sp-2",
			SubmissionID:  "sql-sp-sub-2",
			Runtime:       execution.RuntimeSQL,
			ExecutionMode: execution.ExecutionModeScratchpad,
			Stdin:         "SELECT COUNT(*) AS total_rows FROM learners;",
			SourceFiles: []execution.SourceFile{{
				Path:    "solution.sql",
				Content: "SELECT name FROM learners ORDER BY id ASC;",
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeSQLAssert,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{
					{Path: "schema.sql", Content: "CREATE TABLE learners (id INTEGER PRIMARY KEY, name TEXT);"},
					{Path: "seed.sql", Content: "INSERT INTO learners VALUES (1, 'Ada'), (2, 'Grace');"},
				},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeSucceeded || res.Status != execution.StatusPassed {
			t.Fatalf("got (%q, %q) stdout=%q stderr=%q", res.Outcome, res.Status, res.Stdout, res.Stderr)
		}
		if !strings.Contains(res.Stdout, `"name":"Ada"`) || !strings.Contains(res.Stdout, `"total_rows":2`) {
			t.Fatalf("Stdout = %q, want both query and stdin results", res.Stdout)
		}
	})

	t.Run("blocks dot-commands in scratchpad solution and stdin and blocks learner schema.sql", func(t *testing.T) {
		resDot, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "sql-sp-dot",
			SubmissionID:  "sql-sp-sub-dot",
			Runtime:       execution.RuntimeSQL,
			ExecutionMode: execution.ExecutionModeScratchpad,
			Stdin:         ".shell id",
			SourceFiles:   []execution.SourceFile{{Path: "solution.sql", Content: "SELECT 1;"}},
			GraderSpec:    execution.GraderSpec{Mode: execution.GraderModeSQLAssert, EntryPackage: "."},
			Limits:        limits,
		})
		if err != nil {
			t.Fatalf("Run(dot) error = %v", err)
		}
		if resDot.Status != execution.StatusCompileError || !strings.Contains(resDot.Stderr, "dot-commands are forbidden") {
			t.Fatalf("stdin dot-command got status=%q stderr=%q, want COMPILE_ERROR", resDot.Status, resDot.Stderr)
		}

		_, errSchema := r.Run(context.Background(), execution.Job{
			ExecutionID:   "sql-sp-schema-forbidden",
			SubmissionID:  "sql-sp-sub-schema-forbidden",
			Runtime:       execution.RuntimeSQL,
			ExecutionMode: execution.ExecutionModeScratchpad,
			SourceFiles: []execution.SourceFile{
				{Path: "schema.sql", Content: "CREATE TABLE t(x INT);"},
				{Path: "solution.sql", Content: "SELECT 1;"},
			},
			GraderSpec: execution.GraderSpec{Mode: execution.GraderModeSQLAssert, EntryPackage: "."},
			Limits:     limits,
		})
		if errSchema == nil {
			t.Fatal("expected learner schema.sql in source_files to be rejected even in scratchpad mode")
		}
		if class, ok := execution.FailureClassOf(errSchema); !ok || class != execution.FailureInvalidContract {
			t.Fatalf("failure class = (%q, %v), want invalid_contract", class, ok)
		}
	})
}
