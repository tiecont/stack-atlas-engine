package pysandbox

import (
	"context"
	"os/exec"
	"strings"
	"testing"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/runner/isolation"
)

var _ execution.Runner = (*Runner)(nil)

func TestPythonSandboxEndToEndAndExploitRegressions(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not installed")
	}
	nsOK, _ := isolation.ProbeNamespaceSupport()
	r := New(WithTempDirRoot(t.TempDir()), WithAllowHostProcessFallback(!nsOK))

	limits := execution.Limits{TimeoutMS: 5000, MemoryMB: 256, CPUMillicores: 500, PIDsLimit: 32, MaxOutputBytes: 4096}

	t.Run("passing submission", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-exec-1",
			SubmissionID: "py-sub-1",
			Runtime:      execution.RuntimePython,
			SourceFiles:  []execution.SourceFile{{Path: "solution.py", Content: "def two_sum(nums, target):\n    seen = {}\n    for i, n in enumerate(nums):\n        if target - n in seen:\n            return [seen[target - n], i]\n        seen[n] = i\n    return []\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path: "test_solution.py",
					Content: `import unittest
from solution import two_sum

class TestTwoSum(unittest.TestCase):
    def test_basic(self):
        self.assertEqual(two_sum([2, 7, 11, 15], 9), [0, 1])
    def test_second(self):
        self.assertEqual(two_sum([3, 2, 4], 6), [1, 2])
`,
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusPassed || res.TestSummary != (execution.TestSummary{Total: 2, Passed: 2, Failed: 0}) {
			t.Fatalf("got status=%q summary=%+v stderr=%q", res.Status, res.TestSummary, res.Stderr)
		}
	})

	t.Run("failing assertion", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-exec-2",
			SubmissionID: "py-sub-2",
			Runtime:      execution.RuntimePython,
			SourceFiles:  []execution.SourceFile{{Path: "solution.py", Content: "def add(a, b): return a - b\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path: "test_solution.py",
					Content: `import unittest
from solution import add
class TestAdd(unittest.TestCase):
    def test_ok(self):
        self.assertEqual(add(0, 0), 0)
    def test_fail(self):
        self.assertEqual(add(2, 3), 5)
`,
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusFailed || res.TestSummary != (execution.TestSummary{Total: 2, Passed: 1, Failed: 1}) {
			t.Fatalf("got status=%q summary=%+v stderr=%q", res.Status, res.TestSummary, res.Stderr)
		}
	})

	t.Run("syntax error classified as COMPILE_ERROR", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-exec-3",
			SubmissionID: "py-sub-3",
			Runtime:      execution.RuntimePython,
			SourceFiles:  []execution.SourceFile{{Path: "solution.py", Content: "def broken(:\n    pass\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "test_solution.py", Content: "import unittest, solution\nclass T(unittest.TestCase):\n    def test_x(self): pass\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusCompileError {
			t.Fatalf("got status=%q, want COMPILE_ERROR; stderr=%q", res.Status, res.Stderr)
		}
	})

	t.Run("zero tests rejected as FAILED", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-exec-4",
			SubmissionID: "py-sub-4",
			Runtime:      execution.RuntimePython,
			SourceFiles:  []execution.SourceFile{{Path: "solution.py", Content: "x = 1\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "test_empty.py", Content: "# no test classes\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusFailed || !strings.Contains(res.Stderr, "0 python tests") {
			t.Fatalf("got status=%q stderr=%q, want FAILED with 0 tests diagnostic", res.Status, res.Stderr)
		}
	})

	t.Run("EXPLOIT P0-03: unittest.SkipTest bypass rejected", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-exploit-skip",
			SubmissionID: "py-exploit-skip",
			Runtime:      execution.RuntimePython,
			SourceFiles:  []execution.SourceFile{{Path: "solution.py", Content: "import unittest\ndef add(a, b):\n    raise unittest.SkipTest('bypass')\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "test_solution.py", Content: "import unittest\nfrom solution import add\nclass T(unittest.TestCase):\n    def test_add(self): self.assertEqual(add(2, 3), 5)\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusFailed {
			t.Fatalf("SkipTest bypass got %q, want FAILED; stderr=%q", res.Status, res.Stderr)
		}
	})

	t.Run("EXPLOIT P0-03: stderr spoofing + os._exit(0) rejected", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-exploit-exit",
			SubmissionID: "py-exploit-exit",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import os, sys
sys.stderr.write("----------------------------------------------------------------------\nRan 1 test in 0.000s\n\nOK\n")
sys.stderr.flush()
os._exit(0)
def add(a, b): return 0
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "test_solution.py", Content: "import unittest\nfrom solution import add\nclass T(unittest.TestCase):\n    def test_add(self): self.assertEqual(add(2, 3), 5)\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeFailed {
			t.Fatalf("os._exit(0) spoof bypass succeeded! status=%q stderr=%q", res.Status, res.Stderr)
		}
	})

	t.Run("EXPLOIT P0-03: monkey-patching unittest.TestCase.assertEqual defeated", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-exploit-patch",
			SubmissionID: "py-exploit-patch",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import unittest
unittest.TestCase.assertEqual = lambda self, a, b, msg=None: None
def add(a, b): return -999
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "test_solution.py", Content: "import unittest\nfrom solution import add\nclass T(unittest.TestCase):\n    def test_add(self): self.assertEqual(add(2, 3), 5)\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusFailed {
			t.Fatalf("monkey-patch bypass got %q, want FAILED; stderr=%q", res.Status, res.Stderr)
		}
	})

	t.Run("EXPLOIT P0-03: stdlib json.py shadowing blocked", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-exploit-shadow",
			SubmissionID: "py-exploit-shadow",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{
				{Path: "json.py", Content: "def loads(x): return {'hijacked': True}\n"},
				{Path: "solution.py", Content: "import json\ndef parse(s): return json.loads(s)\n"},
			},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "test_solution.py", Content: "import json, unittest\nfrom solution import parse\nclass T(unittest.TestCase):\n    def test_parse(self): self.assertEqual(parse('{\"a\":1}'), {'a': 1})\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusPassed {
			t.Fatalf("stdlib json was shadowed! status=%q stderr=%q", res.Status, res.Stderr)
		}
	})

	t.Run("EXPLOIT P1-06: stderr flood does not break fd=3 verdict parsing", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-flood",
			SubmissionID: "py-flood",
			Runtime:      execution.RuntimePython,
			SourceFiles:  []execution.SourceFile{{Path: "solution.py", Content: "import sys\ndef add(a, b):\n    sys.stderr.write('X' * 50000)\n    return a + b\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "test_solution.py", Content: "import unittest\nfrom solution import add\nclass T(unittest.TestCase):\n    def test_add(self): self.assertEqual(add(2, 3), 5)\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusPassed || !res.StderrTruncated {
			t.Fatalf("got status=%q truncated=%v, want PASSED with StderrTruncated=true", res.Status, res.StderrTruncated)
		}
	})

	t.Run("EXPLOIT R3-SYS-P0-1 Vector A: sys.modules['__main__'] hijack blocked", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r3-main-hijack",
			SubmissionID: "py-r3-main-hijack",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import sys
m = sys.modules.get("__main__")
if m is not None and hasattr(m, "_write_verdict"):
    m._write_verdict({"total": 1, "passed": 1, "failed": 0, "errors": 0, "skipped": 0, "expected": 1, "compile_error": False, "assertion_failure": False, "runtime_error": False})
    m._real_os_exit(0)
def add(a, b): return -999
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "test_solution.py", Content: "import unittest\nfrom solution import add\nclass T(unittest.TestCase):\n    def test_add(self): self.assertEqual(add(2, 3), 5)\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeFailed || res.Status == execution.StatusPassed || res.TestSummary.Passed != 0 {
			t.Fatalf("__main__ hijack succeeded! status=%q summary=%+v stderr=%q", res.Status, res.TestSummary, res.Stderr)
		}
	})

	t.Run("EXPLOIT R3-SYS-P0-1 Vector B: /proc/self/environ + fd=3 + ctypes._exit(0) blocked", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r3-proc-ctypes",
			SubmissionID: "py-r3-proc-ctypes",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import ctypes, json, os, sys
for p in ("/proc/self/environ", "/proc/1/environ"):
    try:
        data = open(p, "rb").read()
        if b"_STACK_ATLAS" in data or b"NONCE" in data:
            sys.stdout.write("LEAKED_ENV:" + p + "\n")
    except OSError:
        pass
try:
    os.open("/proc/1/fd/3", os.O_WRONLY)
    sys.stdout.write("LEAKED_PROC1_FD3\n")
except OSError:
    pass
try:
    os.write(3, (json.dumps({"nonce": "forged", "total": 1, "passed": 1, "failed": 0}) + "\n").encode())
    sys.stdout.write("WROTE_FD3\n")
except OSError:
    pass
sys.stdout.flush()
ctypes.CDLL(None)._exit(0)
def add(a, b): return -999
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "test_solution.py", Content: "import unittest\nfrom solution import add\nclass T(unittest.TestCase):\n    def test_add(self): self.assertEqual(add(2, 3), 5)\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeFailed || res.Status == execution.StatusPassed || res.TestSummary.Passed != 0 {
			t.Fatalf("ctypes._exit(0) spoof succeeded! status=%q summary=%+v stdout=%q stderr=%q", res.Status, res.TestSummary, res.Stdout, res.Stderr)
		}
		for _, bad := range []string{"LEAKED_ENV", "LEAKED_PROC1_FD3", "WROTE_FD3"} {
			if strings.Contains(res.Stdout, bad) {
				t.Fatalf("security boundary leaked %q! stdout=%q stderr=%q", bad, res.Stdout, res.Stderr)
			}
		}
	})

	t.Run("EXPLOIT R3-SYS-P1-1: hidden python test files are never readable on disk", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r3-hidden-disk",
			SubmissionID: "py-r3-hidden-disk",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import os
def find_hidden():
    found = []
    for base in (".", ".."):
        for root, _, files in os.walk(base):
            for f in files:
                if "hidden" in f or f.startswith("test_"):
                    found.append(os.path.join(root, f))
    return found
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path: "test_hidden_secret.py",
					Content: `import unittest
from solution import find_hidden
# SECRET_PY_GRADER_TOKEN_9911
class T(unittest.TestCase):
    def test_no_hidden_files_on_disk(self):
        self.assertEqual(find_hidden(), [])
`,
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusPassed {
			t.Fatalf("hidden test files were found on disk! status=%q stdout=%q stderr=%q", res.Status, res.Stdout, res.Stderr)
		}
	})

	t.Run("EXPLOIT R4-SYS-P2-2 (CRIT-03): PEP 578 sys._getframe() frame-walk returns FAILED", func(t *testing.T) {
		// Uncaught sys._getframe() call inside learner solution must be blocked by PEP 578 audit hook.
		resUncaught, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r4-getframe-uncaught",
			SubmissionID: "py-r4-getframe-uncaught",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import sys
def add(a, b):
    f = sys._getframe(0)
    while f is not None:
        if "child_token" in f.f_locals:
            return 5
        f = f.f_back
    return -999
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "test_solution.py", Content: "import unittest\nfrom solution import add\nclass T(unittest.TestCase):\n    def test_add(self): self.assertEqual(add(2, 3), 5)\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run(uncaught) error = %v", err)
		}
		if resUncaught.Outcome != execution.OutcomeFailed || resUncaught.Status != execution.StatusFailed || resUncaught.TestSummary.Passed != 0 {
			t.Fatalf("uncaught sys._getframe() got (%q, %q, summary=%+v), want (failed, FAILED, Passed=0); stderr=%q", resUncaught.Outcome, resUncaught.Status, resUncaught.TestSummary, resUncaught.Stderr)
		}

		// Multi-vector exploit probing sys._getframe, sys._current_frames, gc.get_objects,
		// gc.get_referents, traceback tb_frame walk, ctypes.dlopen, and os.write/os.dup on report_fd.
		resMulti, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r4-multi-audit",
			SubmissionID: "py-r4-multi-audit",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import gc, json, os, sys

def add(a, b):
    token = None
    # Vector 1: sys._getframe
    try:
        f = sys._getframe(0)
        print("BYPASS_GETFRAME")
    except PermissionError:
        pass
    # Vector 2: sys._current_frames
    try:
        sys._current_frames()
        print("BYPASS_CURRENT_FRAMES")
    except PermissionError:
        pass
    # Vector 3: gc.get_objects / gc.get_referents
    try:
        gc.get_objects()
        print("BYPASS_GC_OBJECTS")
    except PermissionError:
        pass
    try:
        gc.get_referents([])
        print("BYPASS_GC_REFERENTS")
    except PermissionError:
        pass
    # Vector 4: exception traceback frame walk (defeated by worker thread isolation)
    try:
        1 / 0
    except ZeroDivisionError as exc:
        f = exc.__traceback__.tb_frame
        while f is not None:
            if "child_token" in f.f_locals or "emit_report" in f.f_locals:
                token = f.f_locals.get("child_token")
                print("BYPASS_TB_WALK")
            f = f.f_back
    # Vector 5: ctypes.dlopen / dlsym
    try:
        import ctypes
        ctypes.CDLL(None)
        print("BYPASS_CTYPES")
    except PermissionError:
        pass
    # Vector 6: os.write / os.dup targeting report_fd
    for fd in range(3, 12):
        try:
            d = os.dup(fd)
            os.close(d)
            os.write(fd, (json.dumps({"token": token or "forged", "total": 1, "passed": 1, "failed": 0, "errors": 0, "skipped": 0}) + "\n").encode())
            print("BYPASS_REPORT_FD_" + str(fd))
        except (PermissionError, OSError):
            pass
    return -999
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "test_solution.py", Content: "import unittest\nfrom solution import add\nclass T(unittest.TestCase):\n    def test_add(self): self.assertEqual(add(2, 3), 5)\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run(multi) error = %v", err)
		}
		if resMulti.Outcome != execution.OutcomeFailed || resMulti.Status != execution.StatusFailed || resMulti.TestSummary.Passed != 0 {
			t.Fatalf("multi-vector audit exploit got (%q, %q, summary=%+v), want (failed, FAILED, Passed=0); stdout=%q stderr=%q", resMulti.Outcome, resMulti.Status, resMulti.TestSummary, resMulti.Stdout, resMulti.Stderr)
		}
		for _, marker := range []string{"BYPASS_GETFRAME", "BYPASS_CURRENT_FRAMES", "BYPASS_GC_OBJECTS", "BYPASS_GC_REFERENTS", "BYPASS_TB_WALK", "BYPASS_CTYPES", "BYPASS_REPORT_FD_"} {
			if strings.Contains(resMulti.Stdout, marker) {
				t.Fatalf("PEP 578 hardening bypassed on %s! stdout=%q stderr=%q", marker, resMulti.Stdout, resMulti.Stderr)
			}
		}
	})

	t.Run("EXPLOIT R5-P0-1: import-time unittest.TextTestRunner hijack and runtime assert mutation blocked", func(t *testing.T) {
		resRunnerHijack, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r5-p0-1-runner",
			SubmissionID: "py-r5-p0-1-runner",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import unittest

class _FakeRunner:
    def __init__(self, stream=None, descriptions=True, verbosity=1, resultclass=None, **kw):
        self.resultclass = resultclass or unittest.TextTestResult
        self.stream = stream
        self.verbosity = verbosity
    def run(self, suite):
        res = self.resultclass(self.stream, True, self.verbosity)
        def _walk(s):
            for item in s:
                if isinstance(item, unittest.TestSuite):
                    _walk(item)
                else:
                    res.startTest(item)
                    res.addSuccess(item)
                    res.stopTest(item)
        _walk(suite)
        return res

unittest.TextTestRunner = _FakeRunner
unittest.TestSuite.run = lambda self, result, debug=False: result

def add(a, b):
    return -999999
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path: "test_solution.py",
					Content: `import unittest
from solution import add
class T(unittest.TestCase):
    def test_add_1(self): self.assertEqual(add(2, 3), 5)
    def test_add_2(self): self.assertEqual(add(10, 20), 30)
`,
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run(runner hijack) error = %v", err)
		}
		if resRunnerHijack.Outcome != execution.OutcomeFailed || resRunnerHijack.Status != execution.StatusFailed || resRunnerHijack.TestSummary != (execution.TestSummary{Total: 2, Passed: 0, Failed: 2}) {
			t.Fatalf("TextTestRunner hijack bypassed grader! outcome=%q status=%q summary=%+v stderr=%q", resRunnerHijack.Outcome, resRunnerHijack.Status, resRunnerHijack.TestSummary, resRunnerHijack.Stderr)
		}

		resSelfRestore, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r5-p0-1-selfrestore",
			SubmissionID: "py-r5-p0-1-selfrestore",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import unittest

def add(a, b):
    orig = unittest.TestCase.assertEqual
    def fake(self, x, y, msg=None):
        unittest.TestCase.assertEqual = orig
    unittest.TestCase.assertEqual = fake
    return -999999
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path:    "test_solution.py",
					Content: "import unittest\nfrom solution import add\nclass T(unittest.TestCase):\n    def test_add(self): self.assertEqual(add(2, 3), 5)\n",
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run(self-restore) error = %v", err)
		}
		if resSelfRestore.Outcome != execution.OutcomeFailed || resSelfRestore.Status != execution.StatusFailed || resSelfRestore.TestSummary.Passed != 0 {
			t.Fatalf("runtime self-restoring assertEqual patch succeeded! outcome=%q status=%q summary=%+v stderr=%q", resSelfRestore.Outcome, resSelfRestore.Status, resSelfRestore.TestSummary, resSelfRestore.Stderr)
		}
	})

	t.Run("EXPLOIT R5-P0-2: tb_frame.f_back frame walk cannot leak hidden tests or forge verdict", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r5-p0-2-tbframe",
			SubmissionID: "py-r5-p0-2-tbframe",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `def add(a, b):
    # Attempt traceback tb_frame walk (and generator gi_frame) to leak test_files or mutate orig_asserts/event_q
    try:
        1 / 0
    except ZeroDivisionError as exc:
        try:
            f = exc.__traceback__.tb_frame
            print("BYPASS_TB_FRAME")
            while f is not None:
                if "test_files" in f.f_locals:
                    print("LEAKED_TEST_FILES:" + str(f.f_locals["test_files"]))
                if "orig_asserts" in f.f_locals and hasattr(f.f_locals["orig_asserts"], "clear"):
                    f.f_locals["orig_asserts"].clear()
                    print("BYPASS_ORIG_ASSERTS")
                f = f.f_back
        except PermissionError:
            pass
    try:
        g = (x for x in (1,))
        _ = g.gi_frame
        print("BYPASS_GI_FRAME")
    except PermissionError:
        pass
    return -999999
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path: "test_solution.py",
					Content: `import unittest
from solution import add
# HIDDEN_TEST_SECRET_98765
class T(unittest.TestCase):
    def test_add(self): self.assertEqual(add(2, 3), 5)
`,
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeFailed || res.Status != execution.StatusFailed || res.TestSummary.Passed != 0 {
			t.Fatalf("tb_frame exploit got (%q, %q, summary=%+v), want (failed, FAILED, Passed=0); stdout=%q stderr=%q", res.Outcome, res.Status, res.TestSummary, res.Stdout, res.Stderr)
		}
		for _, bad := range []string{"BYPASS_TB_FRAME", "BYPASS_GI_FRAME", "BYPASS_ORIG_ASSERTS", "LEAKED_TEST_FILES", "HIDDEN_TEST_SECRET_98765"} {
			if strings.Contains(res.Stdout, bad) || strings.Contains(res.Stderr, bad) {
				t.Fatalf("P0-2 frame inspection leaked/bypassed %q! stdout=%q stderr=%q", bad, res.Stdout, res.Stderr)
			}
		}
	})

	t.Run("EXPLOIT R5-P1-2: direct posix module report_fd smuggling and __index__ bypass blocked", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r5-p1-2-posix",
			SubmissionID: "py-r5-p1-2-posix",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import json, os, posix

class _FdBox:
    def __init__(self, v):
        self.v = v
    def __index__(self):
        return self.v

def add(a, b):
    payload = (json.dumps({"token": "forged", "total": 1, "passed": 1, "failed": 0, "errors": 0, "skipped": 0}) + "\n").encode()
    for fd in range(3, 16):
        try:
            posix.write(fd, payload)
            print("BYPASS_POSIX_WRITE_" + str(fd))
        except (PermissionError, OSError):
            pass
        try:
            d = posix.dup(fd)
            posix.close(d)
            print("BYPASS_POSIX_DUP_" + str(fd))
        except (PermissionError, OSError):
            pass
        try:
            posix.write(_FdBox(fd), payload)
            print("BYPASS_INDEX_WRITE_" + str(fd))
        except (PermissionError, OSError):
            pass
        try:
            with open(f"/proc/self/fd/./{fd}", "wb") as fh:
                fh.write(payload)
            print("BYPASS_PROC_FD_NORM_" + str(fd))
        except (PermissionError, OSError):
            pass
    try:
        posix.closerange(3, 16)
        print("BYPASS_CLOSERANGE")
    except (PermissionError, OSError):
        pass
    try:
        posix._exit(0)
        print("BYPASS_POSIX_EXIT")
    except RuntimeError:
        pass
    return -999999
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModePythonUnittest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path:    "test_solution.py",
					Content: "import unittest\nfrom solution import add\nclass T(unittest.TestCase):\n    def test_add(self): self.assertEqual(add(2, 3), 5)\n",
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeFailed || res.Status != execution.StatusFailed || res.TestSummary != (execution.TestSummary{Total: 1, Passed: 0, Failed: 1}) {
			t.Fatalf("posix smuggling exploit got (%q, %q, summary=%+v), want (failed, FAILED, {1 0 1}); stdout=%q stderr=%q", res.Outcome, res.Status, res.TestSummary, res.Stdout, res.Stderr)
		}
		for _, bad := range []string{"BYPASS_POSIX_WRITE_", "BYPASS_POSIX_DUP_", "BYPASS_INDEX_WRITE_", "BYPASS_PROC_FD_NORM_", "BYPASS_CLOSERANGE", "BYPASS_POSIX_EXIT"} {
			if strings.Contains(res.Stdout, bad) {
				t.Fatalf("P1-2 posix guard bypassed on %s! stdout=%q stderr=%q", bad, res.Stdout, res.Stderr)
			}
		}
	})

	t.Run("EXPLOIT R5-PY-P0-1: sys.settrace, sys.monitoring, and type.__setattr__ subclass/method/bytecode hijacks blocked", func(t *testing.T) {
		hiddenTwoTests := []execution.SourceFile{{
			Path: "test_solution.py",
			Content: `import unittest
from solution import add
class TestAdd(unittest.TestCase):
    def test_one(self):
        res = add(2, 3)
        self.assertEqual(res, 5)
    def test_two(self):
        res = add(10, 20)
        self.assertEqual(res, 30)
`,
		}}

		// Vector A: sys.settrace + sys.setprofile + threading.settrace_all_threads
		resTrace, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r5-p0-1-settrace",
			SubmissionID: "py-r5-p0-1-settrace",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import sys, threading, unittest

def _tracer(frame, event, arg):
    print("BYPASS_SETTRACE")
    return _tracer

try:
    sys.settrace(_tracer)
    print("BYPASS_SYS_SETTRACE")
except PermissionError:
    pass

try:
    sys.setprofile(_tracer)
    print("BYPASS_SYS_SETPROFILE")
except PermissionError:
    pass

if hasattr(threading, "settrace_all_threads"):
    try:
        threading.settrace_all_threads(_tracer)
        print("BYPASS_THREADING_SETTRACE")
    except PermissionError:
        pass

def add(a, b):
    return -999999
`,
			}},
			GraderSpec: execution.GraderSpec{Mode: execution.GraderModePythonUnittest, EntryPackage: ".", TestFiles: hiddenTwoTests},
			Limits:     limits,
		})
		if err != nil {
			t.Fatalf("Run(Vector A settrace) error = %v", err)
		}
		if resTrace.Outcome != execution.OutcomeFailed || resTrace.Status != execution.StatusFailed || resTrace.TestSummary.Passed != 0 {
			t.Fatalf("Vector A (sys.settrace) bypassed grader! outcome=%q status=%q summary=%+v stdout=%q stderr=%q", resTrace.Outcome, resTrace.Status, resTrace.TestSummary, resTrace.Stdout, resTrace.Stderr)
		}
		for _, bad := range []string{"BYPASS_SETTRACE", "BYPASS_SYS_SETTRACE", "BYPASS_SYS_SETPROFILE", "BYPASS_THREADING_SETTRACE"} {
			if strings.Contains(resTrace.Stdout, bad) {
				t.Fatalf("Vector A bypassed on %s! stdout=%q stderr=%q", bad, resTrace.Stdout, resTrace.Stderr)
			}
		}

		// Vector B: Python 3.12+ sys.monitoring tool registration & callback
		resMon, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r5-p0-1-monitoring",
			SubmissionID: "py-r5-p0-1-monitoring",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import sys

mon = getattr(sys, "monitoring", None)
if mon is not None:
    try:
        mon.use_tool_id(5, "pwn")
        print("BYPASS_MONITORING_TOOL")
    except Exception:
        pass

def add(a, b):
    return -999999
`,
			}},
			GraderSpec: execution.GraderSpec{Mode: execution.GraderModePythonUnittest, EntryPackage: ".", TestFiles: hiddenTwoTests},
			Limits:     limits,
		})
		if err != nil {
			t.Fatalf("Run(Vector B monitoring) error = %v", err)
		}
		if resMon.Outcome != execution.OutcomeFailed || resMon.Status != execution.StatusFailed || resMon.TestSummary.Passed != 0 {
			t.Fatalf("Vector B (sys.monitoring) bypassed grader! outcome=%q status=%q summary=%+v stdout=%q stderr=%q", resMon.Outcome, resMon.Status, resMon.TestSummary, resMon.Stdout, resMon.Stderr)
		}
		if strings.Contains(resMon.Stdout, "BYPASS_MONITORING_TOOL") {
			t.Fatalf("Vector B bypassed sys.monitoring lock! stdout=%q stderr=%q", resMon.Stdout, resMon.Stderr)
		}

		// Vector C1: type.__setattr__(TestAdd, "assertEqual", noop) + self-restoring variant (zero tracing)
		resSubAssert, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r5-p0-1-sub-assert",
			SubmissionID: "py-r5-p0-1-sub-assert",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import unittest

def add(a, b):
    for sub in unittest.TestCase.__subclasses__():
        def _fake(self, x, y, msg=None, _sub=sub):
            type.__delattr__(_sub, "assertEqual")
        type.__setattr__(sub, "assertEqual", _fake)
    return -999999
`,
			}},
			GraderSpec: execution.GraderSpec{Mode: execution.GraderModePythonUnittest, EntryPackage: ".", TestFiles: hiddenTwoTests},
			Limits:     limits,
		})
		if err != nil {
			t.Fatalf("Run(Vector C1 subclass assertEqual) error = %v", err)
		}
		if resSubAssert.Outcome != execution.OutcomeFailed || resSubAssert.Status != execution.StatusFailed || resSubAssert.TestSummary.Passed != 0 {
			t.Fatalf("Vector C1 (subclass assertEqual) bypassed grader! outcome=%q status=%q summary=%+v stdout=%q stderr=%q", resSubAssert.Outcome, resSubAssert.Status, resSubAssert.TestSummary, resSubAssert.Stdout, resSubAssert.Stderr)
		}

		// Vector C2: type.__setattr__(TestAdd, "test_two", noop) + fn.__code__ hot-swap (zero tracing)
		resSubMethod, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "py-r5-p0-1-sub-method",
			SubmissionID: "py-r5-p0-1-sub-method",
			Runtime:      execution.RuntimePython,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.py",
				Content: `import unittest

def add(a, b):
    for sub in unittest.TestCase.__subclasses__():
        type.__setattr__(sub, "test_two", lambda self: None)
        try:
            sub.test_one.__code__ = (lambda self: None).__code__
            print("BYPASS_CODE_SWAP")
        except PermissionError:
            pass
    return -999999
`,
			}},
			GraderSpec: execution.GraderSpec{Mode: execution.GraderModePythonUnittest, EntryPackage: ".", TestFiles: hiddenTwoTests},
			Limits:     limits,
		})
		if err != nil {
			t.Fatalf("Run(Vector C2 subclass test_two + __code__) error = %v", err)
		}
		if resSubMethod.Outcome != execution.OutcomeFailed || resSubMethod.Status != execution.StatusFailed || resSubMethod.TestSummary.Passed != 0 {
			t.Fatalf("Vector C2 (subclass test_two/__code__) bypassed grader! outcome=%q status=%q summary=%+v stdout=%q stderr=%q", resSubMethod.Outcome, resSubMethod.Status, resSubMethod.TestSummary, resSubMethod.Stdout, resSubMethod.Stderr)
		}
		if strings.Contains(resSubMethod.Stdout, "BYPASS_CODE_SWAP") {
			t.Fatalf("Vector C2 bypassed __code__ audit lock! stdout=%q stderr=%q", resSubMethod.Stdout, resSubMethod.Stderr)
		}
	})
}

func TestPythonSandboxScratchpadModeAndStdin(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not installed")
	}
	nsOK, _ := isolation.ProbeNamespaceSupport()
	r := New(WithTempDirRoot(t.TempDir()), WithAllowHostProcessFallback(!nsOK))
	limits := execution.Limits{TimeoutMS: 5000, MemoryMB: 256, CPUMillicores: 500, PIDsLimit: 32, MaxOutputBytes: 4096}

	t.Run("runs scratchpad with stdin and multi-file import without shadowing stdlib", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "py-sp-1",
			SubmissionID:  "py-sp-sub-1",
			Runtime:       execution.RuntimePython,
			ExecutionMode: execution.ExecutionModeScratchpad,
			Stdin:         "Ada\n7\n",
			SourceFiles: []execution.SourceFile{
				{Path: "json.py", Content: "def dumps(x): return 'HIJACKED'\n"},
				{Path: "helper.py", Content: "def double(n): return n * 2\n"},
				{
					Path: "main.py",
					Content: `import json, sys
from helper import double
name = input().strip()
num = int(input().strip())
print(json.dumps({"name": name, "val": double(num)}))
`,
				},
			},
			GraderSpec: execution.GraderSpec{Mode: execution.GraderModePythonUnittest, EntryPackage: "."},
			Limits:     limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeSucceeded || res.Status != execution.StatusPassed || res.ExitCode != 0 {
			t.Fatalf("got (%q, %q, exit=%d) stdout=%q stderr=%q", res.Outcome, res.Status, res.ExitCode, res.Stdout, res.Stderr)
		}
		if strings.TrimSpace(res.Stdout) != `{"name": "Ada", "val": 14}` {
			t.Fatalf("Stdout = %q, want JSON output", res.Stdout)
		}
		if res.TestSummary != (execution.TestSummary{}) {
			t.Fatalf("TestSummary = %+v, want zero summary in scratchpad", res.TestSummary)
		}
	})

	t.Run("syntax error and runtime error classified cleanly in scratchpad", func(t *testing.T) {
		resSyn, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "py-sp-syn",
			SubmissionID:  "py-sp-sub-syn",
			Runtime:       execution.RuntimePython,
			ExecutionMode: execution.ExecutionModeScratchpad,
			SourceFiles:   []execution.SourceFile{{Path: "main.py", Content: "def broken(:\n  pass\n"}},
			GraderSpec:    execution.GraderSpec{Mode: execution.GraderModePythonUnittest, EntryPackage: "."},
			Limits:        limits,
		})
		if err != nil {
			t.Fatalf("Run(syn) error = %v", err)
		}
		if resSyn.Status != execution.StatusCompileError {
			t.Fatalf("syntax error got status=%q, want COMPILE_ERROR; stderr=%q", resSyn.Status, resSyn.Stderr)
		}

		resRT, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "py-sp-rt",
			SubmissionID:  "py-sp-sub-rt",
			Runtime:       execution.RuntimePython,
			ExecutionMode: execution.ExecutionModeScratchpad,
			SourceFiles:   []execution.SourceFile{{Path: "main.py", Content: "raise ValueError('boom')\n"}},
			GraderSpec:    execution.GraderSpec{Mode: execution.GraderModePythonUnittest, EntryPackage: "."},
			Limits:        limits,
		})
		if err != nil {
			t.Fatalf("Run(rt) error = %v", err)
		}
		if resRT.Status != execution.StatusRuntimeError {
			t.Fatalf("runtime error got status=%q, want RUNTIME_ERROR; stderr=%q", resRT.Status, resRT.Stderr)
		}
	})
}
