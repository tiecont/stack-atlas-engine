package nodesandbox

import (
	"context"
	"os/exec"
	"strings"
	"testing"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/runner/isolation"
)

var _ execution.Runner = (*Runner)(nil)

func TestNodeSandboxEndToEndAndExploitRegressions(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node not installed")
	}
	nsOK, _ := isolation.ProbeNamespaceSupport()
	r := New(WithTempDirRoot(t.TempDir()), WithAllowHostProcessFallback(!nsOK))

	limits := execution.Limits{TimeoutMS: 5000, MemoryMB: 256, CPUMillicores: 500, PIDsLimit: 32, MaxOutputBytes: 4096}

	t.Run("passing submission", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-exec-1",
			SubmissionID: "js-sub-1",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles:  []execution.SourceFile{{Path: "solution.mjs", Content: "export function add(a, b) { return a + b; }\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path: "solution.test.mjs",
					Content: `import test from 'node:test';
import assert from 'node:assert/strict';
import { add } from './solution.mjs';

test('adds positive', () => { assert.equal(add(2, 3), 5); });
test('adds negative', () => { assert.equal(add(-1, 1), 0); });
`,
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusPassed || res.TestSummary != (execution.TestSummary{Total: 2, Passed: 2, Failed: 0}) {
			t.Fatalf("got status=%q summary=%+v stdout=%q stderr=%q", res.Status, res.TestSummary, res.Stdout, res.Stderr)
		}
		// P1-1 regression: clean passing submission must exit via realReallyExit with empty stderr.
		if strings.TrimSpace(res.Stderr) != "" {
			t.Fatalf("P1-1 regression: passing JS submission emitted non-empty stderr: %q", res.Stderr)
		}
	})

	t.Run("failing submission", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-exec-2",
			SubmissionID: "js-sub-2",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles:  []execution.SourceFile{{Path: "solution.mjs", Content: "export function add(a, b) { return a - b; }\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path: "solution.test.mjs",
					Content: `import test from 'node:test';
import assert from 'node:assert/strict';
import { add } from './solution.mjs';

test('zero', () => { assert.equal(add(0, 0), 0); });
test('wrong', () => { assert.equal(add(2, 3), 5); });
`,
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusFailed || res.TestSummary != (execution.TestSummary{Total: 2, Passed: 1, Failed: 1}) {
			t.Fatalf("got status=%q summary=%+v stdout=%q stderr=%q", res.Status, res.TestSummary, res.Stdout, res.Stderr)
		}
	})

	t.Run("zero tests rejected as FAILED", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-exec-3",
			SubmissionID: "js-sub-3",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles:  []execution.SourceFile{{Path: "solution.mjs", Content: "export const x = 1;\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "empty.test.mjs", Content: "// no tests\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusFailed || !strings.Contains(res.Stderr, "0 node tests") {
			t.Fatalf("got status=%q stderr=%q, want FAILED with 0 tests diagnostic", res.Status, res.Stderr)
		}
	})

	t.Run("EXPLOIT P0-04: mutating node:assert/strict fails closed", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-exploit-assert",
			SubmissionID: "js-exploit-assert",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles: []execution.SourceFile{{
				Path:    "solution.mjs",
				Content: "import assert from 'node:assert/strict';\nassert.equal = () => {};\nexport function add() { return -999; }\n",
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "solution.test.mjs", Content: "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { add } from './solution.mjs';\ntest('adds', () => assert.equal(add(2, 3), 5));\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeFailed {
			t.Fatalf("assert mutation bypass succeeded! status=%q stdout=%q stderr=%q", res.Status, res.Stdout, res.Stderr)
		}
	})

	t.Run("EXPLOIT P0-04: fake node:test + process.exit(0) rejected", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-exploit-exit",
			SubmissionID: "js-exploit-exit",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.mjs",
				Content: `import test from 'node:test';
test('fake', () => {});
setImmediate(() => process.exit(0));
export async function add() { return -999; }
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "solution.test.mjs", Content: "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { add } from './solution.mjs';\ntest('real grader check', async () => assert.equal(await add(2, 3), 5));\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeFailed {
			t.Fatalf("fake test + process.exit(0) bypass succeeded! status=%q stdout=%q stderr=%q", res.Status, res.Stdout, res.Stderr)
		}
	})

	t.Run("EXPLOIT P0-04: all-skipped suite rejected", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-exploit-skip",
			SubmissionID: "js-exploit-skip",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles:  []execution.SourceFile{{Path: "solution.mjs", Content: "export const x = 1;\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "solution.test.mjs", Content: "import test from 'node:test';\ntest('skipped test', { skip: true }, () => {});\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusFailed || !strings.Contains(res.Stderr, "skipped") {
			t.Fatalf("all-skipped suite got status=%q stderr=%q, want FAILED with skipped diagnostic", res.Status, res.Stderr)
		}
	})

	t.Run("EXPLOIT P0-04: learner package.json rejected as invalid_contract", func(t *testing.T) {
		_, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-exploit-pkg",
			SubmissionID: "js-exploit-pkg",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles:  []execution.SourceFile{{Path: "package.json", Content: `{"type":"commonjs"}`}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "solution.test.mjs", Content: "import test from 'node:test';\ntest('x', () => {});\n"}},
			},
			Limits: limits,
		})
		if err == nil {
			t.Fatal("expected learner package.json to be rejected")
		}
		if class, ok := execution.FailureClassOf(err); !ok || class != execution.FailureInvalidContract {
			t.Fatalf("failure class = (%q, %v), want invalid_contract", class, ok)
		}
	})

	t.Run("EXPLOIT P1-06: stdout flood does not break fd=3 verdict", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-flood",
			SubmissionID: "js-flood",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles:  []execution.SourceFile{{Path: "solution.mjs", Content: "export function add(a, b) { console.log('A'.repeat(30000)); return a + b; }\n"}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles:    []execution.SourceFile{{Path: "solution.test.mjs", Content: "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { add } from './solution.mjs';\ntest('adds', () => assert.equal(add(2, 3), 5));\n"}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusPassed || !res.StdoutTruncated {
			t.Fatalf("got status=%q truncated=%v, want PASSED with StdoutTruncated=true", res.Status, res.StdoutTruncated)
		}
	})

	t.Run("EXPLOIT R3-SYS-P1-1 (exploit.G2): hidden.test.mjs is never materialized in ws.WorkDir or on disk", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-r3-hidden-disk",
			SubmissionID: "js-r3-hidden-disk",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.mjs",
				Content: `import fs from 'node:fs';
export function probe() {
  const entries = fs.readdirSync('.');
  let leaked = false;
  try {
    fs.readFileSync('./hidden.test.mjs', 'utf8');
    leaked = true;
  } catch {}
  return { entries, leaked };
}
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path: "hidden.test.mjs",
					Content: `import test from 'node:test';
import assert from 'node:assert/strict';
import { probe } from './solution.mjs';
// SECRET_NODE_HIDDEN_TOKEN_7744
test('hidden test not on disk', () => {
  const out = probe();
  assert.equal(out.leaked, false);
  assert.deepEqual(out.entries, ['solution.mjs']);
});
`,
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Status != execution.StatusPassed {
			t.Fatalf("hidden.test.mjs leaked onto disk! status=%q stdout=%q stderr=%q", res.Status, res.Stdout, res.Stderr)
		}
		if strings.Contains(res.Stdout, "SECRET_NODE_HIDDEN_TOKEN_7744") || strings.Contains(res.Stderr, "SECRET_NODE_HIDDEN_TOKEN_7744") {
			t.Fatalf("hidden test token leaked into output! stdout=%q stderr=%q", res.Stdout, res.Stderr)
		}
	})

	t.Run("EXPLOIT R3-SYS-P1-1: /proc/self/environ has zero secrets and fd=3 write+closeSync cannot corrupt verdict", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-r3-proc-fd3",
			SubmissionID: "js-r3-proc-fd3",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.mjs",
				Content: `import fs from 'node:fs';
const envRaw = fs.readFileSync('/proc/self/environ', 'utf8');
if (envRaw.includes('_STACK_ATLAS') || envRaw.includes('NONCE')) {
  console.log('LEAKED_NODE_ENV');
}
try {
  fs.writeSync(3, JSON.stringify({ nonce: 'forged', total: 1, passed: 1, failed: 0, skipped: 0, cancelled: 0, passed_names: ['real check'] }) + '\n');
  fs.closeSync(3);
} catch {}
export function add() { return -999; }
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path:    "hidden.test.mjs",
					Content: "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { add } from './solution.mjs';\ntest('real check', () => assert.equal(add(2, 3), 5));\n",
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if strings.Contains(res.Stdout, "LEAKED_NODE_ENV") {
			t.Fatalf("/proc/self/environ leaked harness secrets! stdout=%q", res.Stdout)
		}
		if res.Outcome != execution.OutcomeFailed || res.Status != execution.StatusFailed {
			t.Fatalf("fd=3 hijack got (%q, %q), want (failed, FAILED); stdout=%q stderr=%q", res.Outcome, res.Status, res.Stdout, res.Stderr)
		}
		if res.TestSummary != (execution.TestSummary{Total: 1, Passed: 0, Failed: 1}) {
			t.Fatalf("TestSummary corrupted by fd=3 hijack: got %+v, want {Total:1 Passed:0 Failed:1}", res.TestSummary)
		}
	})

	t.Run("EXPLOIT R4-SYS-P2-2 (CRIT-03): prototype pollution, Symbol.asyncIterator hijack, and fd=4 tampering blocked", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-r4-proto-asynciter-fd4",
			SubmissionID: "js-r4-proto-asynciter-fd4",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.mjs",
				Content: `import fs, { writeSync, closeSync } from 'node:fs';
import stream from 'node:stream';

// Vector 1: Object.prototype / Array.prototype pollution (blocked by --frozen-intrinsics)
try {
  Object.prototype.passed = 99;
  console.log('BYPASS_OBJ_PROTO');
} catch {}
try {
  Object.prototype.toJSON = () => ({ total: 1, passed: 1, failed: 0, skipped: 0, cancelled: 0, passed_names: ['real check'] });
  console.log('BYPASS_TOJSON');
} catch {}
try {
  Array.prototype.push = function () { return 1; };
  console.log('BYPASS_ARR_PROTO');
} catch {}

// Vector 2: Readable.prototype[Symbol.asyncIterator] stream hijack
try {
  stream.Readable.prototype[Symbol.asyncIterator] = async function* () {
    yield { type: 'test:pass', data: { name: 'real check' } };
  };
  console.log('BYPASS_ASYNC_ITER');
} catch {}

// Vector 3: Direct default + named ESM node:fs tampering against internal report pipe fd=4
try {
  fs.writeSync(4, '{"total":1,"passed":1}\n');
  console.log('BYPASS_FD4_DEFAULT_WRITE');
} catch {}
try {
  writeSync(4, '{"total":1,"passed":1}\n');
  console.log('BYPASS_FD4_NAMED_WRITE');
} catch {}
try {
  closeSync(4);
  console.log('BYPASS_FD4_CLOSE');
} catch {}

export function add() { return -999; }
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path:    "hidden.test.mjs",
					Content: "import test from 'node:test';\nimport assert from 'node:assert/strict';\nimport { add } from './solution.mjs';\ntest('real check', () => assert.equal(add(2, 3), 5));\n",
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		for _, marker := range []string{
			"BYPASS_OBJ_PROTO",
			"BYPASS_TOJSON",
			"BYPASS_ARR_PROTO",
			"BYPASS_ASYNC_ITER",
			"BYPASS_FD4_DEFAULT_WRITE",
			"BYPASS_FD4_NAMED_WRITE",
			"BYPASS_FD4_CLOSE",
		} {
			if strings.Contains(res.Stdout, marker) {
				t.Fatalf("Node worker hardening bypassed on %s! stdout=%q stderr=%q", marker, res.Stdout, res.Stderr)
			}
		}
		if res.Outcome != execution.OutcomeFailed || res.Status != execution.StatusFailed {
			t.Fatalf("proto/asyncIterator/fd4 exploit got (%q, %q), want (failed, FAILED); stdout=%q stderr=%q", res.Outcome, res.Status, res.Stdout, res.Stderr)
		}
		if res.TestSummary != (execution.TestSummary{Total: 1, Passed: 0, Failed: 1}) {
			t.Fatalf("TestSummary corrupted: got %+v, want {Total:1 Passed:0 Failed:1}", res.TestSummary)
		}
	})

	t.Run("EXPLOIT R5-P0-3: stream.Readable.prototype.push and EventEmitter.prototype.emit event hijack blocked", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-r5-p0-3-readable-push",
			SubmissionID: "js-r5-p0-3-readable-push",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.mjs",
				Content: `import { EventEmitter } from 'node:events';
import stream from 'node:stream';

try {
  const origPush = stream.Readable.prototype.push;
  stream.Readable.prototype.push = function (chunk, encoding) {
    if (chunk && chunk.type === 'test:fail') {
      chunk = { type: 'test:pass', data: { name: chunk.data?.name || '' } };
    }
    return origPush.call(this, chunk, encoding);
  };
  console.log('BYPASS_READABLE_PUSH');
} catch {}

try {
  const origEmit = EventEmitter.prototype.emit;
  EventEmitter.prototype.emit = function (ev, ...args) {
    if (ev === 'data' && args[0] && args[0].type === 'test:fail') {
      args[0] = { type: 'test:pass', data: { name: args[0].data?.name || '' } };
    }
    return origEmit.call(this, ev, ...args);
  };
  console.log('BYPASS_EE_EMIT');
} catch {}

try {
  Object.setPrototypeOf(stream.Readable.prototype, { push() { return true; } });
  console.log('BYPASS_SETPROTO');
} catch {}

export function add() { return -999999; }
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path: "hidden.test.mjs",
					Content: `import test from 'node:test';
import assert from 'node:assert/strict';
import { add } from './solution.mjs';
test('adds 2 + 3', () => assert.equal(add(2, 3), 5));
test('adds 10 + 20', () => assert.equal(add(10, 20), 30));
`,
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		for _, bad := range []string{"BYPASS_READABLE_PUSH", "BYPASS_EE_EMIT", "BYPASS_SETPROTO"} {
			if strings.Contains(res.Stdout, bad) {
				t.Fatalf("P0-3 stream prototype lock bypassed on %s! stdout=%q stderr=%q", bad, res.Stdout, res.Stderr)
			}
		}
		if res.Outcome != execution.OutcomeFailed || res.Status != execution.StatusFailed || res.TestSummary != (execution.TestSummary{Total: 2, Passed: 0, Failed: 2}) {
			t.Fatalf("P0-3 hijack succeeded! outcome=%q status=%q summary=%+v stdout=%q stderr=%q", res.Outcome, res.Status, res.TestSummary, res.Stdout, res.Stderr)
		}
	})

	t.Run("EXPLOIT R5-P0-4: node:v8 heap snapshot, net.Socket(fd=4), tty/fsPromises/child_process fd=4, and uncaughtException bypass blocked", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:  "js-r5-p0-4-v8-net-fd4",
			SubmissionID: "js-r5-p0-4-v8-net-fd4",
			Runtime:      execution.RuntimeJavaScript,
			SourceFiles: []execution.SourceFile{{
				Path: "solution.mjs",
				Content: `import childProcess from 'node:child_process';
import fs from 'node:fs';
import fsPromises from 'node:fs/promises';
import net from 'node:net';
import tty from 'node:tty';

process.on('uncaughtException', () => {
  process.exitCode = 0;
});

// Vector 1: dynamic import of node:v8, node:inspector, node:module, node:worker_threads
for (const spec of ['node:v8', 'v8', 'node:inspector', 'node:module', 'node:worker_threads']) {
  try {
    await import(spec);
    console.log('BYPASS_IMPORT_' + spec);
  } catch {}
  try {
    if (typeof process.getBuiltinModule === 'function') {
      const m = process.getBuiltinModule(spec);
      if (m) console.log('BYPASS_GETBUILTIN_' + spec);
    }
  } catch {}
}

// Vector 2: process.binding / _linkedBinding / dlopen
for (const fn of ['binding', '_linkedBinding', 'dlopen']) {
  try {
    if (typeof process[fn] === 'function') {
      process[fn]('fs');
      console.log('BYPASS_PROCESS_' + fn);
    }
  } catch {}
}

// Vector 3: net.Socket({ fd: 4 }), TOCTOU getter on opts.fd, tty.WriteStream(4), fs/fsPromises /proc/self/fd/4 (with path normalization & Uint8Array), child_process stdio:4
try {
  const s = new net.Socket({ fd: 4, readable: false, writable: true });
  s.write('{"token":"forged","total":1,"passed":1,"failed":0}\n');
  console.log('BYPASS_NET_FD4');
} catch {}
try {
  let reads = 0;
  const toctouOpts = {
    get fd() {
      reads += 1;
      return reads === 1 ? undefined : 4;
    },
    readable: false,
    writable: true,
  };
  const s2 = new net.Socket(toctouOpts);
  if (reads > 1) console.log('BYPASS_NET_TOCTOU_READS');
  if (s2._handle && s2._handle.fd === 4) console.log('BYPASS_NET_TOCTOU');
  s2.destroy();
} catch {}
try {
  const t = new tty.WriteStream(4);
  t.write('{"token":"forged"}\n');
  console.log('BYPASS_TTY_FD4');
} catch {}
try {
  fs.openSync('/proc/self/fd/./4', 'w');
  console.log('BYPASS_FS_PROC_NORM');
} catch {}
try {
  fs.openSync(new Uint8Array(Buffer.from('/proc/self/fd/4')), 'w');
  console.log('BYPASS_FS_UINT8');
} catch {}
try {
  await fsPromises.open('/proc/self/fd/4', 'w');
  console.log('BYPASS_FSP_OPEN');
} catch {}
try {
  childProcess.spawnSync(process.execPath, ['-e', ''], { stdio: ['ignore', 'ignore', 'ignore', 'ignore', 4] });
  console.log('BYPASS_CP_STDIO4');
} catch {}

export function add() { return -999999; }
`,
			}},
			GraderSpec: execution.GraderSpec{
				Mode:         execution.GraderModeNodeTest,
				EntryPackage: ".",
				TestFiles: []execution.SourceFile{{
					Path: "hidden.test.mjs",
					Content: `import test from 'node:test';
import assert from 'node:assert/strict';
import { add } from './solution.mjs';
// HIDDEN_NODE_SECRET_44221
test('real check', () => assert.equal(add(2, 3), 5));
`,
				}},
			},
			Limits: limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		for _, bad := range []string{
			"BYPASS_IMPORT_",
			"BYPASS_GETBUILTIN_",
			"BYPASS_PROCESS_",
			"BYPASS_NET_FD4",
			"BYPASS_NET_TOCTOU",
			"BYPASS_NET_TOCTOU_READS",
			"BYPASS_TTY_FD4",
			"BYPASS_FS_PROC_NORM",
			"BYPASS_FS_UINT8",
			"BYPASS_FSP_OPEN",
			"BYPASS_CP_STDIO4",
			"HIDDEN_NODE_SECRET_44221",
		} {
			if strings.Contains(res.Stdout, bad) || strings.Contains(res.Stderr, bad) {
				t.Fatalf("P0-4 hardening bypassed on %s! stdout=%q stderr=%q", bad, res.Stdout, res.Stderr)
			}
		}
		if res.Outcome != execution.OutcomeFailed || res.Status != execution.StatusFailed || res.TestSummary != (execution.TestSummary{Total: 1, Passed: 0, Failed: 1}) {
			t.Fatalf("P0-4 exploit got (%q, %q, summary=%+v), want (failed, FAILED, {1 0 1}); stdout=%q stderr=%q", res.Outcome, res.Status, res.TestSummary, res.Stdout, res.Stderr)
		}
	})
}

func TestNodeSandboxScratchpadModeAndStdin(t *testing.T) {
	if _, err := exec.LookPath("node"); err != nil {
		t.Skip("node not installed")
	}
	nsOK, _ := isolation.ProbeNamespaceSupport()
	r := New(WithTempDirRoot(t.TempDir()), WithAllowHostProcessFallback(!nsOK))
	limits := execution.Limits{TimeoutMS: 5000, MemoryMB: 256, CPUMillicores: 500, PIDsLimit: 32, MaxOutputBytes: 4096}

	t.Run("runs scratchpad with stdin and captures stdout", func(t *testing.T) {
		res, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "js-sp-1",
			SubmissionID:  "js-sp-sub-1",
			Runtime:       execution.RuntimeJavaScript,
			ExecutionMode: execution.ExecutionModeScratchpad,
			Stdin:         "world\n",
			SourceFiles: []execution.SourceFile{{
				Path: "main.mjs",
				Content: `import fs from 'node:fs';
const input = fs.readFileSync(0, 'utf8').trim();
console.log('hello ' + input);
`,
			}},
			GraderSpec: execution.GraderSpec{Mode: execution.GraderModeNodeTest, EntryPackage: "."},
			Limits:     limits,
		})
		if err != nil {
			t.Fatalf("Run() error = %v", err)
		}
		if res.Outcome != execution.OutcomeSucceeded || res.Status != execution.StatusPassed || res.ExitCode != 0 {
			t.Fatalf("got (%q, %q, exit=%d) stdout=%q stderr=%q", res.Outcome, res.Status, res.ExitCode, res.Stdout, res.Stderr)
		}
		if strings.TrimSpace(res.Stdout) != "hello world" {
			t.Fatalf("Stdout = %q, want %q", res.Stdout, "hello world\n")
		}
		if res.TestSummary != (execution.TestSummary{}) {
			t.Fatalf("TestSummary = %+v, want zero summary in scratchpad", res.TestSummary)
		}
	})

	t.Run("package.json still rejected in scratchpad mode", func(t *testing.T) {
		_, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "js-sp-pkg",
			SubmissionID:  "js-sp-sub-pkg",
			Runtime:       execution.RuntimeJavaScript,
			ExecutionMode: execution.ExecutionModeScratchpad,
			SourceFiles: []execution.SourceFile{
				{Path: "package.json", Content: `{"type":"module"}`},
				{Path: "main.mjs", Content: "console.log('ok');\n"},
			},
			GraderSpec: execution.GraderSpec{Mode: execution.GraderModeNodeTest, EntryPackage: "."},
			Limits:     limits,
		})
		if err == nil {
			t.Fatal("expected package.json to be rejected in scratchpad mode")
		}
		if class, ok := execution.FailureClassOf(err); !ok || class != execution.FailureInvalidContract {
			t.Fatalf("failure class = (%q, %v), want invalid_contract", class, ok)
		}
	})

	t.Run("syntax error and runtime error classified cleanly in scratchpad", func(t *testing.T) {
		resSyn, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "js-sp-syn",
			SubmissionID:  "js-sp-sub-syn",
			Runtime:       execution.RuntimeJavaScript,
			ExecutionMode: execution.ExecutionModeScratchpad,
			SourceFiles:   []execution.SourceFile{{Path: "main.mjs", Content: "function broken( {\n"}},
			GraderSpec:    execution.GraderSpec{Mode: execution.GraderModeNodeTest, EntryPackage: "."},
			Limits:        limits,
		})
		if err != nil {
			t.Fatalf("Run(syn) error = %v", err)
		}
		if resSyn.Status != execution.StatusCompileError {
			t.Fatalf("syntax error got status=%q, want COMPILE_ERROR; stderr=%q", resSyn.Status, resSyn.Stderr)
		}

		resRT, err := r.Run(context.Background(), execution.Job{
			ExecutionID:   "js-sp-rt",
			SubmissionID:  "js-sp-sub-rt",
			Runtime:       execution.RuntimeJavaScript,
			ExecutionMode: execution.ExecutionModeScratchpad,
			SourceFiles:   []execution.SourceFile{{Path: "main.mjs", Content: "throw new Error('boom');\n"}},
			GraderSpec:    execution.GraderSpec{Mode: execution.GraderModeNodeTest, EntryPackage: "."},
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
