// Package isolation provides hardened Linux namespace/rlimit/cgroup v2 process
// execution, symlink-safe ephemeral workspaces, and UTF-8 bounded stream capture
// shared across all Stack Atlas Engine runtime runners.
package isolation

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"stack-atlas-engine/internal/execution"
)

const (
	DefaultTimeoutMS      = 10000
	DefaultMemoryMB       = 256
	DefaultCPUMillicores  = 1000
	DefaultPIDsLimit      = 32
	DefaultMaxOutputBytes = 65536
	MaxOutputBytesLimit   = 262144
	DefaultFSBytesLimit   = uint64(64 * 1024 * 1024)
	MaxPathBytes          = 255
	nprocHeadroom         = uint64(128)
	streamReadChunkBytes  = 32 << 10
	maxResultPipeBytes    = 256 << 10
)

// GenerateNonce generates a 256-bit cryptographically random hex nonce used to
// authenticate out-of-band grader verdicts written to fd=3.
func GenerateNonce() (string, error) {
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("generate verdict nonce: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// RLimitConfig carries per-process POSIX/Linux rlimits enforced inside the sandbox helper.
type RLimitConfig struct {
	CPUSeconds        uint64
	AddressSpaceBytes uint64
	FSizeBytes        uint64
	NProcLimit        uint64
}

// ComputeRLimits computes safe process rlimits from job limits.
func ComputeRLimits(limits execution.Limits, cpuCount int, minAddressSpaceMB int) RLimitConfig {
	wallSec := (limits.TimeoutMS + 999) / 1000
	if wallSec < 1 {
		wallSec = 1
	}
	if cpuCount < 1 {
		cpuCount = 1
	}
	cpuSec := uint64(wallSec*cpuCount + 2)

	asMB := limits.MemoryMB + minAddressSpaceMB
	if asMB < minAddressSpaceMB {
		asMB = minAddressSpaceMB
	}

	var nproc uint64
	if limits.PIDsLimit > 0 {
		if active := countCurrentUIDTasks(); active > 0 {
			nproc = active + uint64(limits.PIDsLimit) + nprocHeadroom
		}
	}

	return RLimitConfig{
		CPUSeconds:        cpuSec,
		AddressSpaceBytes: uint64(asMB) * 1024 * 1024,
		FSizeBytes:        DefaultFSBytesLimit,
		NProcLimit:        nproc,
	}
}

// NormalizeLimits populates sensible defaults and caps MaxOutputBytes to
// MaxOutputBytesLimit (256 KiB per stream).
func NormalizeLimits(l execution.Limits) execution.Limits {
	if l == (execution.Limits{}) {
		return execution.Limits{
			TimeoutMS:      DefaultTimeoutMS,
			MemoryMB:       DefaultMemoryMB,
			CPUMillicores:  DefaultCPUMillicores,
			PIDsLimit:      DefaultPIDsLimit,
			MaxOutputBytes: DefaultMaxOutputBytes,
		}
	}
	if l.MaxOutputBytes > MaxOutputBytesLimit {
		l.MaxOutputBytes = MaxOutputBytesLimit
	}
	return l
}

// ExecuteRequest specifies a single sandboxed command execution.
type ExecuteRequest struct {
	Binary           string
	Args             []string
	WorkDir          string
	SessionDir       string
	BaseTempDir      string
	Env              []string
	Stdin            []byte
	Limits           execution.Limits
	RLimits          RLimitConfig
	Timeout          time.Duration
	UseNamespaces    bool
	ROBindPaths      []string
	CgroupRoot       string
	EnableResultPipe bool
	// ControlPayload, when non-empty, is delivered once over read-only fd=4
	// (closed immediately after writing) so harness nonces and hidden tests
	// never appear in process environment variables (/proc/self/environ).
	ControlPayload []byte
	StdoutConsumer func(io.Reader)
	OnCleanupError func(error)
}

// ExecuteResult captures process termination metadata, bounded streams, and
// optional out-of-band result pipe payload (fd=3).
type ExecuteResult struct {
	ExitCode         int
	Signaled         bool
	SignalName       string
	TimedOut         bool
	DurationMS       int64
	Stdout           string
	Stderr           string
	StdoutTruncated  bool
	StderrTruncated  bool
	ResultPipeOutput []byte
}

// Execute launches a command inside the hardened sandbox helper with optional
// Linux namespaces, per-job tmpfs masking, read-only bind mounts, child
// seccomp-BPF, per-job cgroups v2, rlimits, timeout enforcement, out-of-band
// result pipe (fd=3), and bounded UTF-8 stream collection.
func Execute(ctx context.Context, req ExecuteRequest) (ExecuteResult, error) {
	if err := ctx.Err(); err != nil {
		return ExecuteResult{}, TransientPlatformErr(err)
	}

	cg, err := PrepareJobCgroup(req.CgroupRoot, req.Limits)
	if err != nil {
		return ExecuteResult{}, PermanentPlatformErr(err)
	}
	defer func() {
		if cg != nil {
			if closeErr := cg.Close(); closeErr != nil && req.OnCleanupError != nil {
				req.OnCleanupError(closeErr)
			}
		}
	}()

	cmd := &exec.Cmd{Dir: req.WorkDir}
	if err := configureCommandIsolation(
		cmd,
		req.Binary,
		req.Args,
		req.Env,
		req.RLimits,
		req.UseNamespaces,
		req.SessionDir,
		req.BaseTempDir,
		req.ROBindPaths,
		cg,
	); err != nil {
		return ExecuteResult{}, PermanentPlatformErr(err)
	}
	if len(req.Stdin) > 0 {
		cmd.Stdin = bytes.NewReader(req.Stdin)
	}

	var resultPipeR, resultPipeW *os.File
	var controlPipeR, controlPipeW *os.File
	var devNullPlaceholder *os.File
	closePipes := func() {
		for _, f := range []*os.File{resultPipeW, resultPipeR, controlPipeW, controlPipeR, devNullPlaceholder} {
			if f != nil {
				_ = f.Close()
			}
		}
		resultPipeW, resultPipeR = nil, nil
		controlPipeW, controlPipeR = nil, nil
		devNullPlaceholder = nil
	}

	if req.EnableResultPipe {
		resultPipeR, resultPipeW, err = os.Pipe()
		if err != nil {
			closePipes()
			return ExecuteResult{}, PermanentPlatformErr(fmt.Errorf("create sandbox result pipe: %w", err))
		}
		cmd.ExtraFiles = append(cmd.ExtraFiles, resultPipeW)
	}
	if len(req.ControlPayload) > 0 {
		if !req.EnableResultPipe {
			// Reserve fd=3 with /dev/null so control pipe is always fd=4.
			devNullPlaceholder, err = os.Open(os.DevNull)
			if err != nil {
				closePipes()
				return ExecuteResult{}, PermanentPlatformErr(fmt.Errorf("open devnull placeholder: %w", err))
			}
			cmd.ExtraFiles = append(cmd.ExtraFiles, devNullPlaceholder)
		}
		controlPipeR, controlPipeW, err = os.Pipe()
		if err != nil {
			closePipes()
			return ExecuteResult{}, PermanentPlatformErr(fmt.Errorf("create sandbox control pipe: %w", err))
		}
		cmd.ExtraFiles = append(cmd.ExtraFiles, controlPipeR)
	}

	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		closePipes()
		return ExecuteResult{}, PermanentPlatformErr(fmt.Errorf("attach sandbox stdout pipe: %w", err))
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		closePipes()
		return ExecuteResult{}, PermanentPlatformErr(fmt.Errorf("attach sandbox stderr pipe: %w", err))
	}

	if err := ctx.Err(); err != nil {
		closePipes()
		return ExecuteResult{}, TransientPlatformErr(err)
	}

	timeout := req.Timeout
	if timeout <= 0 {
		timeout = time.Duration(req.Limits.TimeoutMS) * time.Millisecond
	}
	if timeout <= 0 {
		timeout = time.Duration(DefaultTimeoutMS) * time.Millisecond
	}

	execCtx, cancelExec := context.WithTimeout(ctx, timeout)
	defer cancelExec()

	execStart := time.Now()
	if err := cmd.Start(); err != nil {
		closePipes()
		if !req.UseNamespaces && IsNamespaceDeniedErr(err) {
			return ExecuteResult{}, PermanentPlatformErr(err)
		}
		return ExecuteResult{}, PermanentPlatformErr(fmt.Errorf("start sandbox process: %w", err))
	}
	if resultPipeW != nil {
		_ = resultPipeW.Close()
		resultPipeW = nil
	}
	if devNullPlaceholder != nil {
		_ = devNullPlaceholder.Close()
		devNullPlaceholder = nil
	}
	if controlPipeR != nil {
		_ = controlPipeR.Close()
		controlPipeR = nil
	}
	var ctrlWG sync.WaitGroup
	if controlPipeW != nil {
		w := controlPipeW
		controlPipeW = nil
		payload := req.ControlPayload
		ctrlWG.Add(1)
		go func() {
			defer ctrlWG.Done()
			_, _ = w.Write(payload)
			_ = w.Close()
		}()
	}

	watchDone := make(chan struct{})
	var watchWG sync.WaitGroup
	var timedOut atomic.Bool
	var parentCanceled atomic.Bool

	watchWG.Add(1)
	go func() {
		defer watchWG.Done()
		select {
		case <-execCtx.Done():
			if ctx.Err() != nil {
				parentCanceled.Store(true)
			} else {
				timedOut.Store(true)
			}
			KillProcessTree(cmd, cg)
		case <-watchDone:
		}
	}()

	maxOutput := req.Limits.MaxOutputBytes
	if maxOutput <= 0 {
		maxOutput = DefaultMaxOutputBytes
	}

	var stdoutText, stderrText string
	var stdoutTrunc, stderrTrunc bool
	var resultPipeBytes []byte

	var ioWG sync.WaitGroup
	ioWG.Add(2)
	go func() {
		defer ioWG.Done()
		if req.StdoutConsumer != nil {
			req.StdoutConsumer(stdoutPipe)
			return
		}
		stdoutText, stdoutTrunc = ConsumeStream(stdoutPipe, maxOutput)
	}()
	go func() {
		defer ioWG.Done()
		stderrText, stderrTrunc = ConsumeStream(stderrPipe, maxOutput)
	}()
	if resultPipeR != nil {
		ioWG.Add(1)
		go func(r *os.File) {
			defer ioWG.Done()
			defer r.Close()
			lr := io.LimitReader(r, maxResultPipeBytes)
			data, _ := io.ReadAll(lr)
			resultPipeBytes = data
		}(resultPipeR)
		resultPipeR = nil
	}

	ioWG.Wait()
	waitErr := cmd.Wait()
	ctrlWG.Wait()
	close(watchDone)
	watchWG.Wait()

	if parentCanceled.Load() || ctx.Err() != nil {
		return ExecuteResult{}, TransientPlatformErr(ctx.Err())
	}

	durationMS := time.Since(execStart).Milliseconds()
	if durationMS < 0 {
		durationMS = 0
	}

	exitCode, signaled, sigName := ExtractWaitStatus(waitErr, timedOut.Load())
	return ExecuteResult{
		ExitCode:         exitCode,
		Signaled:         signaled,
		SignalName:       sigName,
		TimedOut:         timedOut.Load(),
		DurationMS:       durationMS,
		Stdout:           stdoutText,
		Stderr:           stderrText,
		StdoutTruncated:  stdoutTrunc,
		StderrTruncated:  stderrTrunc,
		ResultPipeOutput: resultPipeBytes,
	}, nil
}

// Workspace manages a fresh ephemeral per-job directory tree.
type Workspace struct {
	SessionDir string
	WorkDir    string
	HomeDir    string
	TmpDir     string
}

// Cleanup deletes the entire ephemeral session directory tree.
func (w *Workspace) Cleanup() error {
	if w == nil || w.SessionDir == "" {
		return nil
	}
	// Restore writable bits on directories if anything inside was chmod'd read-only.
	_ = filepath.WalkDir(w.SessionDir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			_ = os.Chmod(path, 0o700)
		}
		return nil
	})
	return os.RemoveAll(w.SessionDir)
}

// MaterializeWorkspace creates an isolated session directory and writes source
// and test files with strict path and symlink-escape checks.
func MaterializeWorkspace(baseTempDir string, sourceFiles, testFiles []execution.SourceFile) (*Workspace, error) {
	sessionDir, err := os.MkdirTemp(baseTempDir, "stack-atlas-exec-*")
	if err != nil {
		return nil, fmt.Errorf("create sandbox session directory: %w", err)
	}
	ws := &Workspace{
		SessionDir: sessionDir,
		WorkDir:    filepath.Join(sessionDir, "work"),
		HomeDir:    filepath.Join(sessionDir, "env", "home"),
		TmpDir:     filepath.Join(sessionDir, "env", "tmp"),
	}

	cleanupOnErr := true
	defer func() {
		if cleanupOnErr {
			_ = ws.Cleanup()
		}
	}()

	for _, dir := range []string{ws.WorkDir, ws.HomeDir, ws.TmpDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create sandbox directory %s: %w", dir, err)
		}
	}

	for _, f := range sourceFiles {
		if err := WriteWorkspaceFile(ws.WorkDir, f.Path, f.Content); err != nil {
			return nil, err
		}
	}
	for _, f := range testFiles {
		if err := WriteWorkspaceFile(ws.WorkDir, f.Path, f.Content); err != nil {
			return nil, err
		}
	}

	cleanupOnErr = false
	return ws, nil
}

// ValidateJobFiles validates source files, grader test files, and rejects
// learner-provided test filenames and collisions.
func ValidateJobFiles(sourceFiles, testFiles []execution.SourceFile) error {
	seen := make(map[string]struct{}, len(sourceFiles)+len(testFiles))
	for _, f := range sourceFiles {
		if err := ValidateSafeRelativePath(f.Path); err != nil {
			return InvalidContractErr(fmt.Errorf("invalid source file path %q: %w", f.Path, err))
		}
		if execution.IsForbiddenLearnerTestFile(f.Path) {
			return InvalidContractErr(fmt.Errorf("source file path %q matches forbidden test filename pattern", f.Path))
		}
		if _, exists := seen[f.Path]; exists {
			return InvalidContractErr(fmt.Errorf("duplicate file path %q", f.Path))
		}
		seen[f.Path] = struct{}{}
	}
	for _, f := range testFiles {
		if err := ValidateSafeRelativePath(f.Path); err != nil {
			return InvalidContractErr(fmt.Errorf("invalid test file path %q: %w", f.Path, err))
		}
		if _, exists := seen[f.Path]; exists {
			return InvalidContractErr(fmt.Errorf("colliding or duplicate test file path %q", f.Path))
		}
		seen[f.Path] = struct{}{}
	}
	return nil
}

// ValidateSafeRelativePath enforces UTF-8, length, character, and traversal rules.
func ValidateSafeRelativePath(p string) error {
	if !utf8.ValidString(p) {
		return fmt.Errorf("path must be valid UTF-8")
	}
	runeCount := utf8.RuneCountInString(p)
	if len(p) == 0 || len(p) > MaxPathBytes || runeCount == 0 || runeCount > MaxPathBytes {
		return fmt.Errorf("path length must be 1..%d UTF-8 bytes/characters", MaxPathBytes)
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") {
		return fmt.Errorf("path must be relative without leading or trailing slash")
	}
	for _, r := range p {
		if r == '\\' || r == ':' || r == 0 || r < 0x20 || r == 0x7f || unicode.IsControl(r) {
			return fmt.Errorf("path contains forbidden character")
		}
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("path contains forbidden segment %q", seg)
		}
	}
	cleaned := filepath.Clean(filepath.FromSlash(p))
	if !filepath.IsLocal(cleaned) {
		return fmt.Errorf("path escapes workspace root")
	}
	return nil
}

// ValidateEntryPackage validates grader_spec.entry_package against injection,
// invalid UTF-8, traversal, and empty path segments (e.g. "a//b").
func ValidateEntryPackage(pkg string) error {
	if !utf8.ValidString(pkg) {
		return fmt.Errorf("entry_package must be valid UTF-8")
	}
	runeCount := utf8.RuneCountInString(pkg)
	if len(pkg) == 0 || len(pkg) > MaxPathBytes || runeCount == 0 || runeCount > MaxPathBytes {
		return fmt.Errorf("entry_package length must be 1..%d UTF-8 bytes/characters", MaxPathBytes)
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
		if seg == "" || seg == ".." {
			return fmt.Errorf("entry_package %q contains forbidden segment %q", pkg, seg)
		}
		if seg == "." && i > 0 {
			return fmt.Errorf("entry_package %q contains interior '.' segment", pkg)
		}
	}
	if pkg == "." || pkg == "./..." {
		return nil
	}
	trimmed := strings.TrimPrefix(pkg, "./")
	trimmed = strings.TrimSuffix(trimmed, "/...")
	if trimmed == "" || !filepath.IsLocal(filepath.FromSlash(trimmed)) {
		return fmt.Errorf("entry_package %q must resolve inside workspace", pkg)
	}
	return nil
}

// WriteWorkspaceFile writes a single file inside workDir while verifying that
// no parent component or target path is a symlink escaping workDir.
func WriteWorkspaceFile(workDir, relSlashPath, content string) error {
	relPath := filepath.FromSlash(relSlashPath)
	if !filepath.IsLocal(relPath) {
		return InvalidContractErr(fmt.Errorf("path %q escapes workspace", relSlashPath))
	}

	targetPath := filepath.Join(workDir, relPath)
	parentDir := filepath.Dir(targetPath)

	if err := mkdirAllNoSymlink(workDir, parentDir); err != nil {
		return err
	}
	if err := AssertWithinRoot(workDir, parentDir); err != nil {
		return InvalidContractErr(err)
	}

	if info, err := os.Lstat(targetPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return InvalidContractErr(fmt.Errorf("target path %q is a symlink", relSlashPath))
		}
		return InvalidContractErr(fmt.Errorf("target path %q already exists", relSlashPath))
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("stat target %q: %w", relSlashPath, err)
	}

	f, err := os.OpenFile(targetPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("open workspace file %q: %w", relSlashPath, err)
	}
	_, writeErr := io.WriteString(f, content)
	closeErr := f.Close()
	if writeErr != nil {
		return fmt.Errorf("write workspace file %q: %w", relSlashPath, writeErr)
	}
	if closeErr != nil {
		return fmt.Errorf("close workspace file %q: %w", relSlashPath, closeErr)
	}
	return nil
}

func mkdirAllNoSymlink(rootDir, targetDir string) error {
	rel, err := filepath.Rel(rootDir, targetDir)
	if err != nil || (!filepath.IsLocal(rel) && rel != ".") {
		return InvalidContractErr(fmt.Errorf("directory %q escapes workspace root", targetDir))
	}
	if rel == "." {
		return nil
	}
	cur := rootDir
	for _, seg := range strings.Split(rel, string(filepath.Separator)) {
		cur = filepath.Join(cur, seg)
		info, err := os.Lstat(cur)
		if errors.Is(err, os.ErrNotExist) {
			if mkErr := os.Mkdir(cur, 0o700); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
				return fmt.Errorf("mkdir %s: %w", cur, mkErr)
			}
			continue
		}
		if err != nil {
			return fmt.Errorf("lstat %s: %w", cur, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return InvalidContractErr(fmt.Errorf("symlink detected in workspace path %q", cur))
		}
		if !info.IsDir() {
			return InvalidContractErr(fmt.Errorf("non-directory parent component %q", cur))
		}
	}
	return nil
}

// AssertWithinRoot confirms that candidate resolves inside rootDir after symlink resolution.
func AssertWithinRoot(rootDir, candidate string) error {
	evalRoot, err := filepath.EvalSymlinks(rootDir)
	if err != nil {
		return fmt.Errorf("resolve workspace root: %w", err)
	}
	evalCand, err := filepath.EvalSymlinks(candidate)
	if err != nil {
		return fmt.Errorf("resolve path %q: %w", candidate, err)
	}
	rel, err := filepath.Rel(evalRoot, evalCand)
	if err != nil {
		return fmt.Errorf("path escapes workspace root: %w", err)
	}
	if rel != "." && !filepath.IsLocal(rel) {
		return fmt.Errorf("resolved path escapes workspace root")
	}
	return nil
}

// BoundedUTF8Buffer accumulates stream output up to limit bytes and truncates
// cleanly on UTF-8 rune boundaries.
type BoundedUTF8Buffer struct {
	limit     int
	buf       []byte
	truncated bool
}

// NewBoundedUTF8Buffer constructs a BoundedUTF8Buffer capped at limit bytes.
func NewBoundedUTF8Buffer(limit int) *BoundedUTF8Buffer {
	if limit < 0 {
		limit = 0
	}
	return &BoundedUTF8Buffer{limit: limit}
}

func (b *BoundedUTF8Buffer) Write(p []byte) (int, error) {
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

func (b *BoundedUTF8Buffer) WriteString(s string) {
	_, _ = b.Write([]byte(s))
}

func (b *BoundedUTF8Buffer) MarkTruncated() {
	b.truncated = true
}

func (b *BoundedUTF8Buffer) Result() (string, bool) {
	if len(b.buf) == 0 {
		return "", b.truncated
	}
	data := b.buf
	if b.truncated {
		for len(data) > 0 && !utf8.Valid(data) {
			if utf8.FullRune(data) {
				break
			}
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
			out = TrimToValidUTF8Bytes(out, b.limit)
			b.truncated = true
		}
	}
	return out, b.truncated
}

// TrimToValidUTF8Bytes trims s to at most maxBytes without splitting a UTF-8 rune.
func TrimToValidUTF8Bytes(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// ConsumeStream drains r into a BoundedUTF8Buffer capped at maxOutputBytes.
func ConsumeStream(r io.Reader, maxOutputBytes int) (string, bool) {
	buf := NewBoundedUTF8Buffer(maxOutputBytes)
	tmp := make([]byte, streamReadChunkBytes)
	for {
		n, err := r.Read(tmp)
		if n > 0 {
			_, _ = buf.Write(tmp[:n])
		}
		if err != nil {
			break
		}
	}
	return buf.Result()
}

// ReadLineBounded reads a single '\n'-terminated line up to maxBytes without
// buffering unbounded memory if a line lacks newlines.
func ReadLineBounded(br *bufio.Reader, maxBytes int) ([]byte, bool, error) {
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

// SanitizedBaseEnv creates a minimal stripped environment containing only PATH,
// HOME, and TMPDIR (zero host/cloud secrets).
func SanitizedBaseEnv(binaryPath, homeDir, tmpDir string) []string {
	binDir := filepath.Dir(binaryPath)
	pathVal := "/usr/local/bin:/usr/bin:/bin"
	if binDir != "" && binDir != "." && !strings.Contains(pathVal, binDir) {
		pathVal = binDir + ":" + pathVal
	}
	return []string{
		"PATH=" + pathVal,
		"HOME=" + homeDir,
		"TMPDIR=" + tmpDir,
		"LC_ALL=C.UTF-8",
		"LANG=C.UTF-8",
	}
}

// InvalidContractErr wraps cause as FailureInvalidContract.
func InvalidContractErr(cause error) error {
	wrapped, err := execution.NewFailureError(execution.FailureInvalidContract, cause)
	if err != nil {
		return cause
	}
	return wrapped
}

// TransientPlatformErr wraps cause as FailureTransientPlatform.
func TransientPlatformErr(cause error) error {
	wrapped, err := execution.NewFailureError(execution.FailureTransientPlatform, cause)
	if err != nil {
		return cause
	}
	return wrapped
}

// PermanentPlatformErr wraps cause as FailurePermanentPlatform.
func PermanentPlatformErr(cause error) error {
	wrapped, err := execution.NewFailureError(execution.FailurePermanentPlatform, cause)
	if err != nil {
		return cause
	}
	return wrapped
}
