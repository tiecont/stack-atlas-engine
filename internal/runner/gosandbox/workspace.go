package gosandbox

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"unicode"
	"unicode/utf8"

	"stack-atlas-engine/internal/execution"
)

const (
	defaultTimeoutMS      = 10000
	defaultMemoryMB       = 256
	defaultCPUMillicores  = 1000
	defaultPIDsLimit      = 32
	defaultMaxOutputBytes = 65536
	maxPathBytes          = 255
)

type workspace struct {
	sessionDir string
	workDir    string
	homeDir    string
	gopathDir  string
	gocacheDir string
	gomodDir   string
	tmpDir     string
}

func (w *workspace) cleanup() error {
	if w == nil || w.sessionDir == "" {
		return nil
	}
	return os.RemoveAll(w.sessionDir)
}

func normalizeLimits(l execution.Limits) execution.Limits {
	if l == (execution.Limits{}) {
		return execution.Limits{
			TimeoutMS:      defaultTimeoutMS,
			MemoryMB:       defaultMemoryMB,
			CPUMillicores:  defaultCPUMillicores,
			PIDsLimit:      defaultPIDsLimit,
			MaxOutputBytes: defaultMaxOutputBytes,
		}
	}
	return l
}

func validateJobForGo(job execution.Job) (string, execution.Limits, error) {
	if err := job.Validate(); err != nil {
		return "", execution.Limits{}, invalidContractErr(err)
	}
	if job.Runtime != "go" {
		return "", execution.Limits{}, invalidContractErr(fmt.Errorf("unsupported runtime %q for gosandbox", job.Runtime))
	}
	if job.GraderSpec.Mode != "" && job.GraderSpec.Mode != "go_test" {
		return "", execution.Limits{}, invalidContractErr(fmt.Errorf("unsupported grader mode %q", job.GraderSpec.Mode))
	}

	seen := make(map[string]struct{}, len(job.SourceFiles)+len(job.GraderSpec.TestFiles))
	for _, f := range job.SourceFiles {
		if err := validateSafeRelativePath(f.Path); err != nil {
			return "", execution.Limits{}, invalidContractErr(fmt.Errorf("invalid source file path %q: %w", f.Path, err))
		}
		if _, exists := seen[f.Path]; exists {
			return "", execution.Limits{}, invalidContractErr(fmt.Errorf("duplicate file path %q", f.Path))
		}
		seen[f.Path] = struct{}{}
	}
	for _, f := range job.GraderSpec.TestFiles {
		if err := validateSafeRelativePath(f.Path); err != nil {
			return "", execution.Limits{}, invalidContractErr(fmt.Errorf("invalid test file path %q: %w", f.Path, err))
		}
		if _, exists := seen[f.Path]; exists {
			return "", execution.Limits{}, invalidContractErr(fmt.Errorf("colliding or duplicate test file path %q", f.Path))
		}
		seen[f.Path] = struct{}{}
	}

	entryPkg := job.GraderSpec.EntryPackage
	if entryPkg == "" {
		entryPkg = "."
	}
	if err := validateEntryPackage(entryPkg); err != nil {
		return "", execution.Limits{}, invalidContractErr(err)
	}

	return entryPkg, normalizeLimits(job.Limits), nil
}

func validateSafeRelativePath(p string) error {
	if len(p) == 0 || len(p) > maxPathBytes {
		return fmt.Errorf("path length must be 1..%d bytes", maxPathBytes)
	}
	if !utf8.ValidString(p) {
		return fmt.Errorf("path must be valid UTF-8")
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") {
		return fmt.Errorf("path must be relative without leading or trailing slash")
	}
	for i := 0; i < len(p); i++ {
		b := p[i]
		if b == '\\' || b == ':' || b == 0 || b < 0x20 || b == 0x7f {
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

func validateEntryPackage(pkg string) error {
	if len(pkg) == 0 || len(pkg) > maxPathBytes {
		return fmt.Errorf("entry_package length must be 1..%d bytes", maxPathBytes)
	}
	if strings.HasPrefix(pkg, "/") || strings.HasPrefix(pkg, "-") {
		return fmt.Errorf("entry_package %q must not start with '/' or '-'", pkg)
	}
	for _, r := range pkg {
		if unicode.IsSpace(r) || r == '\\' || r == ':' || r == 0 || r < 0x20 || r == 0x7f || unicode.IsControl(r) {
			return fmt.Errorf("entry_package %q contains forbidden character", pkg)
		}
	}
	for _, seg := range strings.Split(pkg, "/") {
		if seg == "" || seg == ".." {
			return fmt.Errorf("entry_package %q contains forbidden segment %q", pkg, seg)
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

func resolveEntryPackage(workDir, rawEntryPkg string) (string, error) {
	if rawEntryPkg == "." || rawEntryPkg == "./..." {
		return rawEntryPkg, nil
	}
	localPkg := rawEntryPkg
	if !strings.HasPrefix(localPkg, "./") {
		localPkg = "./" + localPkg
	}
	relDir := strings.TrimPrefix(localPkg, "./")
	relDir = strings.TrimSuffix(relDir, "/...")
	targetDir := filepath.Join(workDir, filepath.FromSlash(relDir))
	info, err := os.Stat(targetDir)
	if err != nil || !info.IsDir() {
		return "", invalidContractErr(fmt.Errorf("entry_package %q directory does not exist in workspace", rawEntryPkg))
	}
	if err := assertWithinRoot(workDir, targetDir); err != nil {
		return "", invalidContractErr(err)
	}
	return localPkg, nil
}

func materializeWorkspace(baseTempDir, stdlibCacheDir string, job execution.Job) (*workspace, error) {
	sessionDir, err := os.MkdirTemp(baseTempDir, "stack-atlas-exec-*")
	if err != nil {
		return nil, fmt.Errorf("create sandbox session directory: %w", err)
	}

	ws := &workspace{
		sessionDir: sessionDir,
		workDir:    filepath.Join(sessionDir, "work"),
		homeDir:    filepath.Join(sessionDir, "env", "home"),
		gopathDir:  filepath.Join(sessionDir, "env", "gopath"),
		gocacheDir: filepath.Join(sessionDir, "env", "gocache"),
		gomodDir:   filepath.Join(sessionDir, "env", "gomodcache"),
		tmpDir:     filepath.Join(sessionDir, "env", "tmp"),
	}

	cleanupOnErr := true
	defer func() {
		if cleanupOnErr {
			_ = ws.cleanup()
		}
	}()

	for _, dir := range []string{ws.workDir, ws.homeDir, ws.gopathDir, ws.gocacheDir, ws.gomodDir, ws.tmpDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create sandbox directory %s: %w", dir, err)
		}
	}

	if stdlibCacheDir != "" {
		if err := copyDirIsolated(stdlibCacheDir, ws.gocacheDir); err != nil {
			return nil, fmt.Errorf("seed sandbox gocache: %w", err)
		}
	}

	for _, f := range job.SourceFiles {
		if err := writeWorkspaceFile(ws.workDir, f.Path, f.Content); err != nil {
			return nil, err
		}
	}
	for _, f := range job.GraderSpec.TestFiles {
		if err := writeWorkspaceFile(ws.workDir, f.Path, f.Content); err != nil {
			return nil, err
		}
	}

	cleanupOnErr = false
	return ws, nil
}

func writeWorkspaceFile(workDir, relSlashPath, content string) error {
	relPath := filepath.FromSlash(relSlashPath)
	if !filepath.IsLocal(relPath) {
		return invalidContractErr(fmt.Errorf("path %q escapes workspace", relSlashPath))
	}

	targetPath := filepath.Join(workDir, relPath)
	parentDir := filepath.Dir(targetPath)

	// Walk every path segment under workDir to reject symlinks before writing.
	if err := mkdirAllNoSymlink(workDir, parentDir); err != nil {
		return err
	}
	if err := assertWithinRoot(workDir, parentDir); err != nil {
		return invalidContractErr(err)
	}

	if info, err := os.Lstat(targetPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return invalidContractErr(fmt.Errorf("target path %q is a symlink", relSlashPath))
		}
		return invalidContractErr(fmt.Errorf("target path %q already exists", relSlashPath))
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
	if err != nil || !filepath.IsLocal(rel) && rel != "." {
		return invalidContractErr(fmt.Errorf("directory %q escapes workspace root", targetDir))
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
			return invalidContractErr(fmt.Errorf("symlink detected in workspace path %q", cur))
		}
		if !info.IsDir() {
			return invalidContractErr(fmt.Errorf("non-directory parent component %q", cur))
		}
	}
	return nil
}

func assertWithinRoot(rootDir, candidate string) error {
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

func copyDirIsolated(srcDir, dstDir string) error {
	return filepath.WalkDir(srcDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("unexpected symlink in stdlib cache: %s", path)
		}
		rel, err := filepath.Rel(srcDir, path)
		if err != nil {
			return err
		}
		if rel == "." {
			return nil
		}
		target := filepath.Join(dstDir, rel)
		if d.IsDir() {
			return os.MkdirAll(target, 0o700)
		}
		srcFile, err := os.Open(path)
		if err != nil {
			return err
		}
		defer srcFile.Close()

		dstFile, err := os.OpenFile(target, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(dstFile, srcFile)
		closeErr := dstFile.Close()
		if copyErr != nil {
			return copyErr
		}
		return closeErr
	})
}

func buildStdlibCache(ctx context.Context, goBinary, baseTempDir, cacheDir string) error {
	workDir, err := os.MkdirTemp(baseTempDir, "stack-atlas-warm-*")
	if err != nil {
		return fmt.Errorf("create stdlib warm dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(workDir) }()

	if err := os.MkdirAll(cacheDir, 0o700); err != nil {
		return fmt.Errorf("create stdlib cache dir: %w", err)
	}
	tmpDir := filepath.Join(workDir, "tmp")
	homeDir := filepath.Join(workDir, "home")
	gopathDir := filepath.Join(workDir, "gopath")
	for _, d := range []string{tmpDir, homeDir, gopathDir} {
		if err := os.MkdirAll(d, 0o700); err != nil {
			return err
		}
	}

	if err := os.WriteFile(filepath.Join(workDir, "go.mod"), []byte("module stackatlas.local/warmup\n\ngo 1.22\n"), 0o600); err != nil {
		return err
	}
	warmTest := `package warmup

import (
	_ "bufio"
	_ "bytes"
	_ "context"
	_ "encoding/json"
	_ "errors"
	_ "fmt"
	_ "io"
	_ "math"
	_ "net"
	_ "os"
	_ "os/exec"
	_ "reflect"
	_ "regexp"
	_ "slices"
	_ "sort"
	_ "strconv"
	_ "strings"
	_ "sync"
	"testing"
	_ "time"
	_ "unicode/utf8"
)

func TestWarmup(t *testing.T) {}
`
	if err := os.WriteFile(filepath.Join(workDir, "warmup_test.go"), []byte(warmTest), 0o600); err != nil {
		return err
	}

	cmd := exec.CommandContext(ctx, goBinary, "test", "-c", "-o", filepath.Join(tmpDir, "warmup.test"), ".")
	cmd.Dir = workDir
	cmd.Env = sanitizedGoEnv(goBinary, homeDir, gopathDir, cacheDir, filepath.Join(workDir, "gomod"), tmpDir, 256, 1)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("warm stdlib gocache: %w: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}
