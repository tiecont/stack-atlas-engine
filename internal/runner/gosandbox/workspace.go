package gosandbox

import (
	"context"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"stack-atlas-engine/internal/execution"
	"stack-atlas-engine/internal/runner/isolation"
)

type workspace struct {
	base       *isolation.Workspace
	sessionDir string
	workDir    string
	homeDir    string
	gopathDir  string
	gocacheDir string
	gomodDir   string
	buildDir   string
	tmpDir     string
}

func (w *workspace) cleanup() error {
	if w == nil {
		return nil
	}
	if w.base != nil {
		return w.base.Cleanup()
	}
	if w.sessionDir == "" {
		return nil
	}
	return os.RemoveAll(w.sessionDir)
}

func validateJobForGo(job execution.Job) (string, execution.Limits, error) {
	if err := job.Validate(); err != nil {
		return "", execution.Limits{}, isolation.InvalidContractErr(err)
	}
	if job.Runtime != execution.RuntimeGo {
		return "", execution.Limits{}, isolation.InvalidContractErr(fmt.Errorf("unsupported runtime %q for gosandbox", job.Runtime))
	}
	if job.GraderSpec.Mode != "" && job.GraderSpec.Mode != execution.GraderModeGoTest {
		return "", execution.Limits{}, isolation.InvalidContractErr(fmt.Errorf("unsupported grader mode %q", job.GraderSpec.Mode))
	}
	if err := isolation.ValidateJobFiles(job.SourceFiles, job.GraderSpec.TestFiles); err != nil {
		return "", execution.Limits{}, err
	}
	if err := validateLearnerGoSources(job.SourceFiles); err != nil {
		return "", execution.Limits{}, isolation.InvalidContractErr(err)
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

// validateLearnerGoSources enforces static pre-compilation security invariants:
//   - Rejects //go:embed, //go:linkname, and //go:cgo_* compiler directives in
//     learner .go files (blocking hidden test embedding and runtime tampering).
//   - Rejects `replace` directives in learner go.mod files (blocking arbitrary
//     local filesystem module imports).
func validateLearnerGoSources(sourceFiles []execution.SourceFile) error {
	fset := token.NewFileSet()
	for _, f := range sourceFiles {
		base := filepath.Base(f.Path)
		if base == "go.mod" {
			if err := validateGoModNoReplace(f.Path, f.Content); err != nil {
				return err
			}
			continue
		}
		if !strings.HasSuffix(base, ".go") {
			continue
		}
		// Raw line scan catches directives even when a file also contains syntax errors.
		for _, line := range strings.Split(f.Content, "\n") {
			trimmed := strings.TrimSpace(line)
			if isForbiddenGoDirective(trimmed) {
				return fmt.Errorf("source file %q contains forbidden Go compiler directive", f.Path)
			}
		}
		// AST comment scan catches directives inside parsed comment groups.
		if parsed, err := parser.ParseFile(fset, f.Path, f.Content, parser.ParseComments); err == nil {
			for _, cg := range parsed.Comments {
				for _, c := range cg.List {
					if isForbiddenGoDirective(strings.TrimSpace(c.Text)) {
						return fmt.Errorf("source file %q contains forbidden Go compiler directive", f.Path)
					}
				}
			}
		}
	}
	return nil
}

func isForbiddenGoDirective(comment string) bool {
	return strings.HasPrefix(comment, "//go:embed") ||
		strings.HasPrefix(comment, "//go:linkname") ||
		strings.HasPrefix(comment, "//go:cgo_")
}

func validateGoModNoReplace(filePath, content string) error {
	for _, rawLine := range strings.Split(content, "\n") {
		line := rawLine
		if idx := strings.Index(line, "//"); idx >= 0 {
			line = line[:idx]
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if trimmed == "replace" ||
			strings.HasPrefix(trimmed, "replace ") ||
			strings.HasPrefix(trimmed, "replace\t") ||
			strings.HasPrefix(trimmed, "replace(") {
			return fmt.Errorf("source file %q contains forbidden go.mod replace directive", filePath)
		}
	}
	return nil
}

func resolveEntryPackage(workDir, rawEntryPkg string) (string, string, error) {
	if rawEntryPkg == "." || rawEntryPkg == "./..." {
		return rawEntryPkg, workDir, nil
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
		return "", "", isolation.InvalidContractErr(fmt.Errorf("entry_package %q directory does not exist in workspace", rawEntryPkg))
	}
	if err := isolation.AssertWithinRoot(workDir, targetDir); err != nil {
		return "", "", isolation.InvalidContractErr(err)
	}
	return localPkg, targetDir, nil
}

// hasMainPackage reports whether dir contains at least one non-test Go file
// declaring `package main` (or a file with a syntax error that should be
// diagnosed by the Go compiler rather than rejected up front).
func hasMainPackage(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	fset := token.NewFileSet()
	sawGoFile := false
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") || strings.HasSuffix(entry.Name(), "_test.go") {
			continue
		}
		sawGoFile = true
		fullPath := filepath.Join(dir, entry.Name())
		parsed, parseErr := parser.ParseFile(fset, fullPath, nil, parser.PackageClauseOnly)
		if parseErr != nil {
			// Delegate syntax errors to `go build` for accurate compiler diagnostics.
			return true
		}
		if parsed.Name != nil && parsed.Name.Name == "main" {
			return true
		}
	}
	return !sawGoFile
}

// isArchiveFile reports whether filePath starts with the Unix ar/Go archive
// header (`!<arch>\n`), which `go build -o` emits for non-main packages.
func isArchiveFile(filePath string) bool {
	f, err := os.Open(filePath)
	if err != nil {
		return false
	}
	defer f.Close()
	var hdr [8]byte
	n, _ := io.ReadFull(f, hdr[:])
	return n >= 8 && string(hdr[:8]) == "!<arch>\n"
}

func materializeWorkspace(baseTempDir, stdlibCacheDir string, job execution.Job) (*workspace, error) {
	base, err := isolation.MaterializeWorkspace(baseTempDir, job.SourceFiles, job.GraderSpec.TestFiles)
	if err != nil {
		return nil, err
	}

	ws := &workspace{
		base:       base,
		sessionDir: base.SessionDir,
		workDir:    base.WorkDir,
		homeDir:    base.HomeDir,
		gopathDir:  filepath.Join(base.SessionDir, "env", "gopath"),
		gocacheDir: filepath.Join(base.SessionDir, "env", "gocache"),
		gomodDir:   filepath.Join(base.SessionDir, "env", "gomodcache"),
		buildDir:   filepath.Join(base.SessionDir, "env", "build"),
		tmpDir:     base.TmpDir,
	}

	cleanupOnErr := true
	defer func() {
		if cleanupOnErr {
			_ = ws.cleanup()
		}
	}()

	for _, dir := range []string{ws.gopathDir, ws.gocacheDir, ws.gomodDir, ws.buildDir} {
		if err := os.MkdirAll(dir, 0o700); err != nil {
			return nil, fmt.Errorf("create sandbox directory %s: %w", dir, err)
		}
	}

	if stdlibCacheDir != "" {
		if err := seedGoCacheOverlay(stdlibCacheDir, ws.gocacheDir); err != nil {
			return nil, fmt.Errorf("seed sandbox gocache: %w", err)
		}
	}

	cleanupOnErr = false
	return ws, nil
}

// removeTestFilesFromWorkDir removes all *_test.go files from ws.workDir after
// Phase 1 compilation so compiled learner code in Phase 2 cannot read hidden
// grader test sources or the injected harness source.
func removeTestFilesFromWorkDir(workDir string) error {
	return filepath.WalkDir(workDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return walkErr
		}
		if strings.HasSuffix(d.Name(), "_test.go") {
			if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
		return nil
	})
}

func seedGoCacheOverlay(srcDir, dstDir string) error {
	absSrc, err := filepath.Abs(srcDir)
	if err != nil {
		return err
	}
	return filepath.WalkDir(absSrc, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("unexpected symlink in stdlib cache: %s", path)
		}
		rel, err := filepath.Rel(absSrc, path)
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
		base := d.Name()
		if base == "README" || base == "trim.txt" {
			return copySingleFile(path, target)
		}
		if err := os.Symlink(path, target); err != nil {
			return copySingleFile(path, target)
		}
		return nil
	})
}

func copySingleFile(srcPath, dstPath string) error {
	srcFile, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer srcFile.Close()

	dstFile, err := os.OpenFile(dstPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(dstFile, srcFile)
	closeErr := dstFile.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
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

	_ = filepath.WalkDir(cacheDir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil || d.IsDir() {
			return nil
		}
		_ = os.Chmod(path, 0o444)
		return nil
	})
	return nil
}
