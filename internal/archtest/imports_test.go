package archtest

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const module = "github.com/dipjyotimetia/typhon"

// pkg is the part of `go list -json` output the rules read.
type pkg struct {
	ImportPath   string
	Imports      []string // direct imports of the non-test files
	Deps         []string // every package the non-test files link, transitively
	TestImports  []string
	XTestImports []string
}

// loadPackages lists every package of the module once.
func loadPackages(t *testing.T) map[string]pkg {
	t.Helper()
	goBin, err := exec.LookPath("go")
	if err != nil {
		t.Skip("go command not on PATH")
	}
	cmd := exec.Command(goBin, "list", "-json", module+"/...")
	out, err := cmd.Output()
	if err == nil {
		touchSources(t, cmd)
	}
	if err != nil {
		if ee, ok := errors.AsType[*exec.ExitError](err); ok {
			t.Fatalf("go list: %v\n%s", err, ee.Stderr)
		}
		t.Fatalf("go list: %v", err)
	}
	pkgs := map[string]pkg{}
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var p pkg
		if err := dec.Decode(&p); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			t.Fatalf("decode go list output: %v", err)
		}
		pkgs[p.ImportPath] = p
	}
	if len(pkgs) == 0 {
		t.Fatal("go list returned no packages")
	}
	return pkgs
}

// touchSources reads the module's directories and stats go.mod, go.sum and
// every .go file, so the Go test cache counts the source tree as an input
// of this test. The tree is otherwise read only by the go list child
// process, which the cache does not see: after a forbidden import was
// added, `go test ./...` reported a cached pass.
func touchSources(t *testing.T, list *exec.Cmd) {
	t.Helper()
	modOut, err := exec.Command(list.Path, "env", "GOMOD").Output()
	if err != nil {
		t.Fatalf("go env GOMOD: %v", err)
	}
	root := filepath.Dir(strings.TrimSpace(string(modOut)))
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("stat go.mod: %v", err)
	}
	_, _ = os.Stat(filepath.Join(root, "go.sum"))
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path == root {
				return nil
			}
			name := d.Name()
			// The directories go list skips, and nested modules.
			if name == "testdata" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_") {
				return filepath.SkipDir
			}
			if _, err := os.Stat(filepath.Join(path, "go.mod")); err == nil {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(path, ".go") {
			_, err := os.Stat(path)
			return err
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk module: %v", err)
	}
}

// under reports whether path is prefix or a package below it.
func under(path, prefix string) bool {
	return path == prefix || strings.HasPrefix(path, prefix+"/")
}

// engineCore are the engine packages that must stay free of protocol
// clients and of the layers above them, so the scheduler, interpreter,
// recorder and verdict can be reused by any worker.
var engineCore = []string{
	"internal/engine/scheduler",
	"internal/engine/interp",
	"internal/engine/record",
	"internal/engine/verdict",
	"internal/engine/slo",
	"internal/engine/port",
	"internal/engine/opmeta",
}

// TestDependencyRules checks the package dependency rules. Each rule names
// whether it reads direct imports or the transitive dependency set.
//
// Direct, not transitive, for net/http and gRPC: the generated gRPC stubs
// in gen/go (adapter/v1, worker/v1) link both, and the engine needs those
// message types. The rule is that engine code itself does not use them.
func TestDependencyRules(t *testing.T) {
	pkgs := loadPackages(t)

	type rule struct {
		name string
		// from selects the packages the rule applies to.
		from func(path string) bool
		// transitive checks Deps instead of Imports.
		transitive bool
		// forbidden reports whether an import breaks the rule.
		forbidden func(from, imp string) bool
	}
	isCore := func(p string) bool {
		return slices.ContainsFunc(engineCore, func(c string) bool { return p == module+"/"+c })
	}
	rules := []rule{
		{
			name: "engine core does not import net/http or gRPC",
			from: isCore,
			forbidden: func(_, imp string) bool {
				return imp == "net/http" || under(imp, "google.golang.org/grpc")
			},
		},
		{
			name:       "engine core does not link adapters, the controller or the CLI",
			from:       isCore,
			transitive: true,
			forbidden: func(_, imp string) bool {
				return under(imp, module+"/internal/adapters") ||
					under(imp, module+"/internal/controller") ||
					under(imp, module+"/internal/cli")
			},
		},
		{
			name: "adapters import only engine/port and engine/opmeta from the engine",
			from: func(p string) bool { return under(p, module+"/internal/adapters") },
			forbidden: func(_, imp string) bool {
				return under(imp, module+"/internal/engine") &&
					imp != module+"/internal/engine/port" &&
					imp != module+"/internal/engine/opmeta"
			},
		},
		{
			name: "only internal/cli imports internal/controller",
			from: func(p string) bool {
				return p != module+"/internal/cli" && !under(p, module+"/internal/controller")
			},
			forbidden: func(_, imp string) bool { return under(imp, module+"/internal/controller") },
		},
		{
			name: "pkg imports from internal only canonical, compiler and plantoken",
			from: func(p string) bool { return under(p, module+"/pkg") },
			forbidden: func(_, imp string) bool {
				return under(imp, module+"/internal") &&
					imp != module+"/internal/canonical" &&
					imp != module+"/internal/compiler" &&
					imp != module+"/internal/plantoken"
			},
		},
		{
			name:       "the provisioner does not link the run loop or any adapter",
			from:       func(p string) bool { return p == module+"/internal/provisioner" },
			transitive: true,
			forbidden: func(_, imp string) bool {
				return under(imp, module+"/internal/adapters") || under(imp, module+"/internal/engine/run")
			},
		},
	}

	for _, r := range rules {
		t.Run(r.name, func(t *testing.T) {
			matched := 0
			for _, path := range sortedKeys(pkgs) {
				if !r.from(path) {
					continue
				}
				matched++
				p := pkgs[path]
				imps := p.Imports
				if r.transitive {
					imps = p.Deps
				}
				for _, imp := range imps {
					if r.forbidden(path, imp) {
						t.Errorf("%s imports %s", strings.TrimPrefix(path, module+"/"), imp)
					}
				}
			}
			if matched == 0 {
				t.Fatal("the rule matched no package; update it after a move or rename")
			}
		})
	}
}

// TestOnlyCLIImportsControllerInTests extends the controller rule to test
// files: tests of other packages must not reach into the controller either.
func TestOnlyCLIImportsControllerInTests(t *testing.T) {
	pkgs := loadPackages(t)
	for _, path := range sortedKeys(pkgs) {
		if path == module+"/internal/cli" || under(path, module+"/internal/controller") {
			continue
		}
		p := pkgs[path]
		for _, imp := range append(slices.Clone(p.TestImports), p.XTestImports...) {
			if under(imp, module+"/internal/controller") {
				t.Errorf("tests of %s import %s", strings.TrimPrefix(path, module+"/"), imp)
			}
		}
	}
}

func sortedKeys(m map[string]pkg) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}
