package main

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"example.com/backend/dev/checknoskip/testevents"
)

type listedPkg struct {
	ImportPath   string   `json:"ImportPath"`
	Dir          string   `json:"Dir"`
	GoFiles      []string `json:"GoFiles"`
	TestGoFiles  []string `json:"TestGoFiles"`
	XTestGoFiles []string `json:"XTestGoFiles"`
}

func (p listedPkg) allFiles() []string {
	files := make([]string, 0, len(p.GoFiles)+len(p.TestGoFiles)+len(p.XTestGoFiles))
	files = append(files, p.GoFiles...)
	files = append(files, p.TestGoFiles...)
	files = append(files, p.XTestGoFiles...)
	slices.Sort(files)
	return files
}

func (p listedPkg) hasTests() bool {
	return len(p.TestGoFiles) > 0 || len(p.XTestGoFiles) > 0
}

type cliOptions struct {
	dir      string
	shard    string
	testArgs []string
}

type moduleRun struct {
	dir      string
	testArgs []string
}

type repoLayout struct {
	hasExamples bool
	hasTests    bool
	testsSplit  bool
}

type shardPlan struct {
	testArgs         []string
	runs             []moduleRun
	requiredPackages []string
	requiredTests    []testevents.RequiredTest
}

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, argv []string, stdout, stderr io.Writer) error {
	opts, err := parseCLI(argv)
	if err != nil {
		return err
	}
	layout := detectRepoLayout(opts.dir)
	module, err := listModule(ctx, opts.dir)
	if err != nil {
		return err
	}
	plan, err := planRun(ctx, opts, module, layout)
	if err != nil {
		return err
	}

	v := testevents.NewEventVerifier(stdout)
	var stderrBuf bytes.Buffer
	var runErr error
	for _, mr := range plan.runs {
		cmdArgs := append([]string{"test", "-json"}, mr.testArgs...)
		cmd := exec.CommandContext(ctx, "go", cmdArgs...) //nolint:gosec // G204: fixed go binary executing test flags from CLI
		cmd.Dir = mr.dir
		stdoutPipe, err := cmd.StdoutPipe()
		if err != nil {
			return err
		}
		cmd.Stderr = io.MultiWriter(stderr, &stderrBuf)
		if err := cmd.Start(); err != nil {
			return err
		}
		v.Read(stdoutPipe)
		runErr = errors.Join(runErr, cmd.Wait())
	}

	res, err := finalizeVerification(v, stderrBuf.Bytes(), runErr, module, plan.requiredPackages, plan.requiredTests)
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(stdout, "%d tests and subtests passed, 0 skipped, %d packages without test files\n",
		len(res.Tests), len(res.EmptyPackages))
	return err
}

func detectRepoLayout(dir string) repoLayout {
	baseDir := dir
	if baseDir == "" {
		baseDir = "."
	}
	cleanDir := filepath.Clean(baseDir)
	hasTestsDir := hasDir(filepath.Join(baseDir, "tests", "integration", "invitations")) &&
		hasDir(filepath.Join(baseDir, "tests", "contract"))
	if cleanDir == "tests" {
		hasTestsDir = hasDir(filepath.Join(baseDir, "integration", "invitations")) &&
			hasDir(filepath.Join(baseDir, "contract"))
	}
	return repoLayout{
		hasExamples: hasDir(filepath.Join(baseDir, "examples", "invitations")) &&
			hasDir(filepath.Join(baseDir, "examples", "http")),
		hasTests:   hasTestsDir,
		testsSplit: dir == "" && hasSubmodule("tests"),
	}
}

func hasDir(dir string) bool {
	info, err := os.Stat(dir)
	return err == nil && info.IsDir()
}

func hasSubmodule(dir string) bool {
	_, err := os.Stat(filepath.Join(dir, "go.mod"))
	return err == nil
}

func planRun(ctx context.Context, opts cliOptions, module string, layout repoLayout) (shardPlan, error) {
	if opts.shard == "" {
		var base map[string]listedPkg
		if slices.Contains(opts.testArgs, "./...") {
			var err error
			base, err = listPackages(ctx, opts.dir)
			if err != nil {
				return shardPlan{}, err
			}
		}
		runs := []moduleRun{{dir: opts.dir, testArgs: opts.testArgs}}
		if layout.testsSplit {
			runs = splitArgsByModule(opts.testArgs)
		}
		return shardPlan{
			testArgs:         opts.testArgs,
			runs:             runs,
			requiredPackages: requiredPackagesForArgs(opts.testArgs, opts.dir, module, base, layout),
		}, nil
	}
	base, err := listPackages(ctx, "")
	if err != nil {
		return shardPlan{}, err
	}
	integ, err := listPackages(ctx, "", "-tags=integration")
	if err != nil {
		return shardPlan{}, err
	}
	if layout.testsSplit {
		testsBase, err := listPackages(ctx, "tests")
		if err != nil {
			return shardPlan{}, err
		}
		testsInteg, err := listPackages(ctx, "tests", "-tags=integration")
		if err != nil {
			return shardPlan{}, err
		}
		maps.Copy(base, testsBase)
		maps.Copy(integ, testsInteg)
	}
	plan, err := resolveShard(opts.shard, module, integrationPackages(module, base, integ), func(pkg string) ([]string, error) {
		info, ok := integ[module+"/"+pkg]
		if !ok {
			return nil, fmt.Errorf("missing integration package metadata for %s", pkg)
		}
		files := make([]string, 0, len(info.TestGoFiles)+len(info.XTestGoFiles))
		files = append(files, info.TestGoFiles...)
		files = append(files, info.XTestGoFiles...)
		return extractTestFuncs(info.Dir, files)
	})
	if err != nil {
		return shardPlan{}, err
	}
	combined := append(slices.Clone(opts.testArgs), plan.testArgs...)
	plan.testArgs = combined
	if layout.testsSplit {
		plan.runs = splitArgsByModule(combined)
	} else {
		plan.runs = []moduleRun{{dir: "", testArgs: combined}}
	}
	return plan, nil
}

func parseCLI(argv []string) (cliOptions, error) {
	var opts cliOptions
	for len(argv) > 0 && argv[0] != "--" {
		switch argv[0] {
		case "--dir":
			if len(argv) < 2 || argv[1] == "" {
				return cliOptions{}, errors.New("empty --dir value")
			}
			if opts.dir != "" {
				return cliOptions{}, errors.New("duplicate --dir flag")
			}
			opts.dir = argv[1]
			argv = argv[2:]
		case "--shard":
			if len(argv) < 2 || argv[1] == "" {
				return cliOptions{}, errors.New("empty --shard name")
			}
			if opts.shard != "" {
				return cliOptions{}, errors.New("duplicate --shard flag")
			}
			opts.shard = argv[1]
			argv = argv[2:]
		default:
			return cliOptions{}, errors.New("usage: checknoskip [--dir DIR] [--shard NAME] -- go test [flags] [packages...]")
		}
	}
	if opts.dir != "" && opts.shard != "" {
		return cliOptions{}, errors.New("--dir cannot be combined with --shard")
	}
	if len(argv) < 3 || argv[0] != "--" || argv[1] != "go" || argv[2] != "test" {
		return cliOptions{}, errors.New("usage: checknoskip [--dir DIR] [--shard NAME] -- go test [flags] [packages...]")
	}
	opts.testArgs = slices.Clone(argv[3:])
	return opts, nil
}

func flagTakesValue(flag string) bool {
	if strings.HasPrefix(flag, "--") {
		flag = flag[1:]
	}
	switch flag {
	case "-C", "-p", "-parallel", "-count", "-run", "-skip", "-timeout", "-tags", "-mod", "-o",
		"-exec", "-cpu", "-bench", "-benchtime", "-fuzz", "-fuzztime", "-fuzzminimizetime",
		"-covermode", "-coverpkg", "-coverprofile", "-outputdir", "-memprofile", "-cpuprofile",
		"-blockprofile", "-mutexprofile", "-trace", "-vet", "-gcflags", "-ldflags", "-asmflags",
		"-gccgoflags", "-overlay", "-pkgdir", "-toolexec", "-modfile", "-pgo", "-buildmode",
		"-compiler", "-installsuffix", "-buildvcs", "-shuffle":
		return true
	default:
		return false
	}
}

func splitArgsByModule(args []string) []moduleRun {
	var flags, rootPkgs, testsPkgs []string
	var sawPositional bool
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if !sawPositional && arg == "--" {
			flags = append(flags, args[i:]...)
			break
		}
		if !sawPositional && strings.HasPrefix(arg, "-") {
			flags = append(flags, arg)
			if !strings.Contains(arg, "=") && flagTakesValue(arg) && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		sawPositional = true
		switch {
		case arg == "./tests":
			testsPkgs = append(testsPkgs, ".")
		case strings.HasPrefix(arg, "./tests/"):
			testsPkgs = append(testsPkgs, "./"+strings.TrimPrefix(arg, "./tests/"))
		default:
			rootPkgs = append(rootPkgs, arg)
		}
	}
	if len(testsPkgs) == 0 {
		return []moduleRun{{dir: "", testArgs: slices.Clone(args)}}
	}
	var runs []moduleRun
	if len(rootPkgs) > 0 {
		runs = append(runs, moduleRun{dir: "", testArgs: append(slices.Clone(flags), rootPkgs...)})
	}
	runs = append(runs, moduleRun{dir: "tests", testArgs: append(slices.Clone(flags), testsPkgs...)})
	return runs
}

func listModule(ctx context.Context, dir string) (string, error) {
	cmd := exec.CommandContext(ctx, "go", "list", "-m")
	cmd.Dir = dir
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("go list -m: %w", err)
	}
	return strings.TrimSpace(string(out)), nil
}

func listPackages(ctx context.Context, dir string, extra ...string) (map[string]listedPkg, error) {
	cmdArgs := append([]string{"list"}, extra...)
	cmdArgs = append(cmdArgs, "-json=ImportPath,Dir,GoFiles,TestGoFiles,XTestGoFiles", "./...")
	cmd := exec.CommandContext(ctx, "go", cmdArgs...) //nolint:gosec // G204: fixed go list invocation with internal tag flags
	cmd.Dir = dir
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("go %s: %w", strings.Join(cmdArgs, " "), err)
	}
	pkgs := map[string]listedPkg{}
	dec := jsontext.NewDecoder(bytes.NewReader(out))
	for {
		var p listedPkg
		err := json.UnmarshalDecode(dec, &p)
		if errors.Is(err, io.EOF) {
			return pkgs, nil
		}
		if err != nil {
			return nil, fmt.Errorf("decode go list output: go %s: %w", strings.Join(cmdArgs, " "), err)
		}
		pkgs[p.ImportPath] = p
	}
}

func extractTestFuncs(dir string, filenames []string) ([]string, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()

	fset := token.NewFileSet()
	seen := map[string]struct{}{}
	for _, name := range filenames {
		src, err := root.ReadFile(name)
		if err != nil {
			return nil, fmt.Errorf("read in %s: %w", dir, err)
		}
		f, err := parser.ParseFile(fset, filepath.Join(dir, name), src, 0)
		if err != nil {
			return nil, fmt.Errorf("parse %s: %w", filepath.Join(dir, name), err)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || !isTestFunc(fn) {
				continue
			}
			seen[fn.Name.Name] = struct{}{}
		}
	}
	return slices.Sorted(maps.Keys(seen)), nil
}

func isTestFunc(fn *ast.FuncDecl) bool {
	if fn.Recv != nil || fn.Type.Results != nil || fn.Type.Params.NumFields() != 1 {
		return false
	}
	name := fn.Name.Name
	if !strings.HasPrefix(name, "Test") {
		return false
	}
	if len(name) > len("Test") {
		r, _ := utf8.DecodeRuneInString(name[len("Test"):])
		if unicode.IsLower(r) {
			return false
		}
	}
	param := fn.Type.Params.List[0]
	star, ok := param.Type.(*ast.StarExpr)
	if !ok {
		return false
	}
	sel, ok := star.X.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	ident, ok := sel.X.(*ast.Ident)
	return ok && ident.Name == "testing" && sel.Sel.Name == "T"
}

func integrationPackages(module string, base, integ map[string]listedPkg) []string {
	prefix := module + "/"
	var out []string
	for importPath, pkg := range integ {
		if !pkg.hasTests() {
			continue
		}
		if basePkg, ok := base[importPath]; ok && slices.Equal(basePkg.allFiles(), pkg.allFiles()) {
			continue
		}
		out = append(out, strings.TrimPrefix(importPath, prefix))
	}
	slices.Sort(out)
	return out
}

func finalizeVerification(
	v *testevents.EventVerifier,
	stderr []byte,
	runErr error,
	module string,
	reqPkgs []string,
	reqTests []testevents.RequiredTest,
) (testevents.GoTestResult, error) {
	res, err := v.Verify(stderr, runErr, reqTests...)
	if err != nil {
		return testevents.GoTestResult{}, err
	}
	executed := make(map[string]struct{}, len(res.Packages))
	prefix := module + "/"
	for _, pkg := range res.Packages {
		executed[strings.TrimPrefix(pkg, prefix)] = struct{}{}
	}
	var missing []string
	for _, pkg := range reqPkgs {
		if _, ok := executed[pkg]; !ok {
			missing = append(missing, pkg)
		}
	}
	if len(missing) > 0 {
		slices.Sort(missing)
		return testevents.GoTestResult{}, fmt.Errorf("missing required packages: %v", missing)
	}
	return res, nil
}
