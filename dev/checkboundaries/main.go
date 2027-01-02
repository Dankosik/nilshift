package main

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"go/ast"
	"go/build/constraint"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strings"
)

const suiteTagList = "integration,keycloak,typescript"

var (
	bannedModules = []string{
		"github.com/gogo/protobuf",
		"github.com/golang/protobuf",
		"github.com/json-iterator/go",
		"github.com/modern-go/concurrent",
		"github.com/modern-go/reflect2",
		"github.com/pkg/errors",
		"github.com/zeromicro/go-zero",
		"go.uber.org/zap",
	}
	bannedDirectModules = []string{
		"github.com/golang-jwt/jwt/v4",
		"github.com/google/uuid",
		"github.com/prometheus/client_golang",
		"go.uber.org/atomic",
		"go.uber.org/multierr",
	}
	forbiddenLocalServingDeps = []string{
		"internal/platform/mail/mailtemplate",
		"internal/platform/mail/mailworker",
		"internal/platform/mail/resend",
		"internal/platform/mail/resendworker",
		"internal/platform/mail/smtp",
		"internal/platform/mail/smtpworker",
	}
	servingCommands = []string{
		"tests/integration/shipments/cmd/owner",
		"tests/integration/notes/cmd/notes",
		"tests/integration/notes/cmd/display",
		"tests/integration/invitations/events/cmd/mail-source",
		"tests/contract/rpc/quotes/cmd/quotes",
		"tests/contract/rpc/rates/cmd/rates",
	}
	backgroundSuffixes = []string{"/cmd/worker", "/cmd/relay", "/cmd/subscriber", "/cmd/reconcile", "/cmd/prune", "-worker", "-jobs"}
	suiteTags          = strings.Split(suiteTagList, ",")
	platformTags       = []string{"unix", "linux", "darwin"}
)

type listedPackage struct {
	ImportPath string   `json:"ImportPath"`
	Name       string   `json:"Name"`
	ForTest    string   `json:"ForTest"`
	Imports    []string `json:"Imports"`
	Deps       []string `json:"Deps"`
}

func main() {
	if err := run(context.Background()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	root, err := os.OpenRoot(".")
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()

	if err := checkGoTree(root); err != nil {
		return err
	}
	modData, err := root.ReadFile("go.mod")
	if err != nil {
		return err
	}
	modulePrefix, err := checkGoMod(ctx, "go.mod", modData)
	if err != nil {
		return err
	}
	checkDirs := []string{"."}
	testsModData, err := root.ReadFile("tests/go.mod")
	if err == nil {
		testsPrefix, err := checkGoMod(ctx, "tests/go.mod", testsModData)
		if err != nil {
			return err
		}
		if testsPrefix != modulePrefix+"tests/" {
			return fmt.Errorf("tests/go.mod: module path %q must match %q",
				strings.TrimSuffix(testsPrefix, "/"), strings.TrimSuffix(modulePrefix+"tests/", "/"))
		}
		checkDirs = append(checkDirs, "tests")
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	for _, dir := range checkDirs {
		for _, target := range [][]string{nil, {"GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0", "GOFLAGS="}} {
			if err := checkTarget(ctx, dir, modulePrefix, target); err != nil {
				return err
			}
		}
	}
	return nil
}

func checkTarget(ctx context.Context, dir, modulePrefix string, target []string) error {
	label := "host"
	if len(target) > 0 {
		label = strings.Join(target, " ")
	}
	if dir != "." {
		label = dir + " (" + label + ")"
	}
	cmd := exec.CommandContext(ctx, "go", "list", "-tags="+suiteTagList, "-deps", "-test",
		"-json=ImportPath,Name,ForTest,Imports,Deps", "./...")
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOWORK=off")
	cmd.Env = append(cmd.Env, target...)
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return fmt.Errorf("go list (%s): %w", label, err)
	}
	dec := jsontext.NewDecoder(bytes.NewReader(out))
	for {
		var pkg listedPackage
		err := json.UnmarshalDecode(dec, &pkg)
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("decode go list (%s): %w", label, err)
		}
		if err := checkPackage(modulePrefix, pkg); err != nil {
			return fmt.Errorf("%s: %w", label, err)
		}
	}
}

func checkPackage(modulePrefix string, pkg listedPackage) error {
	name, _, _ := strings.Cut(pkg.ImportPath, " [")
	if name == pkg.ForTest+"_test" {
		name = pkg.ForTest
	}
	from, ok := strings.CutPrefix(name, modulePrefix)
	if !ok || strings.HasSuffix(from, ".test") || strings.HasPrefix(from, "dev/") {
		return nil
	}
	if err := checkExampleImports(modulePrefix, pkg.ImportPath, from, pkg.Imports); err != nil {
		return err
	}
	if pkg.ForTest != "" {
		return nil
	}
	if strings.HasPrefix(from, "internal/platform/") && pkg.Name != "" && pkg.Name != path.Base(from) {
		return fmt.Errorf("%s declares package %s: platform package name must match directory %s", name, pkg.Name, path.Base(from))
	}
	if err := checkCommandDeps(modulePrefix, name, from, pkg.Deps); err != nil {
		return err
	}
	return checkRuntimeDeps(modulePrefix, name, from, pkg.Deps)
}

func serviceRoot(pkg string) (string, bool) {
	for _, root := range []string{"examples/", "tests/integration/"} {
		if rel, ok := strings.CutPrefix(pkg, root); ok {
			name, _, _ := strings.Cut(rel, "/")
			return root + name, strings.Contains(rel+"/", "/integration/")
		}
	}
	for _, root := range []string{"tests/contract/rpc", "tests/authentication/confirm"} {
		if matchesPrefix(pkg, root) {
			return root, strings.Contains(pkg+"/", "/integration/")
		}
	}
	if matchesPrefix(pkg, "tests/messaging/integration", "tests/messaging/orders", "tests/messaging/projection") {
		return "tests/messaging", strings.Contains(pkg+"/", "/integration/")
	}
	return "", false
}

func checkExampleImports(modulePrefix, importPath, from string, imports []string) error {
	owner, integration := serviceRoot(from)
	if owner == "" || integration {
		return nil
	}
	for _, imp := range imports {
		imported, _, _ := strings.Cut(imp, " [")
		to, ok := strings.CutPrefix(imported, modulePrefix)
		if !ok {
			continue
		}
		other, targetIntegration := serviceRoot(to)
		if targetIntegration {
			return fmt.Errorf("%s imports %s: example packages outside integration cannot import integration packages", importPath, imp)
		}
		if other == "" || owner == other {
			continue
		}
		if owner == "tests/messaging" && matchesPrefix(to, "examples/audit/drafted", "examples/audit/gen", "tests/contract/rpc/gen") {
			continue
		}
		if owner == "tests/integration/inventory" && strings.HasPrefix(to, "tests/integration/payments/events/gen/") {
			continue
		}
		return fmt.Errorf("%s imports %s: example packages cannot import another example's implementation", importPath, imp)
	}
	return nil
}

func checkCommandDeps(modulePrefix, name, from string, deps []string) error {
	if !isCommandPath(from) {
		return nil
	}
	migrate := isMigrateCommand(from)
	serving := isServingCommand(from)
	background := isBackgroundCommand(from)
	owner, integration := serviceRoot(from)
	if !integration && !migrate && !serving && !background {
		if owner != "" {
			return fmt.Errorf("unclassified command %s", name)
		}
		serving = true
	}
	for _, dep := range deps {
		if !migrate && matchesPrefix(dep, "github.com/pressly/goose") {
			return fmt.Errorf("%s links %s: only migration commands may link Goose", name, dep)
		}
		if !serving {
			continue
		}
		depRel, local := strings.CutPrefix(dep, modulePrefix)
		if from == "tests/integration/notes/cmd/notes" && matchesPrefix(dep, "github.com/redis/go-redis/v9") {
			return fmt.Errorf("%s links %s: protected notes cannot use public display storage", name, dep)
		}
		owner, _ := serviceRoot(depRel)
		exampleWorker := owner != "" && strings.Contains(depRel+"/", "/worker/")
		if matchesPrefix(dep, "github.com/nats-io/nats.go") || (local && (exampleWorker || matchesPrefix(depRel, forbiddenLocalServingDeps...))) {
			return fmt.Errorf("%s links %s: serving commands cannot link background dependencies", name, dep)
		}
	}
	return nil
}

func checkRuntimeDeps(modulePrefix, name, from string, deps []string) error {
	owner, integration := serviceRoot(from)
	testSupport := isPlatformTestHelper(from) || strings.HasPrefix(from, "tests/") && (owner == "" || integration)
	brick := isBrick(from) && !testSupport
	for _, dep := range deps {
		if brick {
			if local, ok := strings.CutPrefix(dep, modulePrefix); ok && !isBrick(local) {
				return fmt.Errorf("%s links %s: independent platform packages cannot depend on assembly", name, dep)
			}
		}
		if matchesPrefix(dep, bannedModules...) {
			return fmt.Errorf("%s links %s: banned module dependency", name, dep)
		}
		if err := checkOptionalDeps(modulePrefix, name, from, dep); err != nil {
			return err
		}
		if testSupport {
			continue
		}
		if dep == "testing" {
			return fmt.Errorf("%s links %s: only test support packages may link testing", name, dep)
		}
		if depRel, ok := strings.CutPrefix(dep, modulePrefix); ok && isPlatformTestHelper(depRel) {
			return fmt.Errorf("%s links %s: only test support packages may link platform test helpers", name, dep)
		}
	}
	return nil
}

func checkOptionalDeps(modulePrefix, name, from, dep string) error {
	const telemetry = "internal/platform/telemetry"
	const sdk = "go.opentelemetry.io/otel/sdk"
	if strings.HasPrefix(from, telemetry+"/") && (dep == modulePrefix+telemetry || matchesPrefix(dep, "go.opentelemetry.io/otel/exporters/otlp")) {
		return fmt.Errorf("%s links %s: telemetry helpers cannot require export", name, dep)
	}
	switch from {
	case "internal/platform/identity", "internal/platform/internal/trustassembly", "internal/platform/rpc/delegation", "internal/platform/rpc/delegatedrpc":
		if (dep != modulePrefix+"internal/platform/web/httpclient" && matchesPrefix(dep, modulePrefix+"internal/platform/web")) ||
			matchesPrefix(dep, modulePrefix+"internal/platform/identity/bearer", "go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp") {
			return fmt.Errorf("%s links %s: identity verification and delegated RPC cannot require the HTTP server", name, dep)
		}
	case "internal/platform/idempotency/httpcommand":
		if matchesPrefix(dep, "github.com/jackc/pgx") {
			return fmt.Errorf("%s links %s: HTTP commands must work without PostgreSQL", name, dep)
		}
	case "internal/platform/cache/sharedread":
		if matchesPrefix(dep, "github.com/redis/go-redis", "github.com/jackc/pgx") {
			return fmt.Errorf("%s links %s: shared reads cannot require storage drivers", name, dep)
		}
	case "examples/http/cmd/api":
		if matchesPrefix(dep, "github.com/jackc/pgx", "google.golang.org/grpc", "go.opentelemetry.io/otel/exporters/otlp", sdk+"/metric") {
			return fmt.Errorf("%s links %s: standalone must stay HTTP-only", name, dep)
		}
	case "examples/audit/cmd/subscriber":
		if matchesPrefix(dep, "github.com/riverqueue") {
			return fmt.Errorf("%s links %s: plain subscribers cannot require a job queue", name, dep)
		}
	case "internal/platform/service", telemetry + "/correlation", telemetry + "/otelmetric":
		if matchesPrefix(dep, sdk) {
			return fmt.Errorf("%s links %s: only the OpenTelemetry API is allowed", name, dep)
		}
	case "internal/platform/web", "internal/platform/rpc/peer":
		if matchesPrefix(dep, sdk+"/metric") {
			return fmt.Errorf("%s links %s: transport instrumentation cannot require the metrics SDK", name, dep)
		}
	}
	return nil
}

func isBrick(rel string) bool {
	pkg, ok := strings.CutPrefix(rel, "internal/platform/")
	if !ok {
		return false
	}
	switch pkg {
	case "idempotency", "jobs/privileges", "mail", "mail/mailenqueue", "messaging/outbox", "payments/stripe/stripeclient", "postgres", "rpc/delegation", "web", "web/httpclient", "web/webtest", "webhook/resendhook":
		return true
	}
	return matchesPrefix(pkg,
		"cache/redis", "files/s3store", "identity",
		"internal/drain", "internal/httpscheck", "internal/runtimemetrics", "internal/tablecheck",
		"jobs/enqueue", "mail/internal", "mail/resend", "mail/smtp", "mail/mailtemplate",
		"messaging/event", "messaging/jetstream",
		"pagination/cursor", "rpc/peer", "service", "telemetry",
		"webhook/stripe", "webhook/svix")
}

func isPlatformTestHelper(rel string) bool {
	return strings.HasPrefix(rel, "internal/platform/") && strings.HasSuffix(path.Base(rel), "test")
}

func isCommandPath(from string) bool {
	return strings.HasPrefix(from, "cmd/") || strings.Contains(from, "/cmd/")
}

func isMigrateCommand(from string) bool {
	return from == "cmd/migrate" || strings.HasSuffix(from, "/cmd/migrate")
}

func isServingCommand(from string) bool {
	return from == "cmd/api" || strings.HasSuffix(from, "/cmd/api") || slices.Contains(servingCommands, from)
}

func isBackgroundCommand(from string) bool {
	return slices.ContainsFunc(backgroundSuffixes, func(suffix string) bool {
		return strings.HasSuffix(from, suffix) || from == strings.TrimPrefix(suffix, "/")
	})
}

type parsedGoMod struct {
	Module struct {
		Path string `json:"Path"`
	} `json:"Module"`
	Require []struct {
		Path     string `json:"Path"`
		Indirect bool   `json:"Indirect"`
	} `json:"Require"`
}

func checkGoMod(ctx context.Context, modPath string, data []byte) (string, error) {
	dir, err := os.MkdirTemp("", "checkboundaries-gomod-*")
	if err != nil {
		return "", err
	}
	defer func() { _ = os.RemoveAll(dir) }()
	tmpRoot, err := os.OpenRoot(dir)
	if err != nil {
		return "", err
	}
	writeErr := tmpRoot.WriteFile("go.mod", data, 0o600)
	if err := errors.Join(writeErr, tmpRoot.Close()); err != nil {
		return "", err
	}
	tmp := filepath.Join(dir, "go.mod")
	cmd := exec.CommandContext(ctx, "go", "mod", "edit", "-json", tmp) //nolint:gosec // G204: fixed go binary parsing a private temp copy of go.mod
	cmd.Env = append(os.Environ(), "GOFLAGS=", "GOWORK=off")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		msg := strings.TrimSpace(strings.ReplaceAll(stderr.String(), tmp, modPath))
		if msg != "" {
			return "", fmt.Errorf("%s: %s", modPath, msg)
		}
		return "", fmt.Errorf("%s: %w", modPath, err)
	}
	var f parsedGoMod
	if err := json.Unmarshal(out, &f); err != nil {
		return "", fmt.Errorf("%s: decode go mod edit -json: %w", modPath, err)
	}
	var errs []error
	for _, req := range f.Require {
		p := req.Path
		if matchesPrefix(p, bannedModules...) {
			errs = append(errs, fmt.Errorf("%s: forbidden module %s", modPath, p))
		} else if !req.Indirect && matchesPrefix(p, bannedDirectModules...) {
			errs = append(errs, fmt.Errorf("%s: forbidden direct module %s", modPath, p))
		}
	}
	if err := errors.Join(errs...); err != nil {
		return "", err
	}
	if f.Module.Path == "" {
		return "", fmt.Errorf("%s: missing module declaration", modPath)
	}
	return f.Module.Path + "/", nil
}

func matchesPrefix(p string, prefixes ...string) bool {
	for _, prefix := range prefixes {
		if p == prefix || strings.HasPrefix(p, prefix+"/") {
			return true
		}
	}
	return false
}

func checkGoTree(dir *os.Root) error {
	var errs []error
	walkErr := fs.WalkDir(dir.FS(), ".", func(p string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if name := entry.Name(); name != "." && (strings.HasPrefix(name, ".") || name == "vendor" || name == "node_modules") {
				return fs.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(entry.Name(), ".go") {
			return nil
		}
		data, err := dir.ReadFile(p)
		if err != nil {
			errs = append(errs, err)
			return nil
		}
		if shouldCheckGoComments(p) {
			if err := checkGoComments(p, data); err != nil {
				errs = append(errs, err)
			}
		}
		if strings.HasSuffix(entry.Name(), "_test.go") {
			if err := checkTestFileBuildTags(p, data); err != nil {
				errs = append(errs, err)
			}
		}
		return nil
	})
	return errors.Join(append(errs, walkErr)...)
}

func shouldCheckGoComments(p string) bool {
	return matchesPrefix(filepath.ToSlash(p), "internal/platform", "examples", "tests", "dev")
}

func checkGoComments(p string, data []byte) error {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, p, data, parser.ParseComments)
	if err != nil {
		return fmt.Errorf("%s: %w", p, err)
	}
	if ast.IsGenerated(f) {
		return nil
	}
	allowedDocs := map[*ast.CommentGroup]bool{}
	if !strings.HasSuffix(p, "_test.go") {
		collectExportedDocs(f, allowedDocs)
	}
	var errs []error
	for _, group := range f.Comments {
		isDoc := allowedDocs[group]
		for _, comment := range group.List {
			if allowedGoComment(comment.Text) {
				continue
			}
			if isDoc && allowedDocLine(comment.Text) {
				continue
			}
			pos := fset.Position(comment.Pos())
			errs = append(errs, fmt.Errorf("%s:%d: non-directive comment not allowed in handwritten Go", pos.Filename, pos.Line))
		}
	}
	return errors.Join(errs...)
}

func allowedGoComment(text string) bool {
	return strings.HasPrefix(text, "//go:") || strings.HasPrefix(text, "//nolint:")
}

func allowedDocLine(text string) bool {
	if !strings.HasPrefix(text, "//") {
		return false
	}
	if strings.HasPrefix(text, "//line ") || strings.HasPrefix(text, "//extern ") || strings.HasPrefix(text, "//export ") {
		return false
	}
	if strings.HasPrefix(text, "// nolint:") || strings.HasPrefix(text, "// Code generated ") {
		return false
	}
	return true
}

func collectExportedDocs(f *ast.File, allowed map[*ast.CommentGroup]bool) {
	mark := func(doc *ast.CommentGroup) {
		if doc != nil {
			allowed[doc] = true
		}
	}
	mark(f.Doc)
	for _, decl := range f.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			if d.Name.IsExported() && exportedReceiver(d.Recv) {
				mark(d.Doc)
			}
		case *ast.GenDecl:
			hasExported := false
			for _, spec := range d.Specs {
				switch s := spec.(type) {
				case *ast.TypeSpec:
					if !s.Name.IsExported() {
						continue
					}
					hasExported = true
					mark(s.Doc)
					collectExportedTypeFields(s.Type, mark)
				case *ast.ValueSpec:
					if slices.ContainsFunc(s.Names, (*ast.Ident).IsExported) {
						hasExported = true
						mark(s.Doc)
					}
				}
			}
			if hasExported {
				mark(d.Doc)
			}
		}
	}
}

func exportedReceiver(recv *ast.FieldList) bool {
	if recv == nil || len(recv.List) == 0 {
		return true
	}
	return exportedTypeExpr(recv.List[0].Type)
}

func exportedTypeExpr(expr ast.Expr) bool {
	switch t := expr.(type) {
	case *ast.Ident:
		return t.IsExported()
	case *ast.StarExpr:
		return exportedTypeExpr(t.X)
	case *ast.IndexExpr:
		return exportedTypeExpr(t.X)
	case *ast.IndexListExpr:
		return exportedTypeExpr(t.X)
	case *ast.SelectorExpr:
		return t.Sel.IsExported()
	default:
		return false
	}
}

func collectExportedTypeFields(expr ast.Expr, mark func(*ast.CommentGroup)) {
	switch t := expr.(type) {
	case *ast.StructType:
		if t.Fields == nil {
			return
		}
		for _, field := range t.Fields.List {
			if len(field.Names) == 0 {
				if exportedTypeExpr(field.Type) {
					mark(field.Doc)
				}
				continue
			}
			if slices.ContainsFunc(field.Names, (*ast.Ident).IsExported) {
				mark(field.Doc)
			}
		}
	case *ast.InterfaceType:
		if t.Methods == nil {
			return
		}
		for _, m := range t.Methods.List {
			if len(m.Names) == 0 {
				if exportedTypeExpr(m.Type) {
					mark(m.Doc)
				}
				continue
			}
			if slices.ContainsFunc(m.Names, (*ast.Ident).IsExported) {
				mark(m.Doc)
			}
		}
	}
}

func checkTestFileBuildTags(p string, data []byte) error {
	lineNum := 0
	for raw := range bytes.Lines(data) {
		lineNum++
		line := strings.TrimSpace(string(raw))
		if line == "" {
			continue
		}
		if constraint.IsPlusBuild(line) {
			return fmt.Errorf("%s:%d: use //go:build instead of // +build", p, lineNum)
		}
		if constraint.IsGoBuild(line) {
			expr, err := constraint.Parse(line)
			if err != nil {
				return fmt.Errorf("%s:%d: invalid build tag: %w", p, lineNum, err)
			}
			if err := checkBuildExpr(p, lineNum, expr); err != nil {
				return err
			}
			continue
		}
		if !strings.HasPrefix(line, "//") {
			break
		}
	}
	return nil
}

func checkBuildExpr(p string, lineNum int, expr constraint.Expr) error {
	switch e := expr.(type) {
	case *constraint.AndExpr:
		return errors.Join(checkBuildExpr(p, lineNum, e.X), checkBuildExpr(p, lineNum, e.Y))
	case *constraint.OrExpr:
		return errors.Join(checkBuildExpr(p, lineNum, e.X), checkBuildExpr(p, lineNum, e.Y))
	case *constraint.NotExpr:
		return checkBuildExpr(p, lineNum, e.X)
	case *constraint.TagExpr:
		if !slices.Contains(suiteTags, e.Tag) && !slices.Contains(platformTags, e.Tag) {
			return fmt.Errorf("%s:%d: unregistered test build tag %q", p, lineNum, e.Tag)
		}
		return nil
	default:
		return fmt.Errorf("%s:%d: unexpected build constraint %T", p, lineNum, expr)
	}
}
