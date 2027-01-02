package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/ast"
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

	"go.yaml.in/yaml/v4"
)

const (
	platformDir    = "internal/platform"
	openapiOutput  = "internal/api/api.gen.go"
	protoOutputDir = "gen"
)

func main() {
	if err := run(context.Background(), ".", os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

type genRequest struct {
	write        bool
	includeHTTP  bool
	includeProto bool
	apiDir       string
}

func run(ctx context.Context, rootDir string, argv []string) error {
	req, err := parseArgs(argv)
	if err != nil {
		return err
	}
	absRoot, err := filepath.Abs(rootDir)
	if err != nil {
		return err
	}
	resolvedRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		return err
	}
	rawStage, err := os.MkdirTemp("", "generate-*")
	if err != nil {
		return err
	}
	defer func() { _ = os.RemoveAll(rawStage) }()
	stage, err := filepath.EvalSymlinks(rawStage)
	if err != nil {
		return err
	}

	files := map[string][]byte{}
	if req.includeHTTP {
		if err := generateOpenAPI(ctx, resolvedRoot, stage, req.apiDir, files); err != nil {
			return err
		}
		if req.apiDir != "" {
			return applyOrCheck(resolvedRoot, req.write, files)
		}
		if !req.includeProto && len(files) == 0 {
			return errors.New("no HTTP contracts found, supply the service api directory")
		}
	}
	if req.includeProto {
		if err := generateProto(ctx, resolvedRoot, stage, req.apiDir, files); err != nil {
			return err
		}
	}
	if err := checkUnexpectedBindings(resolvedRoot, files, req); err != nil {
		return err
	}
	if !req.includeHTTP && len(files) == 0 {
		return errors.New("no Protobuf contracts found, supply the contract api directory")
	}
	return applyOrCheck(resolvedRoot, req.write, files)
}

func parseArgs(argv []string) (genRequest, error) {
	if len(argv) < 1 || len(argv) > 3 || (argv[0] != "generate" && argv[0] != "check") {
		return genRequest{}, errors.New("usage: generate <generate|check> [http|proto [service/api]]")
	}
	write := argv[0] == "generate"
	if len(argv) == 1 {
		return genRequest{write: write, includeHTTP: true, includeProto: true}, nil
	}
	req := genRequest{write: write}
	switch argv[1] {
	case "http":
		req.includeHTTP = true
	case "proto":
		req.includeProto = true
	default:
		return genRequest{}, fmt.Errorf("unknown surface %q: want http or proto", argv[1])
	}
	if len(argv) == 3 {
		raw := filepath.ToSlash(argv[2])
		dir := path.Clean(raw)
		if !filepath.IsLocal(dir) || path.Base(dir) != "api" || slices.Contains(strings.Split(raw, "/"), "..") {
			return genRequest{}, errors.New("expected a local api directory")
		}
		req.apiDir = dir
	}
	return req, nil
}

func toolEnv() []string {
	return append(os.Environ(),
		"GOWORK=off",
		"GOENV=off",
		"GOTOOLCHAIN=local",
		"GOFLAGS=",
		"GOEXPERIMENT=",
	)
}

func generateOpenAPI(ctx context.Context, rootDir, stage, apiDir string, out map[string][]byte) error {
	const config = "oapi-codegen.yaml"
	configs := []string{path.Join(apiDir, config)}
	if apiDir == "" {
		found, err := findNamedFiles(rootDir, config)
		if err != nil || len(found) == 0 {
			return err
		}
		configs = found
	}
	if _, err := exec.LookPath("oapi-codegen"); err != nil {
		return errors.New("missing oapi-codegen on PATH")
	}
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()

	const template = "dev/generate/bearer.tmpl"
	if err := ensureNoSymlink(rootDir, template); err != nil {
		return err
	}
	if data, err := root.ReadFile(template); err == nil {
		scratch, err := os.OpenRoot(stage)
		if err != nil {
			return err
		}
		defer func() { _ = scratch.Close() }()
		const target = "openapi/" + template
		if err := scratch.MkdirAll(path.Dir(target), 0o750); err != nil {
			return err
		}
		if err := scratch.WriteFile(target, data, 0o600); err != nil {
			return err
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}

	goMod, err := root.ReadFile("go.mod")
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	hasGoMod := err == nil

	for _, cfgRel := range configs {
		if err := generateOpenAPIService(ctx, root, stage, cfgRel, goMod, hasGoMod, out); err != nil {
			return err
		}
	}
	return nil
}

func generateOpenAPIService(
	ctx context.Context,
	root *os.Root,
	stage, cfgRel string,
	goMod []byte,
	hasGoMod bool,
	out map[string][]byte,
) error {
	inputs, err := openAPIInputs(root, cfgRel)
	if err != nil {
		return err
	}

	stageSvc := filepath.Join(stage, "openapi", filepath.FromSlash(inputs.serviceRel))
	stageAPI := filepath.Join(stageSvc, "api")
	if err := os.MkdirAll(stageAPI, 0o750); err != nil {
		return err
	}
	stageRoot, err := os.OpenRoot(stageSvc)
	if err != nil {
		return err
	}
	defer func() { _ = stageRoot.Close() }()
	if hasGoMod {
		if err := stageRoot.WriteFile("go.mod", goMod, 0o600); err != nil {
			return err
		}
	}

	cmd := exec.CommandContext(ctx, "oapi-codegen", "-config", inputs.config, inputs.spec) //nolint:gosec // G204: fixed oapi-codegen tool with repo-validated config/spec paths
	cmd.Dir = stageAPI
	cmd.Env = toolEnv()
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("oapi-codegen %s: %w", cfgRel, err)
	}

	data, err := stageRoot.ReadFile(inputs.output)
	if err != nil {
		return fmt.Errorf("no bindings generated by %s: %w", cfgRel, err)
	}
	out[path.Join(inputs.serviceRel, inputs.output)] = data
	return nil
}

type openAPIPaths struct {
	output     string
	serviceRel string
	config     string
	spec       string
}

func openAPIInputs(root *os.Root, cfgRel string) (openAPIPaths, error) {
	apiDir := path.Dir(cfgRel)
	if path.Base(apiDir) != "api" {
		return openAPIPaths{}, fmt.Errorf("unexpected OpenAPI config location %s", cfgRel)
	}
	specRel := path.Join(apiDir, "openapi.yaml")
	rootDir := root.Name()
	if err := ensureNoSymlink(rootDir, cfgRel); err != nil {
		return openAPIPaths{}, err
	}
	if err := ensureNoSymlink(rootDir, specRel); err != nil {
		return openAPIPaths{}, err
	}
	info, err := root.Stat(specRel)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return openAPIPaths{}, fmt.Errorf("missing OpenAPI spec %s", specRel)
	case err != nil:
		return openAPIPaths{}, fmt.Errorf("cannot inspect OpenAPI spec %s: %w", specRel, err)
	case !info.Mode().IsRegular():
		return openAPIPaths{}, fmt.Errorf("OpenAPI spec must be a regular file: %s", specRel)
	}
	cfgBytes, err := root.ReadFile(cfgRel)
	if err != nil {
		return openAPIPaths{}, err
	}
	output := openapiOutput
	if path.Base(path.Dir(path.Dir(apiDir))) == "internal" {
		output = "api.gen.go"
	}
	if err := validateOpenAPIOutput(cfgBytes, output); err != nil {
		return openAPIPaths{}, fmt.Errorf("%s: %w", cfgRel, err)
	}
	return openAPIPaths{
		serviceRel: path.Dir(apiDir), output: output,
		config: filepath.Join(rootDir, filepath.FromSlash(cfgRel)),
		spec:   filepath.Join(rootDir, filepath.FromSlash(specRel)),
	}, nil
}

func validateOpenAPIOutput(cfgBytes []byte, output string) error {
	dec := yaml.NewDecoder(bytes.NewReader(cfgBytes))
	var doc yaml.Node
	switch err := dec.Decode(&doc); {
	case errors.Is(err, io.EOF):
		return errors.New("expected one YAML document, found none")
	case err != nil:
		return errors.New("invalid YAML")
	}
	switch err := dec.Decode(new(yaml.Node)); {
	case err == nil:
		return errors.New("expected one YAML document, found multiple")
	case !errors.Is(err, io.EOF):
		return errors.New("invalid YAML")
	}
	if doc.Kind != yaml.DocumentNode || len(doc.Content) != 1 || doc.Content[0].Kind != yaml.MappingNode {
		return errors.New("expected a top-level YAML mapping")
	}
	var outputs []string
	mapping := doc.Content[0].Content
	for i := 0; i+1 < len(mapping); i += 2 {
		if mapping[i].Kind == yaml.ScalarNode && mapping[i].Value == "output" {
			if mapping[i+1].Kind != yaml.ScalarNode {
				return errors.New("expected a scalar output field")
			}
			outputs = append(outputs, mapping[i+1].Value)
		}
	}
	if len(outputs) != 1 {
		return errors.New("expected exactly one output field")
	}
	expected := "../" + output
	if outputs[0] != expected {
		return fmt.Errorf("unexpected output target, want %s", expected)
	}
	return nil
}

func generateProto(ctx context.Context, rootDir, stage, apiDir string, out map[string][]byte) error {
	const template = "buf.gen.yaml"
	templates := []string{path.Join(path.Dir(apiDir), template)}
	if apiDir == "" {
		found, err := findNamedFiles(rootDir, template)
		if err != nil || len(found) == 0 {
			return err
		}
		fmt.Fprintln(os.Stderr, "Discovered Protobuf templates:", strings.Join(found, ", "))
		templates = found
	}
	if _, err := exec.LookPath("buf"); err != nil {
		return errors.New("missing buf on PATH")
	}
	for _, tmplRel := range templates {
		if err := generateProtoRoot(ctx, rootDir, stage, tmplRel, out); err != nil {
			return err
		}
	}
	return nil
}

func generateProtoRoot(ctx context.Context, rootDir, stage, tmplRel string, out map[string][]byte) error {
	if err := ensureNoSymlink(rootDir, tmplRel); err != nil {
		return err
	}
	svcRoot := path.Dir(tmplRel)
	input := path.Join(svcRoot, "api")
	if err := ensureNoSymlink(rootDir, input); err != nil {
		return err
	}
	stageOut := filepath.Join(stage, "buf", filepath.FromSlash(svcRoot))
	cmd := exec.CommandContext(ctx, "buf", "generate", "./"+input, "--disable-symlinks", "--template", tmplRel, "--output", stageOut) //nolint:gosec // G204: fixed buf tool with repo-validated template paths
	cmd.Dir = rootDir
	cmd.Env = toolEnv()
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("buf generate %s: %w", tmplRel, err)
	}

	stageRoot, err := os.OpenRoot(stageOut)
	if err != nil {
		return fmt.Errorf("no bindings generated by %s: %w", tmplRel, err)
	}
	defer func() { _ = stageRoot.Close() }()

	count := 0
	walkErr := fs.WalkDir(stageRoot.FS(), ".", func(rel string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".pb.go") {
			return err
		}
		local := strings.HasPrefix(svcRoot, platformDir+"/") && path.Dir(rel) == "."
		if !local && !strings.HasPrefix(rel, protoOutputDir+"/") && !strings.HasPrefix(rel, "internal/"+protoOutputDir+"/") {
			return fmt.Errorf("unexpected binding %s from %s", rel, tmplRel)
		}
		data, err := stageRoot.ReadFile(rel)
		if err != nil {
			return err
		}
		out[path.Join(svcRoot, rel)] = data
		count++
		return nil
	})
	if walkErr != nil {
		return walkErr
	}
	if count == 0 {
		return fmt.Errorf("no bindings generated by %s", tmplRel)
	}
	return nil
}

func walkSources(rootDir, protoAPI string, visit fs.WalkDirFunc) error {
	if protoAPI == "" {
		return walkRepo(rootDir, visit)
	}
	return walkProtoAPI(rootDir, protoAPI, visit)
}

func walkRepo(rootDir string, visit fs.WalkDirFunc) error {
	return filepath.WalkDir(rootDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if p != rootDir && d.IsDir() {
			rel, relErr := filepath.Rel(rootDir, p)
			if relErr != nil {
				return relErr
			}
			if shouldSkipDir(filepath.ToSlash(rel), d.Name()) {
				return fs.SkipDir
			}
		}
		return visit(p, d, nil)
	})
}

func walkProtoAPI(rootDir, protoAPI string, visit fs.WalkDirFunc) error {
	base := path.Dir(protoAPI)
	roots := []string{path.Join(base, protoOutputDir), path.Join(base, "internal", protoOutputDir)}
	if strings.HasPrefix(base, platformDir+"/") {
		entries, err := os.ReadDir(filepath.Join(rootDir, base))
		if err != nil {
			return err
		}
		for _, entry := range entries {
			if !entry.IsDir() && strings.HasSuffix(entry.Name(), ".pb.go") {
				roots = append(roots, path.Join(base, entry.Name()))
			}
		}
	}
	for _, rel := range roots {
		if err := ensureNoSymlink(rootDir, rel); err != nil {
			return err
		}
		target := filepath.Join(rootDir, rel)
		if _, err := os.Stat(target); errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err := filepath.WalkDir(target, visit); err != nil {
			return err
		}
	}
	return nil
}

func shouldSkipDir(relSlash, name string) bool {
	if strings.HasPrefix(name, ".") {
		return true
	}
	switch name {
	case "vendor", "node_modules", "testdata":
		return true
	}
	return relSlash == "dev"
}

func findNamedFiles(rootDir, target string) ([]string, error) {
	var found []string
	err := walkSources(rootDir, "", func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || d.Name() != target {
			return err
		}
		rel, err := filepath.Rel(rootDir, p)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		if err := ensureNoSymlink(rootDir, relSlash); err != nil {
			return err
		}
		found = append(found, relSlash)
		return nil
	})
	slices.Sort(found)
	return found, err
}

func checkUnexpectedBindings(rootDir string, files map[string][]byte, req genRequest) error {
	openapiDir := path.Dir(openapiOutput)
	return walkSources(rootDir, req.apiDir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".go") {
			return err
		}
		rel, err := filepath.Rel(rootDir, p)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(rel)
		isHTTP := req.includeHTTP && (hasDirSegment(relSlash, openapiDir) || d.Name() == "api.gen.go")
		isProto := req.includeProto && (hasDirSegment(relSlash, protoOutputDir) || strings.HasSuffix(d.Name(), ".pb.go"))
		if !isHTTP && !isProto {
			return nil
		}
		if _, ok := files[relSlash]; !ok {
			if err := ensureNoSymlink(rootDir, relSlash); err != nil {
				return err
			}
			return fmt.Errorf("review unexpected binding %s: no matching generated output", relSlash)
		}
		return nil
	})
}

func hasDirSegment(relSlash, dir string) bool {
	return strings.HasPrefix(relSlash, dir+"/") || strings.Contains(relSlash, "/"+dir+"/")
}

func applyOrCheck(rootDir string, write bool, files map[string][]byte) error {
	root, err := os.OpenRoot(rootDir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()

	changed, err := changedBindings(root, files)
	if err != nil {
		return err
	}
	if len(changed) == 0 {
		return nil
	}
	if !write {
		return fmt.Errorf("stale bindings, regenerate with the same arguments:\n%s", strings.Join(changed, "\n"))
	}
	for _, rel := range changed {
		if err := root.MkdirAll(path.Dir(rel), 0o750); err != nil {
			return err
		}
		if err := root.WriteFile(rel, files[rel], 0o600); err != nil {
			return err
		}
	}
	return nil
}

func changedBindings(root *os.Root, files map[string][]byte) ([]string, error) {
	paths := make([]string, 0, len(files))
	for p := range files {
		paths = append(paths, p)
	}
	slices.Sort(paths)

	var changed []string
	for _, rel := range paths {
		if err := ensureNoSymlink(root.Name(), rel); err != nil {
			return nil, err
		}
		current, err := root.ReadFile(rel)
		exists := err == nil
		if err != nil && !errors.Is(err, fs.ErrNotExist) {
			return nil, err
		}
		if exists && bytes.Equal(current, files[rel]) {
			continue
		}
		if exists && !isGenerated(current) {
			return nil, fmt.Errorf("review local file %s: missing generated code marker", rel)
		}
		changed = append(changed, rel)
	}
	return changed, nil
}

func ensureNoSymlink(rootDir, relSlash string) error {
	var component string
	for part := range strings.SplitSeq(relSlash, "/") {
		component = path.Join(component, part)
		info, err := os.Lstat(filepath.Join(rootDir, filepath.FromSlash(component)))
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("refusing symlink at %s: symbolic link component %s", relSlash, component)
		}
	}
	return nil
}

func isGenerated(data []byte) bool {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "", data, parser.PackageClauseOnly|parser.ParseComments)
	if err != nil {
		return false
	}
	return ast.IsGenerated(f)
}
