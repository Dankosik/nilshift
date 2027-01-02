// Package testevents parses and verifies Go test JSON event streams without skips or silent omissions.
package testevents

import (
	"bufio"
	"bytes"
	"cmp"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
)

// RequiredTest identifies a package and test or subtest name that must pass once.
type RequiredTest struct {
	// Package is the Go import path reported in go test -json events.
	Package string
	// Test is the test or subtest name reported in go test -json events.
	Test string
}

// GoTestResult summarizes the verified packages and tests from a go test -json run.
type GoTestResult struct {
	// Packages lists import paths that executed at least one passing test.
	Packages []string
	// EmptyPackages lists import paths reported with no test files.
	EmptyPackages []string
	// Tests lists every passing test and subtest in sorted order.
	Tests []RequiredTest
}

type testEvent struct {
	Action      string `json:"Action"`
	Package     string `json:"Package"`
	Test        string `json:"Test"`
	Output      string `json:"Output"`
	OutputType  string `json:"OutputType"`
	ImportPath  string `json:"ImportPath"`
	FailedBuild string `json:"FailedBuild"`
}

// EventVerifier consumes go test -json streams and verifies all outcomes and required tests.
type EventVerifier struct {
	liveOut       io.Writer
	activePkgs    map[string]int
	activeTests   map[RequiredTest]int
	emptyPkgs     map[string]bool
	passedPkgs    map[string]bool
	passedTests   map[RequiredTest]int
	pkgOutputs    map[string]*strings.Builder
	testOutputs   map[RequiredTest]*strings.Builder
	failedPkgs    []string
	failedTests   []RequiredTest
	skippedPkgs   []string
	skippedTests  []RequiredTest
	buildFailures []string
	buildOutput   strings.Builder
	eventCount    int
	parseErr      error
}

// NewEventVerifier returns a verifier that optionally forwards non-frame output to liveOut.
func NewEventVerifier(liveOut io.Writer) *EventVerifier {
	return &EventVerifier{
		liveOut:     liveOut,
		activePkgs:  map[string]int{},
		activeTests: map[RequiredTest]int{},
		emptyPkgs:   map[string]bool{},
		passedPkgs:  map[string]bool{},
		passedTests: map[RequiredTest]int{},
		pkgOutputs:  map[string]*strings.Builder{},
		testOutputs: map[RequiredTest]*strings.Builder{},
	}
}

// VerifyGoTestResult parses stdout as a go test -json stream and verifies runErr and required tests.
func VerifyGoTestResult(stdout, stderr []byte, runErr error, required ...RequiredTest) (GoTestResult, error) {
	v := NewEventVerifier(nil)
	v.Read(bytes.NewReader(stdout))
	return v.Verify(stderr, runErr, required...)
}

// Read drains r line by line and records every go test JSON event until EOF or read error.
func (v *EventVerifier) Read(r io.Reader) {
	br := bufio.NewReader(r)
	for {
		line, err := br.ReadBytes('\n')
		if len(line) > 0 && v.parseErr == nil {
			v.consumeLine(line)
		}
		if err != nil {
			if !errors.Is(err, io.EOF) && v.parseErr == nil {
				v.parseErr = fmt.Errorf("read go test JSON stream: %w", err)
			}
			return
		}
	}
}

func (v *EventVerifier) consumeLine(line []byte) {
	if !bytes.HasSuffix(line, []byte{'\n'}) {
		v.parseErr = fmt.Errorf("truncated go test JSON output: %q", string(line))
		return
	}
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		v.parseErr = errors.New("unexpected empty line in go test JSON output")
		return
	}
	var ev testEvent
	if err := json.Unmarshal(trimmed, &ev); err != nil {
		v.parseErr = fmt.Errorf("malformed go test JSON event %q: %w", string(trimmed), err)
		return
	}
	if ev.Action == "" {
		v.parseErr = fmt.Errorf("go test JSON event missing Action: %q", string(trimmed))
		return
	}
	v.eventCount++

	switch ev.Action {
	case "build-output":
		v.buildOutput.WriteString(ev.Output)
		v.writeLive(ev.Output, ev.OutputType)
	case "build-fail":
		v.buildFailures = append(v.buildFailures, cmp.Or(ev.ImportPath, ev.Package, "<unknown>"))
	case "start":
		v.recordStart(ev, trimmed)
	case "run":
		v.recordRun(ev, trimmed)
	case "output":
		v.recordOutput(ev)
	case "pass":
		v.recordPass(ev, trimmed)
	case "fail":
		v.recordFail(ev)
	case "skip":
		v.recordSkip(ev)
	case "pause", "cont", "bench", "attr", "artifacts":
	default:
		v.parseErr = fmt.Errorf("unknown go test JSON action %q", ev.Action)
	}
}

func (v *EventVerifier) recordStart(ev testEvent, raw []byte) {
	if ev.Package == "" {
		v.parseErr = fmt.Errorf("start event missing Package: %q", string(raw))
		return
	}
	v.activePkgs[ev.Package]++
}

func (v *EventVerifier) recordRun(ev testEvent, raw []byte) {
	if ev.Package == "" || ev.Test == "" {
		v.parseErr = fmt.Errorf("run event missing Package or Test: %q", string(raw))
		return
	}
	if v.activePkgs[ev.Package] == 0 {
		v.parseErr = fmt.Errorf("run without package start for %s.%s", ev.Package, ev.Test)
		return
	}
	v.activeTests[RequiredTest{Package: ev.Package, Test: ev.Test}]++
}

func (v *EventVerifier) recordOutput(ev testEvent) {
	if ev.Test == "" && ev.Package != "" {
		if strings.HasSuffix(ev.Output, "\t"+ev.Package+"\t[no test files]\n") {
			v.emptyPkgs[ev.Package] = true
			return
		}
		appendOutput(v.pkgOutputs, ev.Package, ev.Output)
	} else if ev.Test != "" && ev.Package != "" {
		appendOutput(v.testOutputs, RequiredTest{Package: ev.Package, Test: ev.Test}, ev.Output)
	}
	v.writeLive(ev.Output, ev.OutputType)
}

func (v *EventVerifier) recordPass(ev testEvent, raw []byte) {
	if ev.Test != "" {
		key := RequiredTest{Package: ev.Package, Test: ev.Test}
		if v.activeTests[key] == 0 {
			v.parseErr = fmt.Errorf("pass without run for %s.%s", ev.Package, ev.Test)
			return
		}
		decrement(v.activeTests, key)
		v.passedTests[key]++
		return
	}
	if ev.Package == "" {
		v.parseErr = fmt.Errorf("package pass missing Package: %q", string(raw))
		return
	}
	if v.activePkgs[ev.Package] == 0 {
		v.parseErr = fmt.Errorf("package pass without start for %s", ev.Package)
		return
	}
	decrement(v.activePkgs, ev.Package)
	v.passedPkgs[ev.Package] = true
}

func (v *EventVerifier) recordFail(ev testEvent) {
	if ev.Test != "" {
		key := RequiredTest{Package: ev.Package, Test: ev.Test}
		decrement(v.activeTests, key)
		v.failedTests = append(v.failedTests, key)
		return
	}
	decrement(v.activePkgs, ev.Package)
	v.failedPkgs = append(v.failedPkgs, ev.Package)
	if ev.FailedBuild != "" {
		v.buildFailures = append(v.buildFailures, ev.FailedBuild)
	}
}

func (v *EventVerifier) recordSkip(ev testEvent) {
	if ev.Test != "" {
		key := RequiredTest{Package: ev.Package, Test: ev.Test}
		decrement(v.activeTests, key)
		v.skippedTests = append(v.skippedTests, key)
		return
	}
	decrement(v.activePkgs, ev.Package)
	if !v.emptyPkgs[ev.Package] {
		v.skippedPkgs = append(v.skippedPkgs, ev.Package)
	}
}

func (v *EventVerifier) writeLive(output, outputType string) {
	if v.liveOut != nil && outputType != "frame" {
		_, _ = io.WriteString(v.liveOut, output)
	}
}

// Verify checks the accumulated events against runErr and required tests.
func (v *EventVerifier) Verify(stderr []byte, runErr error, required ...RequiredTest) (GoTestResult, error) {
	problems := v.collectProblems(runErr, required)
	if len(problems) > 0 {
		return GoTestResult{}, v.formatFailure(problems, stderr)
	}
	return v.buildResult(), nil
}

func (v *EventVerifier) collectProblems(runErr error, required []RequiredTest) []string {
	var problems []string
	if runErr != nil {
		problems = append(problems, fmt.Sprintf("process exited with error: %v", runErr))
	}
	if v.parseErr != nil {
		problems = append(problems, v.parseErr.Error())
	}
	if v.eventCount == 0 {
		problems = append(problems, "no go test JSON events produced")
	}
	if len(v.buildFailures) > 0 {
		problems = append(problems, fmt.Sprintf("build failures: %v", v.buildFailures))
	}
	if len(v.failedPkgs) > 0 {
		problems = append(problems, fmt.Sprintf("failed packages: %v", v.failedPkgs))
	}
	if len(v.failedTests) > 0 {
		problems = append(problems, fmt.Sprintf("failed tests: %v", v.failedTests))
	}
	if len(v.skippedTests) > 0 {
		problems = append(problems, fmt.Sprintf("skipped tests: %v", v.skippedTests))
	}
	if len(v.skippedPkgs) > 0 {
		problems = append(problems, fmt.Sprintf("skipped packages: %v", v.skippedPkgs))
	}
	if len(v.activePkgs) > 0 {
		problems = append(problems, fmt.Sprintf("unfinished packages: %v", slices.Sorted(maps.Keys(v.activePkgs))))
	}
	if len(v.activeTests) > 0 {
		keys := make([]string, 0, len(v.activeTests))
		for test := range v.activeTests {
			keys = append(keys, test.Package+"."+test.Test)
		}
		slices.Sort(keys)
		problems = append(problems, fmt.Sprintf("unfinished tests: %v", keys))
	}
	if len(v.passedTests) == 0 && v.parseErr == nil && runErr == nil {
		problems = append(problems, "no tests passed")
	}
	for _, req := range required {
		if req.Package == "" || req.Test == "" {
			problems = append(problems, fmt.Sprintf("invalid required test %+v", req))
			continue
		}
		if count := v.passedTests[req]; count != 1 {
			problems = append(problems, fmt.Sprintf("required test %s.%s passed %d times, want 1", req.Package, req.Test, count))
			continue
		}
		if !v.passedPkgs[req.Package] {
			problems = append(problems, fmt.Sprintf("required package %s did not finish with pass", req.Package))
		}
	}
	return problems
}

func (v *EventVerifier) buildResult() GoTestResult {
	tests := slices.Collect(maps.Keys(v.passedTests))
	slices.SortFunc(tests, func(a, b RequiredTest) int {
		return cmp.Or(cmp.Compare(a.Package, b.Package), cmp.Compare(a.Test, b.Test))
	})
	executedPkgs := make(map[string]struct{}, len(v.passedPkgs))
	for _, test := range tests {
		if v.passedPkgs[test.Package] {
			executedPkgs[test.Package] = struct{}{}
		}
	}
	return GoTestResult{
		Packages:      slices.Sorted(maps.Keys(executedPkgs)),
		EmptyPackages: slices.Sorted(maps.Keys(v.emptyPkgs)),
		Tests:         tests,
	}
}

func (v *EventVerifier) formatFailure(problems []string, stderr []byte) error {
	var b strings.Builder
	b.WriteString(strings.Join(problems, "; "))
	if buildText := strings.TrimSpace(v.buildOutput.String()); buildText != "" {
		b.WriteString("\nbuild output:\n")
		b.WriteString(buildText)
	}
	for _, fp := range v.failedPkgs {
		writeSection(&b, "failed package output ("+fp+")", v.pkgOutputs[fp])
	}
	for _, ft := range v.failedTests {
		writeSection(&b, "failed test output ("+ft.Package+"."+ft.Test+")", v.testOutputs[ft])
	}
	if errText := strings.TrimSpace(string(stderr)); errText != "" {
		b.WriteString("\nstderr:\n")
		b.WriteString(errText)
	}
	return errors.New(b.String())
}

func appendOutput[K comparable](outputs map[K]*strings.Builder, key K, text string) {
	out := outputs[key]
	if out == nil {
		out = &strings.Builder{}
		outputs[key] = out
	}
	out.WriteString(text)
}

func writeSection(b *strings.Builder, header string, out *strings.Builder) {
	if out == nil {
		return
	}
	if text := strings.TrimSpace(out.String()); text != "" {
		b.WriteString("\n")
		b.WriteString(header)
		b.WriteString(":\n")
		b.WriteString(text)
	}
}

func decrement[K comparable](counts map[K]int, key K) {
	if n := counts[key]; n <= 1 {
		delete(counts, key)
		return
	}
	counts[key]--
}
