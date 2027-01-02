package main

import (
	"cmp"
	"fmt"
	"maps"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode"

	"example.com/backend/dev/checknoskip/testevents"
)

type indexedShard struct {
	index int
	total int
}

type indexedShardSpec struct {
	prefix   string
	pkg      string
	parallel int
	weights  map[string]int
}

var indexedShardSpecs = []indexedShardSpec{
	{
		prefix:   "adoption-",
		pkg:      "tests/adoption",
		parallel: 1,
		weights: map[string]int{
			"TestInvitationObligations":          4,
			"TestBookingAdoption":                3,
			"TestCache":                          3,
			"TestData":                           3,
			"TestInvitationsRollout":             3,
			"TestRoleProvisionedUpgrade":         3,
			"TestStandaloneLibraryAdoptionModes": 3,
			"TestEstimateHistoryRollout":         2,
			"TestEstimateSchemaDrift":            2,
			"TestHallsUpgrade":                   2,
			"TestInvitationEventMailAdoption":    2,
			"TestInvitations":                    2,
			"TestInventoryPaymentsSagaAdoption":  2,
			"TestMuseumAdoption":                 2,
			"TestSignedActAdoption":              2,
			"TestTemplateDay0":                   2,
		},
	},
	{
		prefix:   "integration-invitations-",
		pkg:      "tests/integration/invitations/integration",
		parallel: 2,
		weights: map[string]int{
			"TestInvitationsEventMail":    3,
			"TestInvitationsJobsDispatch": 3,
			"TestInvitationsBase":         2,
			"TestInvitationsEventsCore":   2,
			"TestInvitationsJobsHTTP":     2,
			"TestInvitationsMigrations":   1,
		},
	},
}

func resolveShard(shard, module string, integPkgs []string, listTests func(pkg string) ([]string, error)) (shardPlan, error) {
	for _, spec := range indexedShardSpecs {
		s, ok, err := parseIndexedShard(shard, spec.prefix)
		if err != nil {
			return shardPlan{}, err
		}
		if ok {
			tests, err := listTests(spec.pkg)
			if err != nil {
				return shardPlan{}, err
			}
			return selectTestShard(shard, module, spec, s, tests)
		}
	}

	pred, flags, ok := packageShardSpec(shard)
	if !ok {
		return shardPlan{}, fmt.Errorf("unknown shard: %s", shard)
	}
	var chosen []string
	for _, p := range integPkgs {
		if pred(p) {
			chosen = append(chosen, p)
		}
	}
	if len(chosen) == 0 {
		return shardPlan{}, fmt.Errorf("shard %s matched no packages", shard)
	}
	testArgs := make([]string, 0, len(flags)+len(chosen))
	testArgs = append(testArgs, flags...)
	for _, p := range chosen {
		testArgs = append(testArgs, "./"+p)
	}
	return shardPlan{
		testArgs:         testArgs,
		requiredPackages: chosen,
	}, nil
}

func parseIndexedShard(shard, prefix string) (indexedShard, bool, error) {
	rest, ok := strings.CutPrefix(shard, prefix)
	if !ok {
		return indexedShard{}, false, nil
	}
	left, right, ok := strings.Cut(rest, "/")
	if !ok {
		return indexedShard{}, false, nil
	}
	idx, err1 := strconv.Atoi(left)
	total, err2 := strconv.Atoi(right)
	if err1 != nil || err2 != nil || total < 1 || idx < 0 || idx >= total {
		return indexedShard{}, true, fmt.Errorf("invalid test shard: %s", shard)
	}
	return indexedShard{index: idx, total: total}, true, nil
}

func balanceTestShards(tests []string, weights map[string]int, total int) [][]string {
	weight := func(name string) int {
		if w := weights[name]; w > 0 {
			return w
		}
		return 1
	}
	ordered := slices.Clone(tests)
	slices.SortFunc(ordered, func(a, b string) int {
		if c := cmp.Compare(weight(b), weight(a)); c != 0 {
			return c
		}
		return cmp.Compare(a, b)
	})
	buckets := make([][]string, total)
	loads := make([]int, total)
	for _, name := range ordered {
		best := 0
		for i := 1; i < total; i++ {
			if loads[i] < loads[best] || (loads[i] == loads[best] && len(buckets[i]) < len(buckets[best])) {
				best = i
			}
		}
		buckets[best] = append(buckets[best], name)
		loads[best] += weight(name)
	}
	for i := range buckets {
		slices.Sort(buckets[i])
	}
	return buckets
}

func selectTestShard(shard, module string, spec indexedShardSpec, s indexedShard, tests []string) (shardPlan, error) {
	selected := balanceTestShards(tests, spec.weights, s.total)[s.index]
	if len(selected) == 0 {
		return shardPlan{}, fmt.Errorf("shard %s matched no tests in %s", shard, spec.pkg)
	}
	quoted := make([]string, len(selected))
	reqTests := make([]testevents.RequiredTest, len(selected))
	fullPkg := module + "/" + spec.pkg
	for i, name := range selected {
		quoted[i] = regexp.QuoteMeta(name)
		reqTests[i] = testevents.RequiredTest{Package: fullPkg, Test: name}
	}
	pattern := "^(" + strings.Join(quoted, "|") + ")$"
	return shardPlan{
		testArgs:         []string{fmt.Sprintf("-parallel=%d", spec.parallel), "-run", pattern, "./" + spec.pkg},
		requiredPackages: []string{spec.pkg},
		requiredTests:    reqTests,
	}, nil
}

func packageShardSpec(shard string) (pred func(string) bool, flags []string, ok bool) {
	hasPrefix := func(p, prefix string) bool {
		return p == prefix || strings.HasPrefix(p, prefix+"/")
	}
	isMessaging := func(p string) bool { return hasPrefix(p, "tests/messaging") && p != "tests/messaging/database" }
	isMessagingAudit := func(p string) bool { return hasPrefix(p, "tests/messaging/audit") }
	isMessagingCore := func(p string) bool {
		return p == "tests/messaging/integration" || hasPrefix(p, "tests/messaging/projection")
	}
	isInvitations := func(p string) bool { return hasPrefix(p, "tests/integration/invitations") }
	isPayments := func(p string) bool {
		return hasPrefix(p, "tests/integration/payments") || hasPrefix(p, "tests/authentication/confirm")
	}
	isServices := func(p string) bool {
		rel, service := strings.CutPrefix(p, "tests/integration/")
		return hasPrefix(p, "examples") || hasPrefix(p, "tests/contract/rpc") ||
			service && strings.Contains(rel+"/", "/integration/") && !isInvitations(p) && !isPayments(p)
	}
	isE2EOrResilience := func(p string) bool {
		return hasPrefix(p, "tests/e2e") || hasPrefix(p, "tests/resilience")
	}

	switch shard {
	case "integration-messaging":
		return isMessaging, []string{"-parallel=2"}, true
	case "integration-messaging-audit":
		return isMessagingAudit, []string{"-parallel=2"}, true
	case "integration-messaging-core":
		return isMessagingCore, []string{"-parallel=2"}, true
	case "integration-messaging-orders":
		return func(p string) bool { return isMessaging(p) && !isMessagingAudit(p) && !isMessagingCore(p) },
			[]string{"-parallel=2"}, true
	case "integration-invitations":
		return isInvitations, []string{"-parallel=2"}, true
	case "integration-payments":
		return isPayments, []string{"-parallel=2"}, true
	case "integration-other":
		return isServices, []string{"-p=1", "-parallel=1"}, true
	case "tests-e2e-and-resilience":
		return isE2EOrResilience, []string{"-parallel=2"}, true
	case "tests-and-platform":
		return func(p string) bool {
			return p != "tests/adoption" && !isServices(p) && !isMessaging(p) && !isInvitations(p) && !isPayments(p) && !isE2EOrResilience(p)
		}, []string{"-parallel=2"}, true
	default:
		return nil, nil, false
	}
}

func requiredPackagesForArgs(args []string, dir, module string, base map[string]listedPkg, layout repoLayout) []string {
	cleanDir := filepath.ToSlash(filepath.Clean(dir))
	if dir == "" {
		cleanDir = "."
	}
	if cleanDir == "tests" {
		return requiredTestsModulePackages(args, module, base, layout)
	}
	return requiredRootModulePackages(args, module, base, layout)
}

func requiredTestsModulePackages(args []string, module string, base map[string]listedPkg, layout repoLayout) []string {
	req := map[string]struct{}{}
	if slices.Contains(args, "./...") {
		if layout.hasTests {
			req["contract"] = struct{}{}
			req["integration/invitations/internal/svc"] = struct{}{}
			if hasBuildTag(args, "integration") {
				req["adoption"] = struct{}{}
				req["authentication"] = struct{}{}
				req["e2e"] = struct{}{}
				req["integration/jetstream"] = struct{}{}
			}
		} else {
			addListedRequiredPackages(req, module, base)
		}
	}
	if layout.hasTests && hasBuildTag(args, "keycloak") {
		req["authentication/keycloak"] = struct{}{}
	}
	return slices.Sorted(maps.Keys(req))
}

func requiredRootModulePackages(args []string, module string, base map[string]listedPkg, layout repoLayout) []string {
	req := map[string]struct{}{}
	if slices.Contains(args, "./...") {
		addListedRequiredPackages(req, module, base)
		if layout.hasExamples {
			req["examples/http/cmd/api"] = struct{}{}
			req["examples/rpc"] = struct{}{}
			req["examples/worker"] = struct{}{}
		}
		if layout.hasTests && !layout.testsSplit {
			req["tests/contract"] = struct{}{}
			req["tests/integration/invitations/internal/svc"] = struct{}{}
		}
		if hasBuildTag(args, "integration") {
			addRootIntegrationRequiredPackages(req, layout)
		}
	}
	if layout.hasTests && hasBuildTag(args, "keycloak") {
		req["tests/authentication/keycloak"] = struct{}{}
	}
	return slices.Sorted(maps.Keys(req))
}

func addListedRequiredPackages(req map[string]struct{}, module string, base map[string]listedPkg) {
	prefix := module + "/"
	for importPath, pkg := range base {
		rel, ok := strings.CutPrefix(importPath, prefix)
		if !ok {
			continue
		}
		if pkg.hasTests() ||
			strings.HasPrefix(rel, "dev/") ||
			(strings.HasPrefix(rel, "internal/platform/") && !strings.HasSuffix(path.Base(rel), "test")) {
			req[rel] = struct{}{}
		}
	}
}

func addRootIntegrationRequiredPackages(req map[string]struct{}, layout repoLayout) {
	if layout.hasExamples {
		req["examples/invitations/integration"] = struct{}{}
		req["examples/audit/integration"] = struct{}{}
		req["examples/worker/integration"] = struct{}{}
	}
	if !layout.hasTests || layout.testsSplit {
		return
	}
	req["tests/adoption"] = struct{}{}
	req["tests/authentication"] = struct{}{}
	req["tests/e2e"] = struct{}{}
	req["tests/integration/jetstream"] = struct{}{}
}

func hasBuildTag(args []string, tag string) bool {
	for i := range args {
		var raw string
		switch {
		case strings.HasPrefix(args[i], "-tags="):
			raw = strings.TrimPrefix(args[i], "-tags=")
		case strings.HasPrefix(args[i], "--tags="):
			raw = strings.TrimPrefix(args[i], "--tags=")
		case (args[i] == "-tags" || args[i] == "--tags") && i+1 < len(args):
			raw = args[i+1]
		default:
			continue
		}
		for part := range strings.FieldsFuncSeq(raw, func(r rune) bool { return r == ',' || unicode.IsSpace(r) }) {
			if part == tag {
				return true
			}
		}
	}
	return false
}
