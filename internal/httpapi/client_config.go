package httpapi

import (
	"cmp"
	_ "embed"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"

	cursedapi "github.com/zerolink-m/cursedapi-go"
)

const (
	clientConfigPath         = "/v1/config"
	clientConfigFrontendPath = clientConfigPath + "/frontend"
	clientConfigStreamsPath  = clientConfigFrontendPath + "/supported_streams"
	clientConfigTimePath     = clientConfigPath + "/time"

	frontendUpdateAvailable = "FRONTEND_UPDATE_AVAILABLE"
	frontendUpdateNeeded    = "FRONTEND_UPDATE_NEEDED"
)

// The Go slice reads the pinned public policy at startup; unlike Python, it
// does not watch a mutable deployment file or refresh the policy at runtime.
// A malformed bundled policy is a startup error.
//
//go:embed frontend_versions.json
var bundledFrontendVersions []byte

func (s *server) registerClientConfig(version string) error {
	rules, err := parseFrontendRules(bundledFrontendVersions)
	if err != nil {
		return err
	}
	return s.registerClientConfigRoutes(version, rules)
}

func (s *server) registerClientConfigRoutes(version string, rules []frontendRule) error {
	if _, err := s.api.Profile.Register(frontendUpdateAvailable, "384", "A frontend update is available.", http.StatusOK); err != nil {
		return err
	}
	if _, err := s.api.Profile.Register(frontendUpdateNeeded, "387", "The frontend version is outdated: update required.", http.StatusForbidden); err != nil {
		return err
	}
	frontend := func(*cursedapi.Context) (any, error) {
		return cursedapi.Record{"config": cursedapi.Record{"version": version}}, nil
	}
	serverTime := func(*cursedapi.Context) (any, error) {
		return cursedapi.Record{"time": s.now().Unix()}, nil
	}
	compatibility := func(c *cursedapi.Context) (any, error) {
		return checkFrontendVersion(c.Request.URL.RawQuery, version, rules)
	}
	for _, rt := range []struct {
		path    string
		handler cursedapi.Handler
	}{
		{clientConfigFrontendPath, frontend},
		{clientConfigTimePath, s.limitClientConfig(serverTime)},
		{clientConfigPath, s.limitClientConfig(compatibility)},
	} {
		if err := s.api.Action(http.MethodGet, rt.path, s.withMetadata(rt.handler)); err != nil {
			return err
		}
		if err := s.registerEndpointDiscovery(rt.path, http.MethodGet, s.clientConfigContract(rt.path)); err != nil {
			return err
		}
	}
	return nil
}

func (s *server) serveClientConfig(w http.ResponseWriter, r *http.Request) bool {
	if s.clientSupportedStreams && r.URL.Path == clientConfigStreamsPath && r.Method == http.MethodGet {
		s.api.ServeHTTP(w, r)
		return true
	}
	path, schema := discoveryTarget(r.URL.Path)
	switch path {
	case clientConfigFrontendPath, clientConfigTimePath, clientConfigPath:
	default:
		return false
	}
	if schema {
		s.serveEndpointSchema(w, r)
		return true
	}
	switch r.Method {
	case http.MethodGet, http.MethodOptions:
		s.api.ServeHTTP(w, r)
	default:
		w.Header().Set("Allow", "GET, OPTIONS")
		s.writeError(w, r, s.api.Profile.ByNumber("226"), "Method Not Allowed")
	}
	return true
}

func (s *server) limitClientConfig(next cursedapi.Handler) cursedapi.Handler {
	var limit pointLimiter
	return func(c *cursedapi.Context) (any, error) {
		const burst, refill = 20, 120.0 / 60
		r := c.Request
		now := s.now()
		remaining, retry := limit.take(s.clientIP(r), now, burst, refill)
		if retry > 0 {
			info := r.Context().Value(requestKey{}).(requestInfo)
			writeLimitHeaders(info.overrides, now, remaining, retry, burst, refill)
			return nil, &cursedapi.Error{Name: "TOO_MANY_ENDPOINT_REQUESTS", Detail: "Слишком много запросов, попробуйте позже"}
		}
		return next(c)
	}
}

func checkFrontendVersion(query, version string, rules []frontendRule) (any, error) {
	needsUpdate := &cursedapi.Error{Name: frontendUpdateNeeded, Detail: "Требуется обновление фронтенда"}
	v, present := frontendVersionQuery(query)
	if !present {
		return nil, needsUpdate
	}
	parts := clientVersionRE.FindStringSubmatch(normalizeFrontendVersion(v))
	if parts == nil {
		return nil, &cursedapi.Error{
			Name: "INVALID_REQUEST", Detail: "Параметр v имеет неверный формат",
			Data: cursedapi.Record{"query": cursedapi.Record{"v": cursedapi.Record{
				"error": "must match vMAJOR.MINOR.PATCH-Release|Beta|Alpha",
			}}},
		}
	}
	code, matched := resolveFrontendVersion(parts, rules)
	if !matched || code == 67 {
		return nil, needsUpdate
	}
	result := cursedapi.Result{Data: cursedapi.Record{"config": cursedapi.Record{"version": v, "actual_version": version}}}
	if code == 5 {
		result.Code = frontendUpdateAvailable
	}
	return result, nil
}

func frontendVersionQuery(query string) (version string, present bool) {
	// Starlette uses the last occurrence, preserves bare/empty values, and
	// treats semicolons as part of the value rather than the query separator.
	for param := range strings.SplitSeq(query, "&") {
		key, value, _ := strings.Cut(param, "=")
		if key, err := url.QueryUnescape(key); err == nil && key == "v" {
			// An invalid percent escape cannot form a valid version anyway.
			version, _ = url.QueryUnescape(value)
			present = true
		}
	}
	return version, present
}

var (
	clientVersionRE = regexp.MustCompile(`^v([0-9]{1,2})\.([0-9]{1,2})\.([0-9]{1,2})-(Release|Beta|Alpha)$`)
	versionFieldRE  = `([0-9]{1,2}|\([0-9]{1,2}-[0-9]{1,2}\)|\*)`
	frontendRuleRE  = regexp.MustCompile(`^v` + versionFieldRE + `\.` + versionFieldRE + `\.` + versionFieldRE + `-(Release|Beta|Alpha|\*)$`)
)

func normalizeFrontendVersion(v string) string {
	// Python's \d accepts Unicode decimal digits and its $ can match just
	// before a single terminal newline. Preserve the raw v for the response.
	return strings.Map(func(r rune) rune {
		if r <= unicode.MaxASCII || !unicode.IsDigit(r) {
			return r
		}
		for _, span := range unicode.Digit.R16 {
			if r >= rune(span.Lo) && r <= rune(span.Hi) && (r-rune(span.Lo))%rune(span.Stride) == 0 {
				return '0' + ((r-rune(span.Lo))/rune(span.Stride))%10
			}
		}
		for _, span := range unicode.Digit.R32 {
			if r >= rune(span.Lo) && r <= rune(span.Hi) && (r-rune(span.Lo))%rune(span.Stride) == 0 {
				return '0' + ((r-rune(span.Lo))/rune(span.Stride))%10
			}
		}
		return r
	}, strings.TrimSuffix(v, "\n"))
}

type frontendRange struct{ lo, hi int }

type frontendRank struct{ exact, width, wildcards int }

type frontendRule struct {
	fields  [3]frontendRange
	channel string
	code    int
	rank    frontendRank
}

func parseFrontendRules(data []byte) ([]frontendRule, error) {
	var policy struct {
		Versions map[string]int `json:"versions"`
	}
	if err := json.Unmarshal(data, &policy); err != nil {
		return nil, fmt.Errorf("load frontend versions: %w", err)
	}
	if policy.Versions == nil {
		return nil, fmt.Errorf("load frontend versions: missing versions object")
	}
	rules := make([]frontendRule, 0, len(policy.Versions))
	for pattern, code := range policy.Versions {
		parts := frontendRuleRE.FindStringSubmatch(normalizeFrontendVersion(pattern))
		if parts == nil {
			return nil, fmt.Errorf("invalid frontend version pattern %q", pattern)
		}
		rule := frontendRule{channel: parts[4], code: code}
		if rule.channel == "*" {
			rule.rank.wildcards++
		} else {
			rule.rank.exact++
		}
		for i, field := range parts[1:4] {
			if field == "*" {
				rule.fields[i] = frontendRange{0, 99}
				rule.rank.wildcards++
				continue
			}
			loText, hiText, hasRange := strings.Cut(strings.Trim(field, "()"), "-")
			lo, _ := strconv.Atoi(loText) // validated by frontendRuleRE
			hi := lo
			if hasRange {
				hi, _ = strconv.Atoi(hiText)
			}
			if lo > hi {
				return nil, fmt.Errorf("reversed range in frontend version pattern %q", pattern)
			}
			rule.fields[i] = frontendRange{lo, hi}
			rule.rank.width += hi - lo + 1
			if lo == hi {
				rule.rank.exact++
			}
		}
		rules = append(rules, rule)
	}
	return rules, nil
}

func (r frontendRule) matches(fields [3]int, channel string) bool {
	if r.channel != "*" && r.channel != channel {
		return false
	}
	for i, field := range r.fields {
		if fields[i] < field.lo || fields[i] > field.hi {
			return false
		}
	}
	return true
}

func resolveFrontendVersion(parts []string, rules []frontendRule) (int, bool) {
	var fields [3]int
	for i, value := range parts[1:4] {
		fields[i], _ = strconv.Atoi(value) // validated by clientVersionRE
	}
	var best frontendRule
	ties := 0
	for _, rule := range rules {
		if !rule.matches(fields, parts[4]) {
			continue
		}
		// Most exact fields, then narrowest ranges, then fewest wildcards.
		order := cmp.Or(cmp.Compare(best.rank.exact, rule.rank.exact),
			cmp.Compare(rule.rank.width, best.rank.width), cmp.Compare(rule.rank.wildcards, best.rank.wildcards))
		if ties == 0 || order < 0 {
			best, ties = rule, 1
		} else if order == 0 {
			// Uniform random selection among equally specific matches, as in Python.
			ties++
			if rand.IntN(ties) == 0 {
				best = rule
			}
		}
	}
	return best.code, ties > 0
}
