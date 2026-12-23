package catalog

import (
	"cmp"
	"math"
	"slices"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/HMetcalfeW/mcp-hub/internal/guard"
	"github.com/HMetcalfeW/mcp-hub/internal/servercfg"
)

const (
	untrustedLastError = "untrusted repo config; run 'hub trust'"

	defaultSearchLimit = 6
	maxSearchLimit     = 50
	maxSummaryBytes    = 160

	bm25K1               = 1.2
	weightToolName       = 6.0
	weightServerTags     = 3.5
	weightParams         = 2.5
	weightDescription    = 1.0
	bToolName            = 0.5
	bServerTags          = 0.3
	bParams              = 0.3
	bDescription         = 0.75
	boostExactCanonical  = 50.0
	boostExactToolName   = 30.0
	boostAllTermsMatched = 8.0
	// A part of a word or a plural counts for this share of a whole word.
	weightPartial = 0.7
	// Shorter query words do not match the start of a longer word.
	minPrefixRunes = 3
	// A shorter plural or singular would be a single letter.
	minFormRunes = 2
	// Further words of a query are ignored, so that its cost stays bounded.
	maxQueryTerms = 32
)

// SearchRequest specifies identifier search, server listing, or schema expansion parameters.
type SearchRequest struct {
	Query  string   `json:"query,omitempty"`
	Server string   `json:"server,omitempty"` // "" = all active, "*" = list servers + status, "<name>" = single server
	IDs    []string `json:"ids,omitempty"`
	Limit  int      `json:"limit,omitempty"` // default 6, max 50
}

// ServerSummary describes a configured server's catalog status and metadata.
type ServerSummary struct {
	Name      string   `json:"name"`
	Status    string   `json:"status"` // "indexed", "unindexed", "error", "auth_required", or "untrusted"
	ToolCount int      `json:"tool_count"`
	Tags      []string `json:"tags,omitempty"`
	Profiles  []string `json:"profiles,omitempty"`
	LastError string   `json:"last_error,omitempty"`
}

// ToolMatch is a compact discovery hit returned by Search.
type ToolMatch struct {
	ID        string     `json:"id"`
	Server    string     `json:"server"`
	Name      string     `json:"name"`
	Tier      guard.Tier `json:"tier"`
	Signature string     `json:"signature"`
	Summary   string     `json:"summary,omitempty"`
}

// ToolDetail is an expanded tool definition returned when Search resolves IDs.
type ToolDetail struct {
	ID             string               `json:"id"`
	Server         string               `json:"server"`
	Name           string               `json:"name"`
	Tier           guard.Tier           `json:"tier"`
	Signature      string               `json:"signature"`
	Description    string               `json:"description,omitempty"`
	InputSchema    any                  `json:"input_schema,omitempty"`
	OutputSchema   any                  `json:"output_schema,omitempty"`
	Annotations    *mcp.ToolAnnotations `json:"annotations,omitempty"`
	DefinitionHash string               `json:"definition_hash"`
}

// SearchResponse aggregates server summaries, compact matches, and expanded tool details.
type SearchResponse struct {
	Servers      []ServerSummary `json:"servers,omitempty"`
	Matches      []ToolMatch     `json:"matches,omitempty"`
	Tools        []ToolDetail    `json:"tools,omitempty"`
	NotFound     []string        `json:"not_found,omitempty"`
	TotalMatches int             `json:"total_matches,omitempty"`
	// Hint says what to try next when a search finds nothing or is cut off.
	Hint string `json:"hint,omitempty"`
}

// Tokenize splits s into lowercase identifier tokens on delimiters, punctuation,
// whitespace, and camelCase / acronym boundaries without Porter stemming.
func Tokenize(s string) []string {
	var tokens []string
	var run []rune

	flush := func() {
		if len(run) == 0 {
			return
		}
		tokens = appendCamelTokens(tokens, run)
		run = run[:0]
	}

	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			run = append(run, r)
			continue
		}
		flush()
	}
	flush()
	return tokens
}

func appendCamelTokens(dst []string, run []rune) []string {
	start := 0
	for i := 1; i < len(run); i++ {
		prev := run[i-1]
		curr := run[i]
		split := (unicode.IsLower(prev) && unicode.IsUpper(curr)) ||
			(unicode.IsDigit(prev) && unicode.IsUpper(curr)) ||
			(unicode.IsUpper(prev) && unicode.IsUpper(curr) && i+1 < len(run) && unicode.IsLower(run[i+1]))
		if split {
			dst = append(dst, strings.ToLower(string(run[start:i])))
			start = i
		}
	}
	return append(dst, strings.ToLower(string(run[start:])))
}

// ServerIndexStatus reports whether name is "indexed", "unindexed", "error",
// or "auth_required" in cat relative to its live static configuration srv.
func ServerIndexStatus(cat *Catalog, name string, srv servercfg.ServerConfig) (status string, entry *ServerEntry) {
	if cat == nil {
		return StatusUnindexed, nil
	}
	e, ok := cat.Servers[name]
	if !ok {
		return StatusUnindexed, nil
	}
	copied := cloneServerEntry(e)
	if copied.StaticConfigHash != StaticConfigHash(srv) {
		return StatusUnindexed, &copied
	}
	if copied.AuthRequired {
		return StatusAuthRequired, &copied
	}
	if copied.LastError != "" {
		return StatusError, &copied
	}
	return StatusIndexed, &copied
}

// Search executes server listing (server="*"), ID schema expansion (ids[]),
// and identifier-aware weighted BM25 tool search scoped to profile.
func Search(cat *Catalog, cfg *servercfg.Config, profile string, req SearchRequest) SearchResponse {
	return SearchWithUntrusted(cat, cfg, nil, profile, req)
}

// SearchWithUntrusted executes Search while surfacing profile-matching
// untrusted repo servers in server="*" listings. Untrusted servers never enter
// tool search matches or ID schema expansion.
func SearchWithUntrusted(
	cat *Catalog,
	cfg *servercfg.Config,
	untrusted map[string]servercfg.ServerConfig,
	profile string,
	req SearchRequest,
) SearchResponse {
	if cfg == nil && len(untrusted) == 0 {
		return SearchResponse{}
	}

	activeNames, activeMap := activeServersForProfile(cfg, profile)
	untrustedNames, untrustedMap := untrustedServersForProfile(cfg, untrusted, profile)
	var resp SearchResponse

	if req.Server == "*" {
		resp.Servers = buildServerSummaries(cat, activeNames, activeMap, untrustedNames, untrustedMap)
	}

	var policy servercfg.PolicyConfig
	if cfg != nil {
		policy = cfg.Policy
	}

	if len(req.IDs) > 0 {
		resp.Tools, resp.NotFound = expandToolIDs(cat, policy, activeNames, activeMap, req.IDs)
	}

	query := strings.TrimSpace(req.Query)
	wantMatches := query != "" ||
		(req.Server != "" && req.Server != "*") ||
		(req.Server == "" && len(req.IDs) == 0)
	if !wantMatches {
		return resp
	}

	limit := normalizeSearchLimit(req.Limit)
	targetServers := selectSearchServers(req.Server, activeNames, activeMap)
	docs := buildSearchCorpus(cat, policy, targetServers, activeMap)
	resp.Matches, resp.TotalMatches = rankSearchDocs(docs, query, limit)
	oneServer := req.Server != "" && req.Server != "*"
	resp.Hint = searchHint(query, oneServer, len(resp.Matches), resp.TotalMatches, limit)
	return resp
}

// searchHint is empty unless the matches are none or only some of them. It does
// not suggest more query words for a long list, because they match more tools.
func searchHint(query string, oneServer bool, shown, total, limit int) string {
	switch {
	case shown == 0 && query == "":
		return `No tools here; server="*" lists each server's status.`
	case shown == 0:
		return `No tool matched; try other words, or server="*" to list servers.`
	case total == shown:
		return ""
	}
	var next []string
	if !oneServer {
		next = append(next, "set server")
	}
	if limit < maxSearchLimit {
		next = append(next, "raise limit (max "+strconv.Itoa(maxSearchLimit)+")")
	}
	if len(next) == 0 {
		return "More tools matched; use more specific words."
	}
	return "More tools matched; " + strings.Join(next, " or ") + "."
}

// FormatManifest produces a deterministic, compact one-line manifest listing
// all profile-active configured servers with [N], [auth_required], [error], or
// [unindexed] tags.
func FormatManifest(cat *Catalog, cfg *servercfg.Config, profile string) string {
	return FormatManifestWithUntrusted(cat, cfg, nil, profile)
}

// FormatManifestWithUntrusted produces a deterministic, compact one-line
// manifest listing all profile-active configured servers plus profile-matching
// untrusted repo servers with [N], [auth_required], [error], [unindexed], or
// [untrusted] tags. If a server name appears in both cfg and untrusted, cfg wins.
func FormatManifestWithUntrusted(
	cat *Catalog,
	cfg *servercfg.Config,
	untrusted map[string]servercfg.ServerConfig,
	profile string,
) string {
	activeNames, activeMap := activeServersForProfile(cfg, profile)
	untrustedNames, _ := untrustedServersForProfile(cfg, untrusted, profile)
	if len(activeNames) == 0 && len(untrustedNames) == 0 {
		return "Servers: (none)"
	}

	allNames := make([]string, 0, len(activeNames)+len(untrustedNames))
	allNames = append(allNames, activeNames...)
	allNames = append(allNames, untrustedNames...)
	slices.Sort(allNames)

	parts := make([]string, 0, len(allNames))
	for _, name := range allNames {
		parts = append(parts, formatManifestEntry(cat, name, activeMap))
	}
	return "Servers: " + strings.Join(parts, ", ")
}

func formatManifestEntry(cat *Catalog, name string, activeMap map[string]servercfg.ServerConfig) string {
	srv, ok := activeMap[name]
	if !ok {
		return name + "[" + StatusUntrusted + "]"
	}
	status, entry := ServerIndexStatus(cat, name, srv)
	switch status {
	case StatusIndexed:
		return name + "[" + strconv.Itoa(len(entry.Tools)) + "]"
	case StatusAuthRequired:
		return name + "[" + StatusAuthRequired + "]"
	case StatusError:
		return name + "[" + StatusError + "]"
	default:
		return name + "[" + StatusUnindexed + "]"
	}
}

func activeServersForProfile(cfg *servercfg.Config, profile string) ([]string, map[string]servercfg.ServerConfig) {
	if cfg == nil {
		return nil, nil
	}
	allNames := cfg.SortedServerNames()
	activeNames := make([]string, 0, len(allNames))
	activeMap := make(map[string]servercfg.ServerConfig, len(allNames))
	for _, name := range allNames {
		srv := cfg.Servers[name]
		if !srv.MatchesProfile(profile) {
			continue
		}
		activeNames = append(activeNames, name)
		activeMap[name] = srv
	}
	return activeNames, activeMap
}

func untrustedServersForProfile(
	cfg *servercfg.Config,
	untrusted map[string]servercfg.ServerConfig,
	profile string,
) ([]string, map[string]servercfg.ServerConfig) {
	if len(untrusted) == 0 {
		return nil, nil
	}
	names := make([]string, 0, len(untrusted))
	filtered := make(map[string]servercfg.ServerConfig, len(untrusted))
	for name, srv := range untrusted {
		if cfg != nil {
			if _, exists := cfg.Servers[name]; exists {
				continue
			}
		}
		if !srv.MatchesProfile(profile) {
			continue
		}
		names = append(names, name)
		filtered[name] = srv
	}
	slices.Sort(names)
	return names, filtered
}

func buildServerSummaries(
	cat *Catalog,
	activeNames []string,
	activeMap map[string]servercfg.ServerConfig,
	untrustedNames []string,
	untrustedMap map[string]servercfg.ServerConfig,
) []ServerSummary {
	summaries := make([]ServerSummary, 0, len(activeNames)+len(untrustedNames))
	for _, name := range activeNames {
		srv := activeMap[name]
		status, entry := ServerIndexStatus(cat, name, srv)
		summary := ServerSummary{
			Name:     name,
			Status:   status,
			Tags:     slices.Clone(srv.Tags),
			Profiles: slices.Clone(srv.Profiles),
		}
		if status == StatusIndexed && entry != nil {
			summary.ToolCount = len(entry.Tools)
		}
		if (status == StatusError || status == StatusAuthRequired) && entry != nil {
			summary.LastError = entry.LastError
		}
		summaries = append(summaries, summary)
	}
	for _, name := range untrustedNames {
		srv := untrustedMap[name]
		summaries = append(summaries, ServerSummary{
			Name:      name,
			Status:    StatusUntrusted,
			Tags:      slices.Clone(srv.Tags),
			Profiles:  slices.Clone(srv.Profiles),
			LastError: untrustedLastError,
		})
	}
	slices.SortFunc(summaries, func(a, b ServerSummary) int {
		return cmp.Compare(a.Name, b.Name)
	})
	return summaries
}

func expandToolIDs(
	cat *Catalog,
	policy servercfg.PolicyConfig,
	activeNames []string,
	activeMap map[string]servercfg.ServerConfig,
	ids []string,
) (tools []ToolDetail, notFound []string) {
	seen := make(map[string]struct{}, len(ids))
	for _, rawID := range ids {
		srvName, toolName, canonical, err := ResolveToolID(rawID, activeNames)
		if err != nil {
			notFound = append(notFound, rawID)
			continue
		}
		srvCfg, ok := activeMap[srvName]
		if !ok {
			notFound = append(notFound, rawID)
			continue
		}
		status, entry := ServerIndexStatus(cat, srvName, srvCfg)
		if status != StatusIndexed || entry == nil {
			notFound = append(notFound, rawID)
			continue
		}
		te, found := findToolEntry(entry.Tools, toolName)
		if !found || te.Tool == nil {
			notFound = append(notFound, rawID)
			continue
		}
		if _, dup := seen[canonical]; dup {
			continue
		}
		seen[canonical] = struct{}{}

		tier, defHash, _, _, err := ClassifyTool(te.Tool, policy.EffectiveStrictDestructive(srvName), srvCfg.ReadOnlyOverrides)
		if err != nil {
			notFound = append(notFound, rawID)
			continue
		}
		tools = append(tools, ToolDetail{
			ID:             canonical,
			Server:         srvName,
			Name:           te.Name,
			Tier:           tier,
			Signature:      FormatSignature(canonical, te.Tool, tier),
			Description:    te.Tool.Description,
			InputSchema:    cloneAny(te.Tool.InputSchema),
			OutputSchema:   cloneAny(te.Tool.OutputSchema),
			Annotations:    cloneAnnotations(te.Tool.Annotations),
			DefinitionHash: defHash,
		})
	}
	return tools, notFound
}

func findToolEntry(entries []ToolEntry, name string) (ToolEntry, bool) {
	for _, te := range entries {
		if te.Name == name {
			return te, true
		}
	}
	return ToolEntry{}, false
}

func normalizeSearchLimit(limit int) int {
	if limit <= 0 {
		return defaultSearchLimit
	}
	if limit > maxSearchLimit {
		return maxSearchLimit
	}
	return limit
}

func selectSearchServers(
	serverFilter string,
	activeNames []string,
	activeMap map[string]servercfg.ServerConfig,
) []string {
	if serverFilter == "" || serverFilter == "*" {
		return activeNames
	}
	if _, ok := activeMap[serverFilter]; !ok {
		return nil
	}
	return []string{serverFilter}
}

type searchDoc struct {
	match          ToolMatch
	nameTF         map[string]int
	nameLen        int
	serverTagTF    map[string]int
	serverTagLen   int
	paramTF        map[string]int
	paramLen       int
	descTF         map[string]int
	descLen        int
	allUniqueTerms map[string]struct{}
}

func buildSearchCorpus(
	cat *Catalog,
	policy servercfg.PolicyConfig,
	targetServers []string,
	activeMap map[string]servercfg.ServerConfig,
) []searchDoc {
	var docs []searchDoc
	for _, srvName := range targetServers {
		srvCfg := activeMap[srvName]
		status, entry := ServerIndexStatus(cat, srvName, srvCfg)
		if status != StatusIndexed || entry == nil {
			continue
		}
		strictDestructive := policy.EffectiveStrictDestructive(srvName)
		serverTagTokens := tokenizeServerAndTags(srvName, srvCfg.Tags)
		for _, te := range entry.Tools {
			if te.Tool == nil {
				continue
			}
			tier, _, _, _, err := ClassifyTool(te.Tool, strictDestructive, srvCfg.ReadOnlyOverrides)
			if err != nil {
				continue
			}
			canonical := CanonicalToolID(srvName, te.Name)
			docs = append(docs, makeSearchDoc(canonical, srvName, te.Name, tier, te.Tool, serverTagTokens))
		}
	}
	return docs
}

func tokenizeServerAndTags(serverName string, tags []string) []string {
	tokens := Tokenize(serverName)
	for _, tag := range tags {
		tokens = append(tokens, Tokenize(tag)...)
	}
	return tokens
}

func makeSearchDoc(
	canonical, serverName, toolName string,
	tier guard.Tier,
	tool *mcp.Tool,
	serverTagTokens []string,
) searchDoc {
	return indexDoc(ToolMatch{
		ID:        canonical,
		Server:    serverName,
		Name:      toolName,
		Tier:      tier,
		Signature: FormatSignature(canonical, tool, tier),
		Summary:   summarizeDescription(tool.Description),
	}, tool, serverTagTokens)
}

// indexDoc counts the words of each field that match is found by.
func indexDoc(match ToolMatch, tool *mcp.Tool, serverTagTokens []string) searchDoc {
	nameTokens := Tokenize(match.Name)
	paramTokens := extractParamTokens(tool.InputSchema)
	descTokens := Tokenize(tool.Description)
	if tool.Title != "" {
		descTokens = append(descTokens, Tokenize(tool.Title)...)
	}

	nameTF := countTokens(nameTokens)
	serverTagTF := countTokens(serverTagTokens)
	paramTF := countTokens(paramTokens)
	descTF := countTokens(descTokens)

	unique := make(map[string]struct{}, len(nameTF)+len(serverTagTF)+len(paramTF)+len(descTF))
	for t := range nameTF {
		unique[t] = struct{}{}
	}
	for t := range serverTagTF {
		unique[t] = struct{}{}
	}
	for t := range paramTF {
		unique[t] = struct{}{}
	}
	for t := range descTF {
		unique[t] = struct{}{}
	}

	return searchDoc{
		match:          match,
		nameTF:         nameTF,
		nameLen:        len(nameTokens),
		serverTagTF:    serverTagTF,
		serverTagLen:   len(serverTagTokens),
		paramTF:        paramTF,
		paramLen:       len(paramTokens),
		descTF:         descTF,
		descLen:        len(descTokens),
		allUniqueTerms: unique,
	}
}

func extractParamTokens(inputSchema any) []string {
	schemaMap, ok := schemaToMap(inputSchema)
	if !ok {
		return nil
	}
	props, ok := schemaMap["properties"].(map[string]any)
	if !ok || len(props) == 0 {
		return nil
	}
	var tokens []string
	for propName := range props {
		tokens = append(tokens, Tokenize(propName)...)
	}
	return tokens
}

func countTokens(tokens []string) map[string]int {
	if len(tokens) == 0 {
		return nil
	}
	counts := make(map[string]int, len(tokens))
	for _, t := range tokens {
		counts[t]++
	}
	return counts
}

type scoredDoc struct {
	match ToolMatch
	score float64
	// whole reports that the word of a one-word query is a whole word of the
	// tool. Such tools rank above those found only by a part or a plural. With
	// more words only the score counts: otherwise a common word such as "list"
	// would bury the tool that the other words name in part.
	whole bool
}

// queryTerm is one query word and the plural or singular forms it may stand for.
// The forms are guessed from the spelling, so "news" also stands for "new".
type queryTerm struct {
	text  string
	forms []string
}

func newQueryTerm(text string) queryTerm {
	t := queryTerm{text: text}
	add := func(form string) {
		if utf8.RuneCountInString(form) >= minFormRunes {
			t.forms = append(t.forms, form)
		}
	}
	if stem, ok := strings.CutSuffix(text, "ies"); ok {
		add(stem + "y")
	}
	if stem, ok := strings.CutSuffix(text, "es"); ok {
		add(stem)
	}
	if stem, ok := strings.CutSuffix(text, "s"); ok {
		add(stem)
	}
	if stem, ok := strings.CutSuffix(text, "y"); ok {
		add(stem + "ies")
	}
	// A longer word finds its plural as the start of a word.
	if utf8.RuneCountInString(text) < minPrefixRunes {
		add(text + "s")
	}
	return t
}

// partly reports whether word, which is not the query word itself, begins with
// it or is one of its plural or singular forms.
func (t queryTerm) partly(word string) bool {
	if word == t.text {
		return false
	}
	if utf8.RuneCountInString(t.text) >= minPrefixRunes && strings.HasPrefix(word, t.text) {
		return true
	}
	return slices.Contains(t.forms, word)
}

// count adds up the occurrences of the words of one field that partly match.
func (t queryTerm) count(field map[string]int) int {
	n := 0
	for word, tf := range field {
		if t.partly(word) {
			n += tf
		}
	}
	return n
}

type corpusStats struct {
	docCount     int
	df           map[string]int
	partialDF    map[string]int // tools with the word, a part of it or a plural
	avgNameLen   float64
	avgServerLen float64
	avgParamLen  float64
	avgDescLen   float64
}

func rankSearchDocs(docs []searchDoc, query string, limit int) ([]ToolMatch, int) {
	scored := scoreSearchDocs(docs, query)
	if len(scored) == 0 {
		return nil, 0
	}
	total := len(scored)
	n := min(total, limit)
	matches := make([]ToolMatch, n)
	for i := range n {
		matches[i] = scored[i].match
	}
	return matches, total
}

// scoreSearchDocs returns the docs that query finds, best first. An empty query
// finds them all, by ID. It reorders docs.
func scoreSearchDocs(docs []searchDoc, query string) []scoredDoc {
	if len(docs) == 0 {
		return nil
	}
	if query == "" {
		slices.SortFunc(docs, func(a, b searchDoc) int {
			return cmp.Compare(a.match.ID, b.match.ID)
		})
		all := make([]scoredDoc, len(docs))
		for i := range docs {
			all[i] = scoredDoc{match: docs[i].match}
		}
		return all
	}

	qTerms := uniqueQueryTerms(Tokenize(query))
	if len(qTerms) == 0 {
		return nil
	}
	qTerms = qTerms[:min(len(qTerms), maxQueryTerms)]

	terms := make([]queryTerm, len(qTerms))
	for i, t := range qTerms {
		terms[i] = newQueryTerm(t)
	}
	stats := computeCorpusStats(docs, terms)
	qLower := strings.ToLower(query)

	scored := make([]scoredDoc, 0, len(docs))
	for i := range docs {
		if sc, whole := scoreDocument(&docs[i], qLower, terms, stats); sc > 0 {
			scored = append(scored, scoredDoc{match: docs[i].match, score: sc, whole: whole && len(terms) == 1})
		}
	}

	slices.SortFunc(scored, func(a, b scoredDoc) int {
		if a.whole != b.whole {
			if a.whole {
				return -1
			}
			return 1
		}
		if a.score != b.score {
			if a.score > b.score {
				return -1
			}
			return 1
		}
		return cmp.Compare(a.match.ID, b.match.ID)
	})

	return scored
}

func uniqueQueryTerms(tokens []string) []string {
	out := make([]string, 0, len(tokens))
	seen := make(map[string]struct{}, len(tokens))
	for _, t := range tokens {
		if _, dup := seen[t]; dup {
			continue
		}
		seen[t] = struct{}{}
		out = append(out, t)
	}
	return out
}

func computeCorpusStats(docs []searchDoc, terms []queryTerm) corpusStats {
	n := len(docs)
	df := make(map[string]int, len(terms))
	partialDF := make(map[string]int, len(terms))
	var sumName, sumServer, sumParam, sumDesc int

	for i := range docs {
		d := &docs[i]
		sumName += d.nameLen
		sumServer += d.serverTagLen
		sumParam += d.paramLen
		sumDesc += d.descLen
		for _, term := range terms {
			if _, ok := d.allUniqueTerms[term.text]; ok {
				df[term.text]++
				partialDF[term.text]++
				continue
			}
			for word := range d.allUniqueTerms {
				if term.partly(word) {
					partialDF[term.text]++
					break
				}
			}
		}
	}
	nf := float64(n)
	return corpusStats{
		docCount:     n,
		df:           df,
		partialDF:    partialDF,
		avgNameLen:   avgOrOne(sumName, nf),
		avgServerLen: avgOrOne(sumServer, nf),
		avgParamLen:  avgOrOne(sumParam, nf),
		avgDescLen:   avgOrOne(sumDesc, nf),
	}
}

func avgOrOne(sum int, n float64) float64 {
	if sum == 0 || n == 0 {
		return 1.0
	}
	return float64(sum) / n
}

func scoreDocument(doc *searchDoc, qLower string, terms []queryTerm, stats corpusStats) (score float64, whole bool) {
	score = exactMatchBoost(doc.match, qLower)
	whole = score > 0
	wholeTerms, partialTerms := 0, 0

	for _, term := range terms {
		// A query word counts once, by its best reading.
		best := 0.0
		_, present := doc.allUniqueTerms[term.text]
		if present {
			whole = true
			wholeTerms++
			best = smoothedIDF(stats.docCount, stats.df[term.text]) * fieldScore(doc, stats,
				doc.nameTF[term.text], doc.serverTagTF[term.text], doc.paramTF[term.text], doc.descTF[term.text])
		}
		partial := fieldScore(doc, stats,
			term.count(doc.nameTF), term.count(doc.serverTagTF), term.count(doc.paramTF), term.count(doc.descTF))
		if partial > 0 {
			if !present {
				partialTerms++
			}
			best = max(best, weightPartial*smoothedIDF(stats.docCount, stats.partialDF[term.text])*partial)
		}
		score += best
	}

	if len(terms) > 1 {
		switch len(terms) {
		case wholeTerms:
			score += boostAllTermsMatched
		case wholeTerms + partialTerms:
			score += weightPartial * boostAllTermsMatched
		}
	}
	return score, whole
}

// fieldScore weighs how often one query word occurs in each field of doc.
func fieldScore(doc *searchDoc, stats corpusStats, name, serverTag, param, desc int) float64 {
	return weightToolName*bm25Field(name, doc.nameLen, stats.avgNameLen, bToolName) +
		weightServerTags*bm25Field(serverTag, doc.serverTagLen, stats.avgServerLen, bServerTags) +
		weightParams*bm25Field(param, doc.paramLen, stats.avgParamLen, bParams) +
		weightDescription*bm25Field(desc, doc.descLen, stats.avgDescLen, bDescription)
}

func exactMatchBoost(m ToolMatch, qLower string) float64 {
	if qLower == strings.ToLower(m.ID) || qLower == strings.ToLower(m.Server+"."+m.Name) {
		return boostExactCanonical
	}
	if qLower == strings.ToLower(m.Name) {
		return boostExactToolName
	}
	return 0
}

func smoothedIDF(docCount, df int) float64 {
	// Lucene/BM25+ smoothed IDF stays strictly positive even for single-tool corpora.
	return math.Log(1.0 + (float64(docCount-df)+0.5)/(float64(df)+0.5))
}

func bm25Field(tf, fieldLen int, avgLen, b float64) float64 {
	if tf == 0 {
		return 0
	}
	f := float64(tf)
	denom := f + bm25K1*(1.0-b+b*(float64(fieldLen)/avgLen))
	return (f * (bm25K1 + 1.0)) / denom
}

func summarizeDescription(desc string) string {
	var body []string
	for line := range strings.Lines(desc) {
		if !isMarkdownHeading(line) {
			body = append(body, strings.Fields(line)...)
		}
	}
	single := strings.Join(body, " ")
	if single == "" {
		// The heading is all there is.
		single = strings.Join(strings.Fields(desc), " ")
	}
	if len(single) <= maxSummaryBytes {
		return single
	}
	return utf8Truncate(single, maxSummaryBytes-3) + "..."
}

// isMarkdownHeading reports whether line is one to six "#" followed by a space
// or nothing, so that "#general" and "#42" are kept as text.
func isMarkdownHeading(line string) bool {
	line = strings.TrimSpace(line)
	rest := strings.TrimLeft(line, "#")
	marks := len(line) - len(rest)
	return marks >= 1 && marks <= 6 && (rest == "" || rest[0] == ' ' || rest[0] == '\t')
}

func utf8Truncate(s string, maxBytes int) string {
	if maxBytes <= 0 {
		return ""
	}
	if len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return s[:end]
}
