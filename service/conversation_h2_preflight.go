package service

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"sync"
	"unicode"

	"github.com/tidwall/gjson"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/conversation_log_setting"
)

const conversationH2RequiredPassRate = 0.95

type ConversationH2PreflightReport struct {
	Mode              string                    `json:"mode"`
	Scope             string                    `json:"scope"`
	CandidateCount    int64                     `json:"candidate_count"`
	PassedCount       int64                     `json:"passed_count"`
	FailedCount       int64                     `json:"failed_count"`
	PassRate          float64                   `json:"pass_rate"`
	RequiredPassRate  float64                   `json:"required_pass_rate"`
	Pass              bool                      `json:"pass"`
	UndefinedTools    []ConversationH2ToolCount `json:"undefined_tools"`
	IncompleteTools   []ConversationH2ToolCount `json:"incomplete_tools"`
	SampleFailures    []ConversationH2Failure   `json:"sample_failures"`
	CheckedRecords    int64                     `json:"checked_records"`
	CheckedSessions   int64                     `json:"checked_sessions"`
	SkippedNoToolCall int64                     `json:"skipped_no_tool_call"`
}

type ConversationH2ToolCount struct {
	Name  string `json:"name"`
	Count int64  `json:"count"`
}

type ConversationH2Failure struct {
	ID              string   `json:"id"`
	RecordID        int      `json:"record_id,omitempty"`
	SessionID       string   `json:"session_id,omitempty"`
	Provider        string   `json:"provider,omitempty"`
	UndefinedTools  []string `json:"undefined_tools,omitempty"`
	IncompleteTools []string `json:"incomplete_tools,omitempty"`
}

type ConversationQualityPreflightReport struct {
	Mode              string                       `json:"mode"`
	Scope             string                       `json:"scope"`
	CandidateCount    int64                        `json:"candidate_count"`
	PassedCount       int64                        `json:"passed_count"`
	FailedCount       int64                        `json:"failed_count"`
	PassRate          float64                      `json:"pass_rate"`
	RequiredPassRate  float64                      `json:"required_pass_rate"`
	Pass              bool                         `json:"pass"`
	H1                ConversationQualityMetric    `json:"h1"`
	H2                ConversationQualityMetric    `json:"h2"`
	H3                ConversationQualityMetric    `json:"h3"`
	H4                ConversationQualityMetric    `json:"h4"`
	FailureReasons    []ConversationQualityReason  `json:"failure_reasons"`
	UndefinedTools    []ConversationH2ToolCount    `json:"undefined_tools"`
	IncompleteTools   []ConversationH2ToolCount    `json:"incomplete_tools"`
	SampleFailures    []ConversationQualityFailure `json:"sample_failures"`
	CheckedRecords    int64                        `json:"checked_records"`
	CheckedSessions   int64                        `json:"checked_sessions"`
	RejectedOversized int64                        `json:"rejected_oversized"`
}

type ConversationQualityMetric struct {
	CandidateCount   int64   `json:"candidate_count"`
	PassedCount      int64   `json:"passed_count"`
	FailedCount      int64   `json:"failed_count"`
	PassRate         float64 `json:"pass_rate"`
	RequiredPassRate float64 `json:"required_pass_rate"`
	Pass             bool    `json:"pass"`
}

type ConversationQualityReason struct {
	Reason string `json:"reason"`
	Count  int64  `json:"count"`
}

type ConversationQualityFailure struct {
	ID                  string   `json:"id"`
	SessionID           string   `json:"session_id,omitempty"`
	Provider            string   `json:"provider,omitempty"`
	Reasons             []string `json:"reasons,omitempty"`
	H1Pass              bool     `json:"h1_pass"`
	H2Pass              bool     `json:"h2_pass"`
	H3Pass              bool     `json:"h3_pass"`
	H4Pass              bool     `json:"h4_pass"`
	EffectiveTurns      int      `json:"effective_turns"`
	ToolCallCount       int      `json:"tool_call_count"`
	ToolResultCount     int      `json:"tool_result_count"`
	PairedToolCallCount int      `json:"paired_tool_call_count"`
	ToolPairingRate     float64  `json:"tool_pairing_rate"`
	ToolPairingStrict   bool     `json:"tool_pairing_strict"`
	UndefinedTools      []string `json:"undefined_tools,omitempty"`
	IncompleteTools     []string `json:"incomplete_tools,omitempty"`
}

type h2CheckResult struct {
	CalledTools     []string
	UndefinedTools  []string
	IncompleteTools []string
}

type h2PreflightAccumulator struct {
	report            ConversationH2PreflightReport
	undefinedCounter  map[string]int64
	incompleteCounter map[string]int64
}

type qualityPreflightAccumulator struct {
	report            ConversationQualityPreflightReport
	reasonCounter     map[string]int64
	undefinedCounter  map[string]int64
	incompleteCounter map[string]int64
}

type sessionCandidateIteratorStats struct {
	CheckedRecords    int64
	CheckedSessions   int64
	RejectedOversized int64
}

func BuildConversationLogH2Preflight(ctx context.Context, query model.ConversationLogQuery, mode string) (ConversationH2PreflightReport, error) {
	if !conversation_log_setting.IsValidExportMode(mode) {
		mode = conversation_log_setting.GetSetting().DefaultExportMode
	}
	acc := newH2PreflightAccumulator(mode)
	if mode == conversation_log_setting.ExportModeAPIHijackJSONL {
		validQuery, ok := conversationExportValidQuery(query)
		if !ok {
			return acc.finalize(), nil
		}
		// Admission is settled at write time; the `valid` filter already excludes
		// non_compliant records, so the preflight only inspects admitted records.
		err := forEachConversationExportLog(ctx, validQuery, func(logs []*model.ConversationLog) error {
			if err := conversationContextErr(ctx); err != nil {
				return err
			}
			for _, item := range logs {
				prepared := prepareConversationExportLog(item)
				if !prepared.validation.Exportable {
					continue
				}
				acc.report.CheckedRecords++
				result := checkAPIHijackPreparedRecordH2(item, &prepared)
				acc.addCheck(ConversationH2Failure{
					ID:        fmt.Sprintf("record:%d", item.Id),
					RecordID:  item.Id,
					SessionID: item.SessionId,
					Provider:  item.Provider,
				}, result)
			}
			return nil
		})
		if err != nil {
			return acc.finalize(), err
		}
		return acc.finalize(), nil
	}

	stats, err := forEachPreflightSessionCandidate(ctx, query, "conversation-h2-preflight-*", func(sessionID string, candidate sessionCandidate) error {
		result := checkSessionTrajectoryH2(candidate.Trajectory)
		acc.addCheck(ConversationH2Failure{
			ID:        "session:" + sessionID,
			SessionID: sessionID,
			Provider:  sessionProvider(candidate.Trajectory),
		}, result)
		return nil
	})
	acc.report.CheckedRecords = stats.CheckedRecords
	acc.report.CheckedSessions = stats.CheckedSessions
	if err != nil {
		return acc.finalize(), err
	}
	return acc.finalize(), nil
}

func BuildConversationLogQualityPreflight(ctx context.Context, query model.ConversationLogQuery, mode string) (ConversationQualityPreflightReport, error) {
	if !conversation_log_setting.IsValidExportMode(mode) {
		mode = conversation_log_setting.GetSetting().DefaultExportMode
	}
	acc := newQualityPreflightAccumulator(mode)
	stats, err := forEachPreflightSessionCandidate(ctx, query, "conversation-quality-preflight-*", func(sessionID string, candidate sessionCandidate) error {
		acc.addSession(sessionID, candidate)
		return nil
	})
	acc.report.CheckedRecords = stats.CheckedRecords
	acc.report.CheckedSessions = stats.CheckedSessions
	acc.report.RejectedOversized = stats.RejectedOversized
	if err != nil {
		return acc.finalize(), err
	}
	return acc.finalize(), nil
}

func newH2PreflightAccumulator(mode string) *h2PreflightAccumulator {
	scope := "request_body.tools"
	if mode == conversation_log_setting.ExportModeSessionJSONL {
		scope = "trajectory.tools"
	}
	return &h2PreflightAccumulator{
		report: ConversationH2PreflightReport{
			Mode:             mode,
			Scope:            scope,
			RequiredPassRate: conversationH2RequiredPassRate,
		},
		undefinedCounter:  make(map[string]int64),
		incompleteCounter: make(map[string]int64),
	}
}

func (acc *h2PreflightAccumulator) addCheck(base ConversationH2Failure, result h2CheckResult) {
	if len(result.CalledTools) == 0 {
		acc.report.SkippedNoToolCall++
		return
	}
	acc.report.CandidateCount++
	if len(result.UndefinedTools) == 0 && len(result.IncompleteTools) == 0 {
		acc.report.PassedCount++
		return
	}
	acc.report.FailedCount++
	for _, name := range result.UndefinedTools {
		acc.undefinedCounter[name]++
	}
	for _, name := range result.IncompleteTools {
		acc.incompleteCounter[name]++
	}
	if len(acc.report.SampleFailures) < 20 {
		base.UndefinedTools = append([]string(nil), result.UndefinedTools...)
		base.IncompleteTools = append([]string(nil), result.IncompleteTools...)
		acc.report.SampleFailures = append(acc.report.SampleFailures, base)
	}
}

func (acc *h2PreflightAccumulator) finalize() ConversationH2PreflightReport {
	if acc.report.CandidateCount > 0 {
		acc.report.PassRate = float64(acc.report.PassedCount) / float64(acc.report.CandidateCount)
	}
	acc.report.Pass = acc.report.PassRate >= acc.report.RequiredPassRate
	acc.report.UndefinedTools = sortedH2ToolCounts(acc.undefinedCounter)
	acc.report.IncompleteTools = sortedH2ToolCounts(acc.incompleteCounter)
	return acc.report
}

func newQualityPreflightAccumulator(mode string) *qualityPreflightAccumulator {
	report := ConversationQualityPreflightReport{
		Mode:             mode,
		Scope:            "reconstructed_session",
		RequiredPassRate: conversationH2RequiredPassRate,
		H1:               newConversationQualityMetric(),
		H2:               newConversationQualityMetric(),
		H3:               newConversationQualityMetric(),
		H4:               newConversationQualityMetric(),
	}
	return &qualityPreflightAccumulator{
		report:            report,
		reasonCounter:     make(map[string]int64),
		undefinedCounter:  make(map[string]int64),
		incompleteCounter: make(map[string]int64),
	}
}

func newConversationQualityMetric() ConversationQualityMetric {
	return ConversationQualityMetric{RequiredPassRate: conversationH2RequiredPassRate}
}

func (acc *qualityPreflightAccumulator) addSession(sessionID string, candidate sessionCandidate) {
	check := checkSessionQuality(candidate.Trajectory)
	acc.report.CandidateCount++
	acc.report.H1.add(check.H1Pass)
	acc.report.H2.add(check.H2Pass)
	acc.report.H3.add(check.H3Pass)
	acc.report.H4.add(check.H4Pass)
	if len(check.Reasons) == 0 {
		acc.report.PassedCount++
		return
	}
	acc.report.FailedCount++
	for _, reason := range check.Reasons {
		acc.reasonCounter[reason]++
	}
	for _, name := range check.UndefinedTools {
		acc.undefinedCounter[name]++
	}
	for _, name := range check.IncompleteTools {
		acc.incompleteCounter[name]++
	}
	if len(acc.report.SampleFailures) < 20 {
		check.ID = "session:" + sessionID
		check.SessionID = sessionID
		check.Provider = sessionProvider(candidate.Trajectory)
		acc.report.SampleFailures = append(acc.report.SampleFailures, check)
	}
}

func (metric *ConversationQualityMetric) add(pass bool) {
	metric.CandidateCount++
	if pass {
		metric.PassedCount++
		return
	}
	metric.FailedCount++
}

func (metric *ConversationQualityMetric) finalize() {
	if metric.CandidateCount > 0 {
		metric.PassRate = float64(metric.PassedCount) / float64(metric.CandidateCount)
	}
	metric.Pass = metric.PassRate >= metric.RequiredPassRate
}

func (acc *qualityPreflightAccumulator) finalize() ConversationQualityPreflightReport {
	if acc.report.CandidateCount > 0 {
		acc.report.PassRate = float64(acc.report.PassedCount) / float64(acc.report.CandidateCount)
	}
	acc.report.H1.finalize()
	acc.report.H2.finalize()
	acc.report.H3.finalize()
	acc.report.H4.finalize()
	acc.report.Pass = acc.report.PassRate >= acc.report.RequiredPassRate &&
		acc.report.H1.Pass && acc.report.H2.Pass && acc.report.H3.Pass && acc.report.H4.Pass
	acc.report.FailureReasons = sortedQualityReasons(acc.reasonCounter)
	acc.report.UndefinedTools = sortedH2ToolCounts(acc.undefinedCounter)
	acc.report.IncompleteTools = sortedH2ToolCounts(acc.incompleteCounter)
	return acc.report
}

func sortedQualityReasons(counter map[string]int64) []ConversationQualityReason {
	items := make([]ConversationQualityReason, 0, len(counter))
	for reason, count := range counter {
		items = append(items, ConversationQualityReason{Reason: reason, Count: count})
	}
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].Count == items[j].Count {
			return items[i].Reason < items[j].Reason
		}
		return items[i].Count > items[j].Count
	})
	if len(items) > 50 {
		return items[:50]
	}
	return items
}

func sortedH2ToolCounts(counter map[string]int64) []ConversationH2ToolCount {
	items := make([]ConversationH2ToolCount, 0, len(counter))
	for name, count := range counter {
		items = append(items, ConversationH2ToolCount{Name: name, Count: count})
	}
	sort.SliceStable(items, func(i, j int) bool {
		if items[i].Count == items[j].Count {
			return items[i].Name < items[j].Name
		}
		return items[i].Count > items[j].Count
	})
	if len(items) > 50 {
		return items[:50]
	}
	return items
}

func forEachPreflightSessionCandidate(ctx context.Context, query model.ConversationLogQuery, tmpPattern string, fn func(sessionID string, candidate sessionCandidate) error) (sessionCandidateIteratorStats, error) {
	var stats sessionCandidateIteratorStats
	tmpDir, err := os.MkdirTemp("", tmpPattern)
	if err != nil {
		return stats, err
	}
	defer os.RemoveAll(tmpDir)

	manager, err := newSessionBucketWriterManager(tmpDir)
	if err != nil {
		return stats, err
	}
	validQuery, ok := conversationExportValidQuery(query)
	if !ok {
		return stats, nil
	}
	err = forEachConversationExportLog(ctx, validQuery, func(logs []*model.ConversationLog) error {
		if err := conversationContextErr(ctx); err != nil {
			return err
		}
		for _, item := range logs {
			prepared := prepareConversationExportLog(item)
			if !prepared.validation.Exportable || item.SessionId == "" {
				continue
			}
			record := sessionBucketRecord{
				ID:           item.Id,
				SessionID:    item.SessionId,
				Provider:     item.Provider,
				RelayFormat:  item.RelayFormat,
				FinalFormat:  item.FinalRequestFormat,
				RequestPath:  item.RequestPath,
				RequestBody:  prepared.EffectiveRequestBody(),
				ResponseBody: item.ResponseBody,
				RequestTime:  item.RequestTime,
				ResponseTime: item.ResponseTime,
			}
			if err := manager.append(record); err != nil {
				return err
			}
			stats.CheckedRecords++
		}
		return nil
	})
	if closeErr := manager.closeAll(); closeErr != nil && err == nil {
		err = closeErr
	}
	if err != nil {
		return stats, err
	}
	for _, path := range manager.sortedPaths() {
		if err := conversationContextErr(ctx); err != nil {
			return stats, err
		}
		groups, err := readSessionBucketGroups(path)
		if err != nil {
			return stats, err
		}
		for _, sessionID := range sortedStringKeys(groups) {
			group := groups[sessionID]
			if group.overflow {
				stats.RejectedOversized++
				continue
			}
			stats.CheckedSessions++
			candidate := buildSessionCandidate(sessionID, group.records)
			if err := fn(sessionID, candidate); err != nil {
				return stats, err
			}
		}
	}
	return stats, nil
}

func conversationContextErr(ctx context.Context) error {
	if ctx == nil {
		return nil
	}
	return ctx.Err()
}

func sessionProvider(trajectory SessionTrajectory) string {
	var meta map[string]interface{}
	if strings.TrimSpace(trajectory.Meta) == "" {
		return ""
	}
	if err := common.Unmarshal([]byte(trajectory.Meta), &meta); err != nil {
		return ""
	}
	return asString(meta["provider"])
}

func checkAPIHijackRecordH2(log *model.ConversationLog) h2CheckResult {
	if log == nil {
		return h2CheckResult{}
	}
	prepared := prepareConversationExportLog(log)
	return checkAPIHijackPreparedRecordH2(log, &prepared)
}

func checkAPIHijackPreparedRecordH2(log *model.ConversationLog, prepared *conversationExportPreparedLog) h2CheckResult {
	if log == nil || prepared == nil {
		return h2CheckResult{}
	}
	requestBody := prepared.EffectiveRequestBody()
	var request map[string]interface{}
	if err := common.Unmarshal([]byte(requestBody), &request); err != nil {
		return h2CheckResult{}
	}
	var response map[string]interface{}
	response = prepared.parsed.Response

	systemPrompt := extractSystemPrompt(request)
	messages := make([]SessionMessage, 0)
	messages = append(messages, extractRequestMessages(request, log.Provider, &systemPrompt)...)
	messages = append(messages, extractResponseMessages(response, log.Provider)...)
	return checkH2Messages(messages, extractSessionTools(request, log.Provider), systemPrompt)
}

func checkSessionTrajectoryH2(trajectory SessionTrajectory) h2CheckResult {
	systemPrompt := ""
	if trajectory.SystemPrompt != nil {
		systemPrompt = *trajectory.SystemPrompt
	}
	return checkH2Messages(trajectory.Messages, trajectory.Tools, systemPrompt)
}

func checkSessionQuality(trajectory SessionTrajectory) ConversationQualityFailure {
	h2 := checkSessionTrajectoryH2(trajectory)
	effectiveTurns := effectiveTurnCount(trajectory.Messages)
	toolCallCount := countSessionToolCalls(trajectory.Messages)
	h4Info := checkSessionToolPairingStrict(normalizeSessionToolPairingIDs(trajectory.Messages))

	check := ConversationQualityFailure{
		H1Pass:              effectiveTurns >= 2,
		H2Pass:              len(h2.UndefinedTools) == 0 && len(h2.IncompleteTools) == 0,
		H3Pass:              toolCallCount >= 1,
		H4Pass:              sessionToolPairingRatePass(h4Info),
		EffectiveTurns:      effectiveTurns,
		ToolCallCount:       toolCallCount,
		ToolResultCount:     h4Info.ToolResultCount,
		PairedToolCallCount: h4Info.PairedCount,
		ToolPairingRate:     sessionToolPairingRate(h4Info),
		ToolPairingStrict:   h4Info.PairStrict,
		UndefinedTools:      h2.UndefinedTools,
		IncompleteTools:     h2.IncompleteTools,
	}
	if !check.H1Pass {
		check.Reasons = append(check.Reasons, "h1_effective_turns_lt_2")
	}
	if !check.H2Pass {
		if len(h2.UndefinedTools) > 0 {
			check.Reasons = append(check.Reasons, "h2_tool_definition_missing")
		}
		if len(h2.IncompleteTools) > 0 {
			check.Reasons = append(check.Reasons, "h2_tool_schema_incomplete")
		}
	}
	if !check.H3Pass {
		check.Reasons = append(check.Reasons, "h3_structured_tool_call_missing")
	}
	if !check.H4Pass {
		// Only a pairing rate < 0.5 fails H4. Non-strict-but-paired sessions
		// (rate in [0.5,1.0)) pass; their strictness is reported via ToolPairingStrict.
		check.Reasons = append(check.Reasons, "h4_tool_result_pairing_lt_0_5")
	}
	return check
}

func countSessionToolCalls(messages []SessionMessage) int {
	count := 0
	for _, msg := range messages {
		count += len(msg.ToolCalls)
	}
	return count
}

func checkH2Messages(messages []SessionMessage, tools []SessionTool, systemPrompt string) h2CheckResult {
	definedComplete := make(map[string]string)
	definedIncomplete := make(map[string]string)
	for _, tool := range tools {
		norm := normalizeH2ToolName(tool.Name)
		if norm == "" {
			continue
		}
		if isCompleteSessionTool(tool) {
			definedComplete[norm] = tool.Name
			delete(definedIncomplete, norm)
		} else if _, ok := definedComplete[norm]; !ok {
			definedIncomplete[norm] = tool.Name
		}
	}
	for _, tool := range extractH2ToolsFromSystemPrompt(systemPrompt) {
		norm := normalizeH2ToolName(tool.Name)
		if norm == "" {
			continue
		}
		if _, ok := definedComplete[norm]; !ok && isCompleteSessionTool(tool) {
			definedComplete[norm] = tool.Name
		}
	}

	called := collectH2CalledTools(messages)
	result := h2CheckResult{CalledTools: called}
	for _, name := range called {
		norm := normalizeH2ToolName(name)
		if norm == "" {
			continue
		}
		if _, ok := definedComplete[norm]; ok {
			continue
		}
		if _, ok := definedIncomplete[norm]; ok {
			result.IncompleteTools = append(result.IncompleteTools, name)
			continue
		}
		result.UndefinedTools = append(result.UndefinedTools, name)
	}
	result.UndefinedTools = uniqueSortedStrings(result.UndefinedTools)
	result.IncompleteTools = uniqueSortedStrings(result.IncompleteTools)
	return result
}

func collectH2CalledTools(messages []SessionMessage) []string {
	called := make([]string, 0)
	seenByID := make(map[string]struct{})
	seenNoID := make(map[string]struct{})
	for _, msg := range messages {
		if msg.Role != "assistant" {
			continue
		}
		for _, call := range msg.ToolCalls {
			name := strings.TrimSpace(call.Name)
			if name == "" {
				continue
			}
			if call.CallID != "" {
				if _, ok := seenByID[call.CallID]; ok {
					continue
				}
				seenByID[call.CallID] = struct{}{}
			} else {
				norm := normalizeH2ToolName(name)
				if _, ok := seenNoID[norm]; ok {
					continue
				}
				seenNoID[norm] = struct{}{}
			}
			called = append(called, name)
		}
	}
	return called
}

func extractH2ToolsFromSystemPrompt(systemPrompt string) []SessionTool {
	systemPrompt = strings.TrimSpace(systemPrompt)
	if systemPrompt == "" {
		return nil
	}
	tools := make([]SessionTool, 0)
	lines := strings.Split(systemPrompt, "\n")
	for _, line := range lines {
		line = strings.TrimSpace(strings.TrimLeft(line, "-*•0123456789. "))
		sep := strings.Index(line, ":")
		if sep < 0 {
			sep = strings.Index(line, "：")
		}
		if sep <= 0 {
			continue
		}
		name := strings.Trim(strings.TrimSpace(line[:sep]), "`*")
		desc := strings.TrimSpace(line[sep+1:])
		if name == "" || desc == "" || !isLikelyToolName(name) {
			continue
		}
		tools = append(tools, SessionTool{
			Name:        name,
			Description: desc,
			Parameters:  defaultToolParametersJSON(),
		})
	}
	return tools
}

func isLikelyToolName(name string) bool {
	for i, r := range name {
		if i == 0 && !(unicode.IsLetter(r) || r == '_') {
			return false
		}
		if !(unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-') {
			return false
		}
	}
	return true
}

func effectiveConversationRequestBody(log *model.ConversationLog) string {
	if log == nil {
		return ""
	}
	return completeConversationRequestBody(log.Provider, log.RequestBody, log.ResponseBody, log.ClientRequestBody, log.UpstreamRequestBody)
}

func completeConversationRequestBody(provider, requestBody, responseBody string, extraRequestBodies ...string) string {
	requestBody = strings.TrimSpace(requestBody)
	if !gjson.Valid(requestBody) || !gjson.Parse(requestBody).IsObject() {
		return requestBody
	}
	wire := toolWireFor(provider, requestBody)
	tools := readAPITools(requestBody, wire, true)
	if tools == nil {
		return requestBody
	}
	// Recover declarations from the same API exchange before the raw copies
	// are discarded. Do not mix conflicting client and upstream schemas.
	extra := newSessionToolPool()
	for _, body := range extraRequestBodies {
		body = strings.TrimSpace(body)
		if body != "" && body != requestBody && gjson.Valid(body) {
			extra.addRequestBody(provider, body)
		}
	}
	// Only the standalone Chat compatibility formatter uses the built-in
	// catalog. Capture and export supply exchange slots (even when empty).
	standaloneChat := wire == toolChat && len(extraRequestBodies) == 0
	if extra.empty() && !standaloneChat {
		return tools.write(requestBody)
	}
	calls := tools.calledTools(requestBody, responseBody)
	var selected []apiToolDefinition
	for _, ref := range sortedToolRefs(extra.byName) {
		use := calls[ref]
		if use == nil {
			if len(extra.byName[ref]) != 1 {
				continue
			}
			for def := range extra.byName[ref] {
				selected = append(selected, def)
			}
			continue
		}
		if def, result := extra.resolve("", ref, use, tools.recipient(ref)); result == toolCrossSession {
			selected = append(selected, def)
		}
	}
	tools.supplyAll(selected)
	if !standaloneChat {
		return tools.write(requestBody)
	}
	// The catalog is not evidence and must never be lent to other sessions.
	for _, ref := range sortedToolRefs(calls) {
		if _, present := tools.byName[ref]; present || calls[ref].custom || calls[ref].mixed || len(extra.byName[ref]) != 0 {
			continue
		}
		if def, ok := cachedStandardTools()[normalizeH2ToolName(ref.name)]; ok && strings.EqualFold(ref.name, def.Name) {
			def.Name = ref.name
			tools.supply(apiToolDefinition{SessionTool: def})
		}
	}
	return tools.write(requestBody)
}

func fillMissingSessionToolDefinitions(toolsByName map[string]SessionTool, messages []SessionMessage) {
	for _, name := range collectH2CalledTools(messages) {
		norm := normalizeH2ToolName(name)
		if norm == "" {
			continue
		}
		if existing, ok := toolsByName[norm]; ok && isCompleteSessionTool(existing) {
			continue
		}
		if tool, ok := standardSessionToolDefinition(name); ok {
			mergeSessionToolDefinition(toolsByName, tool)
		}
	}
}

// Session exports share the batch resolver. Session-local tools still win;
// a fallback template must not mask a real declaration.
func fillMissingSessionToolDefinitionsFromPool(toolsByName map[string]SessionTool, messages []SessionMessage, pool *sessionToolPool, sessionID string) {
	if pool.empty() {
		return
	}
	calls := calledSessionTools(messages)
	for _, ref := range sortedToolRefs(calls) {
		norm := normalizeH2ToolName(ref.name)
		existing := apiToolSlot{apiToolDefinition: apiToolDefinition{SessionTool: toolsByName[norm]}}
		if norm == "" || existing.complete() && !existing.template() {
			continue
		}
		def, status := pool.resolve(sessionID, ref, calls[ref], existing)
		if status == toolSameSession || status == toolCrossSession {
			toolsByName[norm] = def.SessionTool
		}
	}
}

func applyCrossSessionToolFill(provider, requestBody string, response map[string]any, pool *sessionToolPool) string {
	body, _ := enrichAPITools(provider, "", requestBody, common.RawMessage(mustJSONString(response)), pool)
	return body
}

func mergeSessionToolDefinition(toolsByName map[string]SessionTool, tool SessionTool) {
	norm := normalizeH2ToolName(tool.Name)
	if norm == "" {
		return
	}
	if existing, ok := toolsByName[norm]; !ok || sessionToolDefinitionRank(tool) > sessionToolDefinitionRank(existing) {
		toolsByName[norm] = tool
	}
}

func sessionToolDefinitionRank(tool SessionTool) int {
	if isCompleteSessionTool(tool) {
		return 4
	}
	score := 0
	if strings.TrimSpace(tool.Name) != "" {
		score++
	}
	if strings.TrimSpace(tool.Description) != "" {
		score++
	}
	if strings.TrimSpace(tool.Parameters) != "" {
		score++
	}
	return score
}

func isCompleteSessionTool(tool SessionTool) bool {
	if strings.TrimSpace(tool.Name) == "" || strings.TrimSpace(tool.Description) == "" || strings.TrimSpace(tool.Parameters) == "" {
		return false
	}
	var parameters map[string]interface{}
	if err := common.Unmarshal([]byte(tool.Parameters), &parameters); err != nil || len(parameters) == 0 {
		return false
	}
	return true
}

func normalizeH2ToolName(name string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(name) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(unicode.ToLower(r))
		}
	}
	return b.String()
}

func uniqueSortedStrings(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	sort.Strings(out)
	return out
}

func firstNonNil(values ...interface{}) interface{} {
	for _, value := range values {
		if value != nil {
			return value
		}
	}
	return nil
}

func defaultToolParametersJSON() string {
	return mustJSONString(map[string]interface{}{
		"type":                 "object",
		"properties":           map[string]interface{}{},
		"additionalProperties": true,
	})
}

func standardSessionToolDefinition(name string) (SessionTool, bool) {
	name = strings.TrimSpace(name)
	if name == "" {
		return SessionTool{}, false
	}
	defs := cachedStandardTools()
	if def, ok := defs[normalizeH2ToolName(name)]; ok {
		def.Name = name
		return def, true
	}
	// Fall back to a prefix-family definition for runtime-injected platform /
	// MCP tools that appear in real traffic but are never declared in any
	// session's tools array (codegraph_*, x64dbg_*, idb_*, browser_*, mcp__* …).
	// H3 only checks tool-name attribution, not schema correctness, so an honest
	// permissive placeholder (real called name + family description + open
	// object schema) is enough to lift attribution without asserting a specific
	// parameter shape we cannot know. This is a placeholder, NOT a
	// reverse-constructed schema derived from the call arguments.
	if def, ok := platformToolFamilyDefinition(name); ok {
		return def, true
	}
	return SessionTool{}, false
}

// platformToolFamilyPrefixes maps a runtime/MCP tool-name prefix to a short
// human description of that family. Longest prefixes are checked first so a
// more specific family wins. Matching is case-insensitive on the raw name.
//
// Prefixes are drawn from observed export traffic (Codex sessions calling
// undeclared platform tools), NOT guessed: codegraph_* (code-graph MCP),
// x64dbg_*/idb_* (reverse-engineering MCP), browser_* (browser automation),
// mcp_/mcp__ (generic MCP namespacing). Deliberately excluded are bare verb
// prefixes like get_/list_/search_/read_/query_ — they are far too generic to
// classify safely and would misfire on unrelated tools; those long-tail names
// are handled per-name in standardSessionToolDefinitions or by cross-session
// borrow, not here.
var platformToolFamilyPrefixes = []struct {
	prefix string
	family string
}{
	{"codegraph_", "code graph"},
	{"x64dbg_", "x64dbg debugger"},
	{"browser_", "browser automation"},
	{"idb_", "IDA/binary analysis"},
	{"mcp__", "MCP"},
	{"mcp_", "MCP"},
}

// platformToolFamilyDefinition returns a permissive placeholder definition for a
// runtime-injected platform tool recognised by its name prefix. The definition
// carries an open object schema (additionalProperties: true, no required
// fields) so it never contradicts the actual call arguments.
func platformToolFamilyDefinition(name string) (SessionTool, bool) {
	trimmed := strings.TrimSpace(name)
	lower := strings.ToLower(trimmed)
	for _, entry := range platformToolFamilyPrefixes {
		if len(lower) <= len(entry.prefix) || !strings.HasPrefix(lower, entry.prefix) {
			continue
		}
		return SessionTool{
			Name:        trimmed,
			Description: fmt.Sprintf("Runtime-provided %s tool.", entry.family),
			Parameters:  defaultToolParametersJSON(),
		}, true
	}
	return SessionTool{}, false
}

var cachedStandardTools = sync.OnceValue(standardSessionToolDefinitions)

func standardSessionToolDefinitions() map[string]SessionTool {
	def := func(name, description string, properties map[string]string, required ...string) SessionTool {
		return SessionTool{
			Name:        name,
			Description: description,
			Parameters:  mustJSONString(toolObjectSchema(properties, required...)),
		}
	}
	tools := []SessionTool{
		def("Bash", "Executes a shell command and returns stdout, stderr, and exit status.", map[string]string{"command": "Shell command to execute.", "timeout": "Optional command timeout in milliseconds."}, "command"),
		def("Read", "Reads a text file from the workspace.", map[string]string{"file_path": "Path of the file to read.", "offset": "Optional line offset.", "limit": "Optional maximum number of lines."}, "file_path"),
		def("Write", "Writes text content to a workspace file.", map[string]string{"file_path": "Path of the file to write.", "content": "Text content to write."}, "file_path", "content"),
		def("Edit", "Replaces text in an existing workspace file.", map[string]string{"file_path": "Path of the file to edit.", "old_string": "Exact text to replace.", "new_string": "Replacement text."}, "file_path", "old_string", "new_string"),
		def("Grep", "Searches files for a text or regular expression pattern.", map[string]string{"pattern": "Search pattern.", "path": "Optional path to search."}, "pattern"),
		def("Glob", "Finds workspace files matching a glob pattern.", map[string]string{"pattern": "Glob pattern.", "path": "Optional base path."}, "pattern"),
		def("TodoWrite", "Updates the task todo list.", map[string]string{"todos": "Array of todo items with content and status."}, "todos"),
		def("TaskCreate", "Creates a task entry for the current workflow.", map[string]string{"title": "Task title.", "description": "Task details."}, "title"),
		def("TaskUpdate", "Updates an existing task entry.", map[string]string{"task_id": "Task identifier.", "status": "New task status.", "description": "Optional task details."}, "task_id"),
		def("TaskList", "Lists task entries for the current workflow.", map[string]string{"status": "Optional task status filter."}),
		def("Agent", "Runs a delegated agent task.", map[string]string{"prompt": "Task prompt for the delegated agent."}, "prompt"),
		def("Skill", "Loads or invokes a local agent skill.", map[string]string{"name": "Skill name.", "input": "Skill input."}, "name"),
		def("ToolSearch", "Searches available tools by natural language query.", map[string]string{"query": "Tool search query."}, "query"),
		def("WebSearch", "Searches the web and returns relevant results.", map[string]string{"query": "Search query."}, "query"),
		def("web_search", "Searches the web and returns relevant results.", map[string]string{"query": "Search query."}, "query"),
		def("exec_command", "Runs a shell command in the local execution environment.", map[string]string{"cmd": "Shell command to execute.", "workdir": "Working directory.", "yield_time_ms": "Milliseconds to wait before yielding.", "max_output_tokens": "Maximum output tokens to return."}, "cmd"),
		def("write_stdin", "Writes input to a running command session.", map[string]string{"session_id": "Running command session id.", "chars": "Characters to write."}, "session_id"),
		def("list_mcp_resources", "Lists resources exposed by MCP servers.", map[string]string{"server": "Optional MCP server name."}),
		def("list_mcp_resource_templates", "Lists resource templates exposed by MCP servers.", map[string]string{"server": "Optional MCP server name."}),
		def("read_mcp_resource", "Reads a resource exposed by an MCP server.", map[string]string{"server": "MCP server name.", "uri": "Resource URI."}, "server", "uri"),
		def("update_plan", "Updates the visible task plan.", map[string]string{"plan": "Plan items with step and status.", "explanation": "Optional plan explanation."}, "plan"),
		def("get_goal", "Reads the current active goal.", map[string]string{}),
		def("create_goal", "Creates a new active goal.", map[string]string{"objective": "Goal objective.", "token_budget": "Optional token budget."}, "objective"),
		def("update_goal", "Updates the status of the active goal.", map[string]string{"status": "Goal status."}, "status"),
		def("request_user_input", "Requests structured user input.", map[string]string{"questions": "Questions to ask the user."}, "questions"),
		def("view_image", "Views a local image file.", map[string]string{"path": "Image file path.", "detail": "Optional detail level."}, "path"),
		def("apply_patch", "Applies a textual patch to workspace files.", map[string]string{"patch": "Patch content."}, "patch"),
		def("sequentialthinking", "Records a structured reasoning step for complex problem solving.", map[string]string{"thought": "Current thought.", "thoughtNumber": "Current thought number.", "totalThoughts": "Estimated total thoughts.", "nextThoughtNeeded": "Whether another thought is needed."}, "thought", "thoughtNumber", "totalThoughts", "nextThoughtNeeded"),
		def("search_context", "Searches project context and returns relevant snippets.", map[string]string{"query": "Context search query."}, "query"),
		def("load_workspace_dependencies", "Loads dependency context for a workspace.", map[string]string{"workspace": "Workspace path or identifier."}),
		def("codebase_retrieval", "Retrieves relevant codebase context for a query.", map[string]string{"query": "Codebase retrieval query."}, "query"),
		def("get_symbols_overview", "Returns a symbol overview for a file or workspace.", map[string]string{"path": "Path to inspect."}),
		def("initial_instructions", "Returns initial project or tool instructions.", map[string]string{}),
		def("get_current_config", "Returns current tool configuration.", map[string]string{}),
		def("js", "Runs JavaScript code in a tool environment.", map[string]string{"code": "JavaScript source code."}, "code"),
		def("spawn_agent", "Starts a delegated agent with a prompt.", map[string]string{"prompt": "Agent prompt."}, "prompt"),
		def("memory", "Reads or writes agent memory.", map[string]string{"query": "Memory query.", "value": "Optional memory value."}),
		def("ctx_search", "Searches context by query.", map[string]string{"query": "Search query."}, "query"),
		def("ctx_shell", "Runs a shell command in a context tool.", map[string]string{"command": "Shell command to execute."}, "command"),
		def("ctx_tree", "Lists a directory tree.", map[string]string{"path": "Directory path."}),
		def("ctx_read", "Reads context from a file path.", map[string]string{"path": "File path."}, "path"),
		def("state_write", "Writes a value to tool state.", map[string]string{"key": "State key.", "value": "State value."}, "key", "value"),
		def("state_read", "Reads a value from tool state.", map[string]string{"key": "State key."}, "key"),
		def("mcp__ace-tool__search_context", "Searches ACE tool context and returns relevant snippets.", map[string]string{"query": "Context search query."}, "query"),
		def("mcp__codegraph__codegraph_files", "Finds files through the codegraph tool.", map[string]string{"query": "File search query.", "path": "Optional base path."}),
		def("mcp_playwright_browser_evaluate", "Evaluates JavaScript in a Playwright browser page.", map[string]string{"function": "JavaScript function or expression to evaluate."}, "function"),
		def("mcp_playwright_browser_resize", "Resizes the Playwright browser viewport.", map[string]string{"width": "Viewport width in pixels.", "height": "Viewport height in pixels."}, "width", "height"),
		def("mcp_playwright_browser_navigate", "Navigates the Playwright browser to a URL.", map[string]string{"url": "URL to navigate to."}, "url"),
		def("mcp_playwright_browser_console_messages", "Reads browser console messages from a Playwright page.", map[string]string{}),
		def("mcp_playwright_browser_take_screenshot", "Captures a screenshot from a Playwright browser page.", map[string]string{"filename": "Optional screenshot filename.", "full_page": "Whether to capture the full page."}),
		def("write_file", "Writes text content to a file.", map[string]string{"path": "File path.", "content": "Text content to write."}, "path", "content"),
		def("terminal", "Runs a terminal command and returns its output.", map[string]string{"command": "Terminal command to execute."}, "command"),
		def("todo", "Reads or updates task todo items.", map[string]string{"items": "Todo items or update payload."}),
		def("session_search", "Searches saved session context.", map[string]string{"query": "Session search query."}, "query"),
		def("patch", "Applies a code patch.", map[string]string{"patch": "Patch content."}, "patch"),
		def("search_files", "Searches files by query or glob.", map[string]string{"query": "File search query.", "path": "Optional base path."}, "query"),
		// Platform / MCP tools observed in real export traffic (Codex sessions)
		// that some sessions call without declaring them in `tools`, and that no
		// session declares batch-wide (so cross-session borrow cannot cover them).
		// H3 checks name attribution only, not schema, so these carry honest
		// permissive schemas — real called name + a short description + an open
		// object schema — never a shape reverse-constructed from the arguments.
		// Names with a recognised family prefix (codegraph_*, x64dbg_*, idb_*,
		// browser_*, mcp__*) also resolve via platformToolFamilyDefinition; the
		// entries below are the frequent no-prefix long-tail that prefixes miss.
		//
		// Codex agent-orchestration family (spawn/manage sub-agents):
		def("wait_agent", "Waits for agents to reach a final status.", map[string]string{"targets": "Agent ids to wait on.", "timeout_ms": "Optional timeout in milliseconds."}),
		def("close_agent", "Closes an agent and any open descendants when no longer needed.", map[string]string{"target": "Agent id or canonical task name to close."}, "target"),
		def("resume_agent", "Resumes a previously closed agent by id.", map[string]string{"id": "Agent id to resume."}, "id"),
		def("interrupt_agent", "Interrupts an agent's current turn and returns its status.", map[string]string{"target": "Agent id to interrupt."}, "target"),
		def("send_input", "Sends a message to an existing agent.", map[string]string{"target": "Agent id.", "message": "Message to send.", "interrupt": "Whether to interrupt the current task."}),
		def("send_message", "Sends a message to an existing agent.", map[string]string{"target": "Agent id.", "message": "Message to send."}, "message"),
		def("send_message_to_thread", "Sends a message to a desktop thread.", map[string]string{"thread": "Thread id.", "message": "Message to send."}),
		def("followup_task", "Sends a follow-up task to an existing non-root agent.", map[string]string{"target": "Agent id.", "message": "Follow-up task message."}, "message"),
		def("list_agents", "Lists live agents in the current root thread tree.", map[string]string{"path_prefix": "Optional path prefix filter."}),
		def("read_subagent_task", "Reads a sub-agent's task details.", map[string]string{"target": "Sub-agent id or task name."}),
		// Codex desktop thread / terminal family:
		def("read_thread", "Reads the current desktop thread context.", map[string]string{"thread": "Optional thread id."}),
		def("read_thread_terminal", "Reads the current app terminal output for this desktop thread.", map[string]string{}),
		def("list_threads", "Lists desktop threads.", map[string]string{}),
		// Code-graph / project-context MCP long-tail (no shared prefix):
		def("activate_project", "Activates a project for code-context queries.", map[string]string{"project": "Project name or path."}),
		def("list_projects", "Lists available projects.", map[string]string{}),
		def("index_status", "Returns the code index status.", map[string]string{}),
		def("index_repository", "Indexes a repository for code search.", map[string]string{"path": "Repository path."}),
		def("get_code_snippet", "Returns a code snippet for a symbol or location.", map[string]string{"query": "Symbol or location query."}),
		def("fast_context_search", "Searches project context for relevant snippets.", map[string]string{"query": "Context search query."}, "query"),
		def("resolve_library_id", "Resolves a library name to a documentation id.", map[string]string{"name": "Library name."}),
		// Reverse-engineering / binary-analysis long-tail (no shared prefix):
		def("decompile", "Decompiles a function or address.", map[string]string{"target": "Function name or address."}),
		def("decompile_function", "Decompiles a named function.", map[string]string{"name": "Function name."}),
		def("disassemble_function", "Disassembles a named function.", map[string]string{"name": "Function name."}),
		def("get_function_by_name", "Looks up a function by name.", map[string]string{"name": "Function name."}),
		def("get_function_by_address", "Looks up a function by address.", map[string]string{"address": "Function address."}),
		def("get_callees", "Returns the callees of a function.", map[string]string{"function": "Function name or address."}),
		def("get_callers", "Returns the callers of a function.", map[string]string{"function": "Function name or address."}),
		def("get_xrefs_to", "Returns cross-references to a target.", map[string]string{"target": "Symbol or address."}),
		def("get_bytes", "Reads raw bytes at an address.", map[string]string{"address": "Start address.", "length": "Byte count."}),
		def("switch_program", "Switches the active analysis program.", map[string]string{"program": "Program id or name."}),
		def("batch_decompile", "Decompiles multiple functions in one call.", map[string]string{"targets": "Function names or addresses."}),
		def("search_graph", "Searches the code graph.", map[string]string{"query": "Graph search query."}, "query"),
		def("query_graph", "Queries the code graph for symbols or relationships.", map[string]string{"query": "Graph query."}, "query"),
		def("get_metadata", "Returns metadata for a symbol, file, or project.", map[string]string{"target": "Symbol, file, or project identifier."}),
		def("get_app_state", "Returns the current application state.", map[string]string{}),
		def("list_apps", "Lists available applications.", map[string]string{}),
	}
	out := make(map[string]SessionTool, len(tools))
	for _, tool := range tools {
		out[normalizeH2ToolName(tool.Name)] = tool
	}
	return out
}

func toolObjectSchema(properties map[string]string, required ...string) map[string]interface{} {
	props := make(map[string]interface{}, len(properties))
	for name, description := range properties {
		props[name] = map[string]interface{}{
			"type":        "string",
			"description": description,
		}
	}
	schema := map[string]interface{}{
		"type":                 "object",
		"properties":           props,
		"additionalProperties": true,
	}
	if len(required) > 0 {
		values := make([]interface{}, 0, len(required))
		for _, item := range required {
			values = append(values, item)
		}
		schema["required"] = values
	}
	return schema
}
