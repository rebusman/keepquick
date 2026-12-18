package usecase

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"keepquick/internal/domain"
)

const (
	maxChatMeetings         = 3
	maxTranscriptFragments  = 2
	transcriptFragmentChars = 2000
)

// ChatAnswer — ответ по материалам и ID встреч, материалы которых вошли в контекст.
type ChatAnswer struct {
	Answer  string
	Sources []int64
}

type chatMaterial struct {
	meetingID int64
	heading   string
	text      string
}

// ChatUseCase реализует сценарий на узких портах поиска, чтения материалов, ответа и истории.
type ChatUseCase struct {
	search  MeetingSearch
	content MeetingContentReader
	llm     Answerer
	history ChatRepository
	budget  int
	timeout time.Duration
	logger  *slog.Logger
}

// ChatOption настраивает ChatUseCase.
type ChatOption func(*ChatUseCase)

// WithChatLogger задаёт логгер для чата.
func WithChatLogger(logger *slog.Logger) ChatOption {
	return func(c *ChatUseCase) {
		c.logger = logger
	}
}

// NewChatUseCase собирает сценарий с бюджетом контекста в символах и таймаутом вызова ответа.
func NewChatUseCase(
	search MeetingSearch,
	content MeetingContentReader,
	llm Answerer,
	history ChatRepository,
	budget int,
	timeout time.Duration,
	options ...ChatOption,
) *ChatUseCase {
	c := &ChatUseCase{
		search: search, content: content, llm: llm, history: history, budget: budget, timeout: timeout,
	}
	for _, option := range options {
		option(c)
	}
	return c
}

// AskQuestion отвечает по материалам владельца: meetingID == 0 — вопрос по архиву, иначе — по
// указанной встрече.
func (c *ChatUseCase) AskQuestion(
	ctx context.Context,
	owner, meetingID int64,
	question string,
) (ChatAnswer, error) {
	materials, err := c.collectDocs(ctx, owner, meetingID, question)
	if err != nil {
		return ChatAnswer{}, err
	}
	docs := c.fitBudget(materials)
	if len(docs) == 0 {
		return ChatAnswer{}, nil
	}
	answerCtx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	answer, err := c.llm.Answer(answerCtx, question, docs)
	if err != nil {
		return ChatAnswer{}, fmt.Errorf("ask question: %w", err)
	}
	var link *int64
	if meetingID > 0 {
		link = &meetingID
	}
	if saveErr := c.history.Save(ctx, ChatMessage{
		Owner: owner, MeetingID: link, Question: question, Answer: answer,
	}); saveErr != nil {
		return ChatAnswer{}, fmt.Errorf("save chat history: %w", saveErr)
	}
	return ChatAnswer{Answer: answer, Sources: sourcesOf(docs)}, nil
}

func (c *ChatUseCase) collectDocs(
	ctx context.Context,
	owner, meetingID int64,
	question string,
) ([]chatMaterial, error) {
	if meetingID > 0 {
		content, err := c.content.ReadChatContent(ctx, owner, meetingID, question)
		if err != nil {
			return nil, fmt.Errorf("read meeting materials: %w", err)
		}
		return meetingDocs(meetingID, content), nil
	}
	keywords := questionKeywords(question)
	if len(keywords) == 0 {
		if c.logger != nil {
			c.logger.DebugContext(ctx, "question has no keywords, search skipped", "user_id", owner)
		}
		return nil, nil
	}
	hits, err := c.search.Search(ctx, owner, SearchQuery{
		Query: question, Keywords: keywords, Limit: maxChatMeetings,
	})
	if err != nil {
		return nil, fmt.Errorf("search chat materials: %w", err)
	}
	var docs []chatMaterial
	for _, hit := range hits {
		content, readErr := c.content.ReadChatContent(ctx, owner, hit.ID, question)
		if errors.Is(readErr, domain.ErrNotFound) {
			continue
		}
		if readErr != nil {
			return nil, fmt.Errorf("read meeting materials: %w", readErr)
		}
		docs = append(docs, meetingDocs(hit.ID, content)...)
	}
	return docs, nil
}

// meetingDocs собирает выжимку и фрагменты транскрипции встречи.
func meetingDocs(id int64, content MeetingContent) []chatMaterial {
	var docs []chatMaterial
	if content.Summary != nil {
		docs = append(docs, chatMaterial{
			meetingID: id,
			heading:   fmt.Sprintf("Встреча #%d. Выжимка: %s\n", id, content.Summary.Title),
			text:      content.Summary.Text,
		})
	}
	if lists := summaryLists(content.Summary); lists != "" {
		docs = append(docs, chatMaterial{
			meetingID: id,
			heading:   fmt.Sprintf("Встреча #%d. Итоги: ", id),
			text:      lists,
		})
	}
	if content.Transcript == nil || *content.Transcript == "" {
		return docs
	}
	for _, fragment := range transcriptFragments(*content.Transcript) {
		docs = append(docs, chatMaterial{
			meetingID: id,
			heading:   fmt.Sprintf("Встреча #%d. Фрагмент: ", id),
			text:      fragment,
		})
	}
	return docs
}

// fitBudget учитывает заголовки в бюджете, включая только документы с материалом.
func (c *ChatUseCase) fitBudget(materials []chatMaterial) []ContextDoc {
	var fitted []ContextDoc
	left := c.budget
	for _, material := range materials {
		headingChars := utf8.RuneCountInString(material.heading)
		available := left - headingChars
		body := strings.TrimSpace(material.text)
		if available <= 0 || body == "" {
			continue
		}
		bodyChars := min(utf8.RuneCountInString(body), available)
		if bodyChars == available {
			body = body[:runeBoundary(body, bodyChars)]
		}
		fitted = append(fitted, ContextDoc{MeetingID: material.meetingID, Text: material.heading + body})
		left -= headingChars + bodyChars
	}
	return fitted
}

func transcriptFragments(text string) []string {
	var fragments []string
	for len(text) > 0 && len(fragments) < maxTranscriptFragments {
		if utf8.RuneCountInString(text) <= transcriptFragmentChars {
			fragments = append(fragments, text)
			break
		}
		cut := runeBoundary(text, transcriptFragmentChars)
		fragments = append(fragments, text[:cut])
		text = text[cut:]
	}
	return fragments
}

func runeBoundary(s string, n int) int {
	offset := 0
	for range n {
		_, size := utf8.DecodeRuneInString(s[offset:])
		offset += size
	}
	return offset
}

func sourcesOf(docs []ContextDoc) []int64 {
	var sources []int64
	for _, doc := range docs {
		if !slices.Contains(sources, doc.MeetingID) {
			sources = append(sources, doc.MeetingID)
		}
	}
	return sources
}

func isChatStopWord(word string) bool {
	switch word {
	case "и", "в", "с", "о", "к", "а", "у", "я", "на", "за", "по", "из", "до", "от", "об", "со", "во", "не", "ли", "же",
		"мы", "вы", "он", "их", "то", "да", "но", "or", "of", "in", "to", "an", "and",
		"что", "как", "когда", "где", "кто", "какой", "какая", "какие", "какое", "это", "для", "или", "при", "над",
		"про", "чем", "его", "ему", "они", "она", "оно", "там", "тут", "был", "была", "были", "было", "будет",
		"есть", "ещё", "еще", "the":
		return true
	}
	return false
}

func questionKeywords(question string) []string {
	var keywords []string
	seen := make(map[string]bool)
	words := strings.FieldsFunc(strings.ToLower(question), func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	})
	for _, word := range words {
		if isChatStopWord(word) || seen[word] {
			continue
		}
		seen[word] = true
		keywords = append(keywords, word)
	}
	return keywords
}

func summaryLists(s *domain.Summary) string {
	if s == nil {
		return ""
	}
	var b strings.Builder
	for _, section := range []struct {
		label string
		items []string
	}{{"Ключевые пункты", s.KeyPoints}, {"Решения", s.Decisions}, {"Задачи", s.ActionItems}} {
		if len(section.items) > 0 {
			b.WriteString(section.label + ": " + strings.Join(section.items, "; ") + "\n")
		}
	}
	return b.String()
}
