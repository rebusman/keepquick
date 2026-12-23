//nolint:testpackage // depguard: тестовые порты находятся в том же пакете.
package usecase

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"keepquick/internal/domain"
)

type chatSearchFake struct {
	calls int
	owner int64
	query SearchQuery
	hits  []SearchHit
	err   error
}

func (f *chatSearchFake) Search(_ context.Context, owner int64, q SearchQuery) ([]SearchHit, error) {
	f.calls++
	f.owner, f.query = owner, q
	if f.err != nil {
		return nil, f.err
	}
	return f.hits[:min(len(f.hits), q.Limit)], nil
}

type chatContentFake struct {
	owner   int64
	calls   []int64
	content map[int64]MeetingContent
}

func (f *chatContentFake) ReadChatContent(_ context.Context, owner, id int64, _ string) (MeetingContent, error) {
	f.owner = owner
	f.calls = append(f.calls, id)
	if c, ok := f.content[id]; ok {
		return c, nil
	}
	return MeetingContent{}, domain.ErrNotFound
}

type answerFake struct {
	calls    int
	question string
	docs     []ContextDoc
	answer   string
	err      error
	block    bool
}

func (f *answerFake) Answer(ctx context.Context, question string, docs []ContextDoc) (string, error) {
	f.calls++
	f.question, f.docs = question, docs
	if f.block {
		<-ctx.Done()
		return "", ctx.Err()
	}
	return f.answer, f.err
}

type historyFake struct {
	saved []ChatMessage
	err   error
}

func (f *historyFake) Save(_ context.Context, m ChatMessage) error {
	if f.err != nil {
		return f.err
	}
	f.saved = append(f.saved, m)
	return nil
}

func chatContent() MeetingContent {
	transcript := "транскрипция встречи"
	return MeetingContent{
		Status:     domain.StatusCompleted,
		Transcript: &transcript,
		Summary:    &domain.Summary{Title: "Тема", Text: "выжимка встречи"},
	}
}

func chatFixture(budget int) (*chatSearchFake, *chatContentFake, *answerFake, *historyFake, *ChatUseCase) {
	search := &chatSearchFake{}
	content := &chatContentFake{content: map[int64]MeetingContent{}}
	llm := &answerFake{answer: "подготовленный ответ"}
	history := &historyFake{}
	return search, content, llm, history, NewChatUseCase(search, content, llm, history, budget, time.Minute)
}

func TestAskQuestionArchive(t *testing.T) {
	search, content, llm, history, c := chatFixture(12000)
	for _, id := range []int64{1, 2, 3, 4} {
		search.hits = append(search.hits, SearchHit{
			ID: id, Snippet: MarkStart + "релизу" + MarkStop + " готовим … второй " + MarkStart + "фрагмент" + MarkStop,
		})
		content.content[id] = chatContent()
	}
	got, err := c.AskQuestion(t.Context(), 10, 0, "Что решили по релизу?")
	if err != nil || got.Answer != "подготовленный ответ" {
		t.Fatalf("answer = %+v, %v", got, err)
	}
	if search.calls != 1 || search.owner != 10 || search.query.Query != "Что решили по релизу?" ||
		!slices.Equal(search.query.Keywords, []string{"решили", "релизу"}) ||
		search.query.Limit != maxChatMeetings {
		t.Fatalf("search received owner=%d query=%+v calls=%d", search.owner, search.query, search.calls)
	}
	if len(content.calls) != maxChatMeetings {
		t.Fatalf("отбор до трёх встреч, прочитано %d", len(content.calls))
	}
	if len(llm.docs) != 6 {
		t.Fatalf("выжимка и фрагмент транскрипции на встречу, документов %d: %+v", len(llm.docs), llm.docs)
	}
	for _, doc := range llm.docs {
		if doc.MeetingID == 4 || strings.Contains(doc.Text, MarkStart) || strings.Contains(doc.Text, MarkStop) {
			t.Fatalf("лишний или немаркированный документ: %+v", doc)
		}
	}
	if len(got.Sources) != 3 || got.Sources[0] != 1 || got.Sources[2] != 3 {
		t.Fatalf("sources = %v", got.Sources)
	}
	if len(history.saved) != 1 || history.saved[0].Owner != 10 || history.saved[0].MeetingID != nil ||
		history.saved[0].Question != "Что решили по релизу?" || history.saved[0].Answer != "подготовленный ответ" {
		t.Fatalf("history = %+v", history.saved)
	}
}

func TestAskQuestionByMeeting(t *testing.T) {
	search, content, llm, history, c := chatFixture(12000)
	content.content[42] = chatContent()
	got, err := c.AskQuestion(t.Context(), 10, 42, "Кто отвечает за миграцию?")
	if err != nil || got.Answer != "подготовленный ответ" {
		t.Fatalf("answer = %+v, %v", got, err)
	}
	if search.calls != 0 {
		t.Fatal("вопрос по ID не использует поиск")
	}
	if content.owner != 10 || len(content.calls) != 1 || content.calls[0] != 42 {
		t.Fatalf("content reads owner=%d calls=%v", content.owner, content.calls)
	}
	if len(got.Sources) != 1 || got.Sources[0] != 42 {
		t.Fatalf("sources = %v", got.Sources)
	}
	for _, doc := range llm.docs {
		if doc.MeetingID != 42 {
			t.Fatalf("материалы только указанной встречи: %+v", doc)
		}
	}
	if len(history.saved) != 1 || history.saved[0].MeetingID == nil || *history.saved[0].MeetingID != 42 {
		t.Fatalf("history = %+v", history.saved)
	}
}

// бюджет по символам без разрыва UTF-8.
func TestAskQuestionUnicodeBudget(t *testing.T) {
	search, content, llm, _, c := chatFixture(60)
	long := strings.Repeat("ж🙂", 500)
	for _, id := range []int64{1, 2} {
		search.hits = append(search.hits, SearchHit{ID: id})
		text := long
		content.content[id] = MeetingContent{Transcript: &text}
	}
	got, err := c.AskQuestion(t.Context(), 10, 0, "вопрос")
	if err != nil {
		t.Fatalf("AskQuestion: %v", err)
	}
	total := 0
	for _, doc := range llm.docs {
		if !utf8.ValidString(doc.Text) {
			t.Fatalf("разрыв UTF-8 в документе %q", doc.Text)
		}
		total += utf8.RuneCountInString(doc.Text)
	}
	if total > 60 || total == 0 {
		t.Fatalf("бюджет символов: передано %d рун", total)
	}
	if len(got.Sources) != 1 || got.Sources[0] != 1 {
		t.Fatalf("источники только переданных документов: %v", got.Sources)
	}
}

func TestAskQuestionBudgetNeedsMeetingMaterial(t *testing.T) {
	const heading = "Встреча #42. Выжимка: Тема\n"
	for _, tc := range []struct {
		name   string
		budget int
		want   string
	}{
		{name: "partial heading", budget: 1},
		{name: "whole heading", budget: utf8.RuneCountInString(heading)},
		{name: "one material rune", budget: utf8.RuneCountInString(heading) + 1, want: heading + "в"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, content, llm, history, chat := chatFixture(tc.budget)
			meeting := chatContent()
			meeting.Transcript = nil
			content.content[42] = meeting
			got, err := chat.AskQuestion(t.Context(), 10, 42, "Кто отвечает?")
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "" {
				if llm.calls != 0 || got.Answer != "" || len(got.Sources) != 0 || len(history.saved) != 0 {
					t.Fatalf("без материалов: answer=%+v, provider calls=%d, history=%d",
						got, llm.calls, len(history.saved))
				}
				return
			}
			if llm.calls != 1 || len(llm.docs) != 1 || llm.docs[0].Text != tc.want ||
				len(got.Sources) != 1 || got.Sources[0] != 42 {
				t.Fatalf("с материалами: answer=%+v, provider calls=%d, docs=%+v", got, llm.calls, llm.docs)
			}
		})
	}
}

func TestAskQuestionWithoutMaterials(t *testing.T) {
	_, content, llm, history, c := chatFixture(12000)
	got, err := c.AskQuestion(t.Context(), 10, 0, "вопрос без совпадений")
	if err != nil || got.Answer != "" || got.Sources != nil {
		t.Fatalf("empty archive = %+v, %v", got, err)
	}
	content.content[42] = MeetingContent{Status: domain.StatusCreated}
	got, err = c.AskQuestion(t.Context(), 10, 42, "вопрос по встрече без материалов")
	if err != nil || got.Answer != "" {
		t.Fatalf("meeting without materials = %+v, %v", got, err)
	}
	if llm.calls != 0 || len(history.saved) != 0 {
		t.Fatalf("без материалов вызова LLM нет: calls=%d history=%d", llm.calls, len(history.saved))
	}
}

func TestAskQuestionForeignMeeting(t *testing.T) {
	_, _, llm, history, c := chatFixture(12000)
	_, err := c.AskQuestion(t.Context(), 10, 77, "вопрос по чужой встрече")
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("foreign meeting err = %v", err)
	}
	_, err = c.AskQuestion(t.Context(), 10, 999, "вопрос по отсутствующей встрече")
	if !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing meeting err = %v", err)
	}
	if llm.calls != 0 || len(history.saved) != 0 {
		t.Fatalf("для чужой и отсутствующей встречи вызова LLM нет: calls=%d", llm.calls)
	}
}

func TestAskQuestionProviderError(t *testing.T) {
	search, content, llm, history, c := chatFixture(12000)
	search.hits = []SearchHit{{ID: 1}}
	content.content[1] = chatContent()
	llm.err = ErrUnavailable
	if _, err := c.AskQuestion(t.Context(), 10, 0, "вопрос"); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("provider err = %v", err)
	}
	if len(history.saved) != 0 {
		t.Fatal("ошибка провайдера не сохраняется в истории")
	}
}

func TestAskQuestionHistoryError(t *testing.T) {
	search, content, _, history, c := chatFixture(12000)
	search.hits = []SearchHit{{ID: 1}}
	content.content[1] = chatContent()
	history.err = errors.New("storage down")
	if _, err := c.AskQuestion(t.Context(), 10, 0, "вопрос"); err == nil ||
		!strings.Contains(err.Error(), "save chat history") {
		t.Fatalf("history err = %v", err)
	}
}

// следующий вопрос независим от истории.
func TestAskQuestionIndependentHistory(t *testing.T) {
	search, content, llm, history, c := chatFixture(12000)
	search.hits = []SearchHit{{ID: 1}}
	content.content[1] = chatContent()
	if _, err := c.AskQuestion(t.Context(), 10, 0, "первый вопрос"); err != nil {
		t.Fatalf("first question: %v", err)
	}
	if _, err := c.AskQuestion(t.Context(), 10, 0, "второй вопрос"); err != nil {
		t.Fatalf("second question: %v", err)
	}
	if len(history.saved) != 2 {
		t.Fatalf("history = %+v", history.saved)
	}
	if llm.question != "второй вопрос" {
		t.Fatalf("llm question = %q", llm.question)
	}
	for _, doc := range llm.docs {
		if strings.Contains(doc.Text, "первый вопрос") || strings.Contains(doc.Text, "подготовленный ответ") {
			t.Fatalf("история попала в контекст: %+v", doc)
		}
	}
}

// таймаут вызова ответа.
func TestAskQuestionAnswerTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		search, content, llm, history, c := chatFixture(12000)
		search.hits = []SearchHit{{ID: 1}}
		content.content[1] = chatContent()
		llm.block = true
		c.timeout = 5 * time.Second
		_, err := c.AskQuestion(t.Context(), 10, 0, "вопрос")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("timeout err = %v", err)
		}
		if len(history.saved) != 0 {
			t.Fatal("таймаут не сохраняется в истории")
		}
	})
}

func TestQuestionKeywords(t *testing.T) {
	got := questionKeywords("Когда состоится релиз? Релиз or 2026 и Go, ИИ, БД, QA на Go")
	want := []string{"состоится", "релиз", "2026", "go", "ии", "бд", "qa"}
	if !slices.Equal(got, want) {
		t.Fatalf("keywords = %v, want %v", got, want)
	}
}

func TestAskQuestionOnlyStopWords(t *testing.T) {
	search, content, llm, history, c := chatFixture(12000)
	search.hits = []SearchHit{{ID: 1}}
	content.content[1] = chatContent()
	got, err := c.AskQuestion(t.Context(), 10, 0, "Что это было?")
	if err != nil || got.Answer != "" || len(got.Sources) != 0 {
		t.Fatalf("answer = %+v, %v", got, err)
	}
	if search.calls != 0 || len(content.calls) != 0 || llm.calls != 0 || len(history.saved) != 0 {
		t.Fatalf("search=%d content=%v llm=%d history=%d", search.calls, content.calls, llm.calls, len(history.saved))
	}
}

func TestAskQuestionOnlyStopWordsLogsSkip(t *testing.T) {
	var logs strings.Builder
	search, _, _, _, _ := chatFixture(12000)
	c := NewChatUseCase(search, &chatContentFake{}, &answerFake{}, &historyFake{}, 12000, time.Minute,
		WithChatLogger(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))
	if _, err := c.AskQuestion(t.Context(), 10, 0, "Что это было?"); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "question has no keywords") ||
		strings.Contains(logs.String(), "[FIX") || strings.Contains(logs.String(), "было") {
		t.Fatalf("log = %q", logs.String())
	}
}

func TestAskQuestionIncludesSummaryLists(t *testing.T) {
	_, content, llm, _, c := chatFixture(12000)
	meeting := chatContent()
	meeting.Transcript = nil
	meeting.Summary.ActionItems = []string{"Иван готовит миграцию"}
	meeting.Summary.Decisions = []string{"Релиз в пятницу"}
	content.content[42] = meeting
	if _, err := c.AskQuestion(t.Context(), 10, 42, "Кто готовит миграцию?"); err != nil {
		t.Fatal(err)
	}
	var sb strings.Builder
	for _, doc := range llm.docs {
		sb.WriteString(doc.Text)
	}
	all := sb.String()
	if !strings.Contains(all, "Иван готовит миграцию") || !strings.Contains(all, "Релиз в пятницу") {
		t.Fatalf("списки выжимки не попали в контекст: %q", all)
	}
}
