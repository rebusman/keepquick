package command

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"

	"keepquick/internal/domain"
	"keepquick/internal/usecase"
)

const (
	help = "Команды:\nstart — приветствие\nhelp — справка\nload <path> — загрузить образец\n" +
		"list [page] — список встреч\nstatus <id> — статус встречи\nget <id> — транскрипция и выжимка\n" +
		"find <запрос> — поиск по транскрипциям и выжимкам\nchat [#<id>] <вопрос> — вопрос по материалам встреч\n" +
		"retry <id> — повторить обработку после ошибки\ndelete <id> — удалить встречу\n" +
		"Чтобы загрузить запись, отправьте голосовое сообщение или аудиофайл."
	welcome           = "Добро пожаловать в KeepQuick!\n\n" + help
	unknownCommand    = "Неизвестная команда. Введите help"
	invalidID         = "ID встречи должен быть числом"
	unavailable       = "Не удалось выполнить команду. Попробуйте позже."
	emptyList         = "У вас пока нет встреч. Отправьте голосовое сообщение или аудиофайл, чтобы загрузить запись."
	findSyntax        = "find <запрос>"
	chatSyntax        = "chat [#<id>] <вопрос>"
	retrySyntax       = "retry <id>"
	deleteSyntax      = "delete <id>"
	alreadyCompleted  = "Встреча уже обработана"
	alreadyProcessing = "Встреча уже обрабатывается"
	nothingFound      = "Ничего не найдено"
	noMaterials       = "В сохранённых встречах ответа не найдено"
	maxText           = 4000
	maxParts          = 3
)

func plain(text string) Response {
	return Response{Parts: []string{text}}
}

func usage(syntax string) Response {
	return plain("Использование: " + syntax)
}

func (h *Handler) admission(req Request, result usecase.UploadResult, err error) Response {
	switch {
	case errors.Is(err, domain.ErrEventDeleted):
		return plain(fmt.Sprintf("Запись уже была обработана, встреча #%d удалена", result.ID))
	case result.ID > 0:
		if err != nil {
			h.failure(req, "duplicate cleanup")
		}
		status := result.Status
		if status == "" {
			status = domain.StatusCreated
		}
		return plain(fmt.Sprintf("Встреча #%d принята\nСтатус: %s", result.ID, status))
	case errors.Is(err, domain.ErrEmptyRecording):
		return plain("Файл пуст. Отправьте непустую запись.")
	case errors.Is(err, domain.ErrContentMismatch):
		return plain("Содержимое файла не соответствует формату. Проверьте запись и её расширение.")
	case errors.Is(err, domain.ErrUnsupportedFormat):
		return plain("Формат не поддерживается. Поддерживаемые форматы: " + strings.Join(h.opts.Formats, ", "))
	case errors.Is(err, domain.ErrFileTooLarge):
		return plain(fmt.Sprintf("Файл слишком большой. Лимит: %d байт", h.opts.MaxBytes))
	case errors.Is(err, domain.ErrFileNotFound):
		return plain("Файл не найден")
	default:
		return h.failure(req, "intake")
	}
}

func (h *Handler) list(ctx context.Context, req Request, owner int64, arg string) Response {
	page := int64(1)
	if arg != "" {
		var err error
		page, err = strconv.ParseInt(arg, 10, 64)
		if err != nil || page < 1 {
			return usage("list [page]")
		}
	}
	view, err := h.queries.ListMeetings(ctx, owner, page)
	switch {
	case errors.Is(err, usecase.ErrInvalidPage):
		return usage("list [page]")
	case err != nil:
		return h.failure(req, "list")
	case view.LastPage > 0:
		return plain(fmt.Sprintf("Страница пуста. Последняя страница: list %d", view.LastPage))
	case len(view.Items) == 0:
		return plain(emptyList)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Встречи · страница %d", page)
	for _, item := range view.Items {
		fmt.Fprintf(&b, "\n#%d · %s · %s", item.ID, date(item.CreatedAt), statusLabel(item.Status))
		if item.Title != "" {
			fmt.Fprintf(&b, " · %s", item.Title)
		}
	}
	if view.HasNext {
		fmt.Fprintf(&b, "\nСледующая страница: list %d", page+1)
	} else {
		b.WriteString("\nСледующей страницы нет")
	}
	return render("meetings.txt", b.String(), req.TextLimit)
}

func (h *Handler) status(ctx context.Context, req Request, owner int64, arg string) Response {
	id, invalid := meetingID(arg, "status <id>")
	if id == 0 {
		return invalid
	}
	view, err := h.queries.GetStatus(ctx, owner, id)
	if err != nil {
		return h.readError(req, id, err)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Встреча #%d\nСтатус: %s\nСоздана: %s\nСтатус изменён: %s",
		id, statusLabel(view.Status), date(view.CreatedAt), date(view.ChangedAt))
	if view.Status == domain.StatusFailed || view.NextAttempt != nil {
		fmt.Fprintf(&b, "\nПричина: %s\nПопыток: %d", statusReason(view.ErrorCode), view.Attempts)
	}
	if view.NextAttempt != nil {
		fmt.Fprintf(&b, "\nСледующая попытка: %s", date(*view.NextAttempt))
	}
	return render(fmt.Sprintf("status-%d.txt", id), b.String(), req.TextLimit)
}

func statusReason(code string) string {
	switch code {
	case "provider_unavailable", "temporary":
		return "Сервис обработки временно недоступен."
	case "provider_rate_limited", "rate_limited":
		return "Сервис обработки ограничил частоту запросов."
	case "timeout":
		return "Истекло время ожидания обработки."
	case domain.RecoveryLimitExceeded:
		return "Превышен лимит восстановлений после сбоев. Можно повторить обработку командой retry."
	case domain.TranscriptTooLongCode:
		return "Запись слишком длинная для обработки."
	case "unsupported_format":
		return "Не удалось распознать формат записи."
	case "unsupported_input":
		return "Сервис обработки не принял запись: неверный формат или содержимое."
	case "recording_missing":
		return "Файл записи отсутствует."
	case "provider_invalid_response", "invalid_response":
		return "Сервис обработки вернул некорректный результат."
	default:
		return "Не удалось обработать запись."
	}
}

func (h *Handler) get(ctx context.Context, req Request, owner int64, arg string) Response {
	id, invalid := meetingID(arg, "get <id>")
	if id == 0 {
		return invalid
	}
	view, err := h.queries.GetMeeting(ctx, owner, id)
	if err != nil {
		return h.readError(req, id, err)
	}
	if view.Transcript == nil {
		return plain("Транскрипция ещё не готова\nСтатус: " + statusLabel(view.Status))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "Встреча #%d\n\nТранскрипция\n%s\n\nВыжимка\n", id, *view.Transcript)
	if view.Summary == nil {
		b.WriteString("Выжимка ещё не готова")
	} else {
		writeSummary(&b, view.Summary)
	}
	return render(fmt.Sprintf("meeting-%d.txt", id), b.String(), req.TextLimit)
}

func (h *Handler) find(ctx context.Context, req Request, owner int64, arg string) Response {
	if arg == "" {
		return usage(findSyntax)
	}
	h.logMaterialCommand(ctx, req, "find", "started", 0)
	hits, err := h.search.SearchMeetings(ctx, owner, arg)
	if err != nil {
		h.logMaterialCommand(ctx, req, "find", "failed", 0)
		return h.failure(req, "find")
	}
	h.logMaterialCommand(ctx, req, "find", "completed", len(hits))
	if len(hits) == 0 {
		return plain(nothingFound)
	}
	var b strings.Builder
	b.WriteString("Результаты поиска:")
	for _, hit := range hits {
		fmt.Fprintf(&b, "\n#%d · %s · %s\n%s",
			hit.ID, date(hit.CreatedAt), statusLabel(hit.Status), highlight(hit.Snippet))
	}
	return render("find.txt", b.String(), req.TextLimit)
}

// highlight превращает нейтральные маркеры совпадения в видимое выделение.
func highlight(snippet string) string {
	return strings.NewReplacer(usecase.MarkStart, "«", usecase.MarkStop, "»").Replace(snippet)
}

func (h *Handler) chat(ctx context.Context, req Request, owner int64, arg string) Response {
	id, question, invalid := chatArgs(arg)
	if invalid.Parts != nil {
		return invalid
	}
	h.logMaterialCommand(ctx, req, "chat", "started", 0)
	answer, err := h.chats.AskQuestion(ctx, owner, id, question)
	switch {
	case errors.Is(err, domain.ErrNotFound):
		h.logMaterialCommand(ctx, req, "chat", "failed", 0)
		return plain(fmt.Sprintf("Встреча #%d не найдена", id))
	case err != nil:
		h.logMaterialCommand(ctx, req, "chat", "failed", 0)
		return h.failure(req, "chat")
	case answer.Answer == "":
		h.logMaterialCommand(ctx, req, "chat", "no_materials", 0)
		return plain(noMaterials)
	}
	h.logMaterialCommand(ctx, req, "chat", "completed", len(answer.Sources))
	var b strings.Builder
	b.WriteString(answer.Answer)
	if len(answer.Sources) > 0 {
		sources := make([]string, 0, len(answer.Sources))
		for _, source := range answer.Sources {
			sources = append(sources, fmt.Sprintf("#%d", source))
		}
		fmt.Fprintf(&b, "\nИсточники: %s", strings.Join(sources, ", "))
	}
	return render("chat.txt", b.String(), req.TextLimit)
}

func (h *Handler) retry(ctx context.Context, req Request, owner int64, arg string) Response {
	id, invalid := meetingID(arg, retrySyntax)
	if id == 0 {
		return invalid
	}
	status, err := h.manager.RetryMeeting(ctx, owner, id)
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return plain(fmt.Sprintf("Встреча #%d не найдена", id))
	case errors.Is(err, domain.ErrInvalidTransition):
		if status == domain.StatusCompleted {
			return plain(alreadyCompleted)
		}
		return plain(alreadyProcessing)
	case err != nil:
		return h.failure(req, "retry")
	}
	return plain(fmt.Sprintf("Повтор обработки встречи #%d запущен\nСтатус: %s", id, status))
}

func (h *Handler) delete(ctx context.Context, req Request, owner int64, arg string) Response {
	id, invalid := meetingID(arg, deleteSyntax)
	if id == 0 {
		return invalid
	}
	err := h.manager.DeleteMeeting(ctx, owner, id)
	switch {
	case errors.Is(err, domain.ErrNotFound):
		return plain(fmt.Sprintf("Встреча #%d не найдена", id))
	case errors.Is(err, usecase.ErrCommitUncertain):
		return plain(fmt.Sprintf("Не удалось подтвердить удаление встречи #%d. Проверьте её наличие командой list", id))
	case err != nil:
		return h.failure(req, "delete")
	}
	return plain(fmt.Sprintf("Встреча #%d удалена. Очистка аудиофайла выполняется в фоне", id))
}

func (h *Handler) logMaterialCommand(ctx context.Context, req Request, operation, status string, count int) {
	if h.opts.Logger != nil {
		h.opts.Logger.DebugContext(ctx, "bot material command", "platform", req.Platform,
			"event_id", req.SourceEventID, "operation", operation, "status", status, "meetings", count)
	}
}

func writeSummary(b *strings.Builder, summary *domain.Summary) {
	fmt.Fprintf(b, "%s\n%s", summary.Title, summary.Text)
	for _, section := range []struct {
		title string
		items []string
	}{{"Ключевые пункты", summary.KeyPoints}, {"Решения", summary.Decisions}, {"Задачи", summary.ActionItems}} {
		if len(section.items) != 0 {
			fmt.Fprintf(b, "\n\n%s\n• %s", section.title, strings.Join(section.items, "\n• "))
		}
	}
}

func (h *Handler) readError(req Request, id int64, err error) Response {
	if errors.Is(err, domain.ErrNotFound) {
		return plain(fmt.Sprintf("Встреча #%d не найдена", id))
	}
	return h.failure(req, "read meeting")
}

func date(t time.Time) string {
	return t.UTC().Format("02.01.2006 15:04:05 UTC")
}

func statusLabel(status domain.JobStatus) string {
	switch status {
	case domain.StatusCreated:
		return "В очереди"
	case domain.StatusProcessing:
		return "Распознаётся"
	case domain.StatusTranscribed:
		return "Готовится выжимка"
	case domain.StatusSummarized:
		return "Завершается"
	case domain.StatusCompleted:
		return "Готово"
	case domain.StatusFailed:
		return "Ошибка"
	default:
		return string(status)
	}
}

func render(filename, text string, limit int) Response {
	parts := splitText(text, limit)
	if len(parts) > maxParts {
		return Response{File: &File{Name: filename, Text: text}}
	}
	return Response{Parts: parts}
}

// splitText делит текст на части не длиннее limit UTF-16 единиц, не разрывая рун.
func splitText(text string, limit int) []string {
	if limit <= 0 || limit > maxText {
		limit = maxText
	}
	var parts []string
	start, units := 0, 0
	for i, r := range text {
		width := utf16.RuneLen(r)
		if i > start && units+width > limit {
			parts = append(parts, text[start:i])
			start, units = i, 0
		}
		units += width
	}
	return append(parts, text[start:])
}

// StartedMessage — уведомление о начале обработки встречи.
func StartedMessage(meetingID int64) Response {
	return plain(fmt.Sprintf("Встреча #%d взята в обработку", meetingID))
}

// CompletedMessage — уведомление об успешной обработке с выжимкой в формате get.
func CompletedMessage(meetingID int64, summary domain.Summary, textLimit int) Response {
	var b strings.Builder
	fmt.Fprintf(&b, "Встреча #%d обработана\n\n", meetingID)
	if summary.Text == domain.NoSpeechText {
		b.WriteString(domain.NoSpeechText)
	} else {
		writeSummary(&b, &summary)
	}
	return Response{Parts: splitText(b.String(), textLimit)}
}

// FailedMessage — уведомление об ошибке с причиной из каталога status и подсказкой retry.
func FailedMessage(meetingID int64, reason string, textLimit int) Response {
	text := fmt.Sprintf("Встреча #%d не обработана: %s Повторить: retry %d",
		meetingID, statusReason(reason), meetingID)
	return Response{Parts: splitText(text, textLimit)}
}
