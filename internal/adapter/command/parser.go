package command

import (
	"strconv"
	"strings"
	"unicode"
)

func parse(text string) (string, string) {
	text = strings.TrimSpace(text)
	name, explicit := strings.CutPrefix(text, "/")
	arg := ""
	if i := strings.IndexFunc(name, unicode.IsSpace); i >= 0 {
		name, arg = name[:i], strings.TrimSpace(name[i:])
	}
	name, _, _ = strings.Cut(name, "@")
	name = strings.ToLower(name)
	switch name {
	case "start", "help", "load", "list", "status", "get", "find", "chat", "retry", "delete":
		return name, arg
	default:
		if explicit {
			return "/", ""
		}
		return "", ""
	}
}

// chatArgs извлекает начальный #<id> и текст вопроса; без префикса вопрос идёт по архиву.
func chatArgs(arg string) (int64, string, Response) {
	if arg == "" {
		return 0, "", usage(chatSyntax)
	}
	rest, prefixed := strings.CutPrefix(arg, "#")
	if !prefixed {
		return 0, arg, Response{}
	}
	idText, question := rest, ""
	if i := strings.IndexFunc(rest, unicode.IsSpace); i >= 0 {
		idText, question = rest[:i], strings.TrimSpace(rest[i:])
	}
	id, err := strconv.ParseInt(idText, 10, 64)
	if err != nil {
		return 0, "", plain(invalidID)
	}
	if id <= 0 || question == "" {
		return 0, "", usage(chatSyntax)
	}
	return id, question, Response{}
}

func meetingID(arg, syntax string) (int64, Response) {
	if arg == "" {
		return 0, usage(syntax)
	}
	id, err := strconv.ParseInt(arg, 10, 64)
	if err != nil {
		return 0, plain(invalidID)
	}
	if id <= 0 {
		return 0, usage(syntax)
	}
	return id, Response{}
}
