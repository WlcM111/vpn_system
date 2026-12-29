package main

import (
	"encoding/json"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"unicode"
	"unicode/utf16"
)

// checkMessage проверяет сообщение так, как это делает Telegram: разметку,
// длину, кнопки. Настоящий Bot API отклоняет такое сообщение с кодом 400, и
// человек его не получает; без этой проверки стаб скрывал бы ошибку.
//
// Источник: core.telegram.org/bots/api (Formatting options, sendMessage,
// InlineKeyboardButton).
func checkMessage(method string, p map[string]string) error {
	text := p["text"]
	if strings.HasPrefix(method, "send") || method == "editMessageText" {
		if method == "sendMessage" && strings.TrimSpace(text) == "" {
			return fmt.Errorf("message text is empty")
		}
		if len(utf16.Encode([]rune(text))) > 4096 {
			return fmt.Errorf("message is too long")
		}
		switch p["parse_mode"] {
		case "":
		case "Markdown":
			if err := checkMarkdown([]rune(text)); err != nil {
				return err
			}
		case "HTML":
			if err := checkHTML(text); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported parse_mode")
		}
	}
	if raw := p["reply_markup"]; raw != "" {
		return checkButtons(raw)
	}
	return nil
}

// checkMarkdown — прежняя разметка Markdown: сущности не вкладываются, знак без
// пары — ошибка. Подчёркивание внутри слова (@vpn_house_bot) Telegram принял бы
// за курсив и потерял, поэтому здесь это тоже ошибка.
func checkMarkdown(s []rune) error {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '\\' && i+1 < len(s) && strings.ContainsRune("_*`[", s[i+1]) {
			i++
			continue
		}
		if !strings.ContainsRune("_*`[", c) {
			continue
		}
		end := c
		if c == '[' {
			end = ']'
		}
		j := i + 1
		for j < len(s) && s[j] != end {
			j++
		}
		if j == len(s) {
			return fmt.Errorf("can't parse entities: can't find end of the entity starting at %d", i)
		}
		if c == '_' && i > 0 && (unicode.IsLetter(s[i-1]) || unicode.IsDigit(s[i-1])) {
			return fmt.Errorf("underscore inside a word is lost in Markdown: %q", string(s[max(0, i-12):min(len(s), i+12)]))
		}
		if c == '[' && j+1 < len(s) && s[j+1] == '(' {
			k := j + 2
			for k < len(s) && s[k] != ')' {
				k++
			}
			j = min(k, len(s)-1)
		}
		i = j
	}
	return nil
}

var tagRe = regexp.MustCompile(`<(/?)([a-zA-Z-]+)([^>]*)>`)

func checkHTML(s string) error {
	var open []string
	for _, m := range tagRe.FindAllStringSubmatch(s, -1) {
		tag := strings.ToLower(m[2])
		if !strings.Contains(" b strong i em u ins s strike del a code pre blockquote tg-spoiler span ", " "+tag+" ") {
			return fmt.Errorf("can't parse entities: unsupported tag %q", tag)
		}
		if m[1] == "" {
			open = append(open, tag)
			continue
		}
		if len(open) == 0 || open[len(open)-1] != tag {
			return fmt.Errorf("can't parse entities: unexpected end tag %q", tag)
		}
		open = open[:len(open)-1]
	}
	if len(open) > 0 {
		return fmt.Errorf("can't parse entities: tag %q is not closed", open[0])
	}
	if rest := tagRe.ReplaceAllString(s, ""); strings.ContainsAny(rest, "<>") {
		return fmt.Errorf("can't parse entities: raw < or >")
	}
	return nil
}

func checkButtons(raw string) error {
	var markup struct {
		Inline [][]struct {
			Text         string  `json:"text"`
			URL          *string `json:"url"`
			CallbackData *string `json:"callback_data"`
		} `json:"inline_keyboard"`
	}
	if err := json.Unmarshal([]byte(raw), &markup); err != nil {
		return fmt.Errorf("can't parse reply keyboard markup")
	}
	for _, row := range markup.Inline {
		if len(row) > 8 {
			return fmt.Errorf("too many buttons in a row")
		}
		for _, b := range row {
			switch {
			case b.Text == "":
				return fmt.Errorf("button text is empty")
			case b.CallbackData != nil && (*b.CallbackData == "" || len(*b.CallbackData) > 64):
				return fmt.Errorf("BUTTON_DATA_INVALID")
			case b.URL != nil:
				u, err := url.Parse(*b.URL)
				if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http" && u.Scheme != "tg") {
					return fmt.Errorf("BUTTON_URL_INVALID: %s", *b.URL)
				}
			case b.CallbackData == nil:
				return fmt.Errorf("button %q does nothing", b.Text)
			}
		}
	}
	return nil
}
