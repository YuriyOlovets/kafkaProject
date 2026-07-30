package messenger

import (
	"regexp"
	"strings"
	"unicode"
)

// Censor маскирует запрещённые слова в тексте символами '*'.
// Регистр не учитывается; границы слова — небуквенные символы.
func Censor(text string, banned []string) string {
	if text == "" || len(banned) == 0 {
		return text
	}

	result := text
	for _, word := range banned {
		word = strings.TrimSpace(word)
		if word == "" {
			continue
		}
		result = maskWord(result, word)
	}
	return result
}

func maskWord(text, word string) string {
	// Строим regex с границами слова (unicode-friendly через callback).
	lowerWord := strings.ToLower(word)
	var b strings.Builder
	b.Grow(len(text))

	runes := []rune(text)
	wrunes := []rune(lowerWord)
	n, m := len(runes), len(wrunes)

	for i := 0; i < n; {
		if i+m <= n && matchAt(runes, i, wrunes) && isWordBoundary(runes, i, m) {
			for k := 0; k < m; k++ {
				b.WriteRune('*')
			}
			i += m
			continue
		}
		b.WriteRune(runes[i])
		i++
	}
	return b.String()
}

func matchAt(runes []rune, i int, word []rune) bool {
	for j := 0; j < len(word); j++ {
		if unicode.ToLower(runes[i+j]) != word[j] {
			return false
		}
	}
	return true
}

func isWordBoundary(runes []rune, start, length int) bool {
	if start > 0 && isWordChar(runes[start-1]) {
		return false
	}
	end := start + length
	if end < len(runes) && isWordChar(runes[end]) {
		return false
	}
	return true
}

func isWordChar(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_'
}

// MustCompileBanned — вспомогательный regex (на будущее / тесты).
func MustCompileBanned(word string) *regexp.Regexp {
	return regexp.MustCompile(`(?i)\b` + regexp.QuoteMeta(word) + `\b`)
}
