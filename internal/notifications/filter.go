package notifications

import (
	"cmp"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Filter is a parsed notification filter: conditions in Tigris's SQL-like syntax, all of which must hold.
//
//	WHERE `key` REGEXP "^images/" AND `Event-Type` IN ("OBJECT_CREATED_PUT", "OBJECT_DELETED")
type Filter []condition

type condition func(Event) bool

// token matches one token: a `field`, a "string", a word or number, or a symbol.
var token = regexp.MustCompile("^\\s*(`[^`]*`|\"(?:[^\"\\\\]|\\\\.)*\"|'[^']*'|[A-Za-z0-9_.-]+|!=|>=|<=|[=<>(),])")

// ParseFilter parses a filter. A blank one matches every event.
func ParseFilter(text string) (Filter, error) {
	p := &parser{}
	for rest := strings.TrimSpace(text); rest != ""; rest = strings.TrimSpace(rest) {
		m := token.FindStringSubmatch(rest)
		if m == nil {
			return nil, fmt.Errorf("filter: unexpected %q", rest)
		}
		p.tokens = append(p.tokens, m[1])
		rest = rest[len(m[0]):]
	}
	if len(p.tokens) == 0 {
		return nil, nil
	}
	p.keyword("WHERE") // optional
	var filter Filter
	for {
		c, err := p.condition()
		if err != nil {
			return nil, fmt.Errorf("filter: %w", err)
		}
		filter = append(filter, c)
		if len(p.tokens) == 0 {
			return filter, nil
		}
		if !p.keyword("AND") {
			return nil, fmt.Errorf("filter: expected AND, got %q", p.tokens[0])
		}
	}
}

// Match reports whether every condition holds for an event.
func (f Filter) Match(e Event) bool {
	for _, holds := range f {
		if !holds(e) {
			return false
		}
	}
	return true
}

type parser struct{ tokens []string }

func (p *parser) next() string {
	if len(p.tokens) == 0 {
		return ""
	}
	t := p.tokens[0]
	p.tokens = p.tokens[1:]
	return t
}

func (p *parser) keyword(word string) bool {
	if len(p.tokens) > 0 && strings.EqualFold(p.tokens[0], word) {
		p.tokens = p.tokens[1:]
		return true
	}
	return false
}

func (p *parser) value() (string, error) {
	t := p.next()
	switch {
	case t == "":
		return "", errors.New("a value is missing")
	case t[0] == '"':
		// Only \" and \\ are escapes, so that "\.png$" keeps its backslash.
		return strings.NewReplacer(`\\`, `\`, `\"`, `"`).Replace(t[1 : len(t)-1]), nil
	case t[0] == '\'':
		return t[1 : len(t)-1], nil
	case strings.ContainsAny(t[:1], "`=<>!(),"):
		return "", fmt.Errorf("expected a value, got %s", t)
	}
	return t, nil
}

func (p *parser) condition() (condition, error) {
	name := p.next()
	field, known := fields[strings.ToLower(strings.Trim(name, "`"))]
	if !known {
		return nil, fmt.Errorf("unknown field %q", name)
	}
	op := strings.ToUpper(p.next())
	if op == "NOT" && p.keyword("IN") {
		op = "NOT IN"
	}
	switch op {
	case "IN", "NOT IN":
		if p.next() != "(" {
			return nil, fmt.Errorf("expected ( after %s", op)
		}
		var tests []func(Event) int
		for {
			value, err := p.value()
			if err != nil {
				return nil, err
			}
			compare, err := field.compare(value)
			if err != nil {
				return nil, err
			}
			tests = append(tests, compare)
			switch end := p.next(); end {
			case ",":
				continue
			case ")":
				return func(e Event) bool {
					in := slices.ContainsFunc(tests, func(compare func(Event) int) bool { return compare(e) == 0 })
					return in == (op == "IN")
				}, nil
			default:
				return nil, fmt.Errorf("expected , or ) in the list, got %q", end)
			}
		}
	}
	value, err := p.value()
	if err != nil {
		return nil, err
	}
	if op == "REGEXP" {
		if field.text == nil {
			return nil, fmt.Errorf("REGEXP can't be used on %s", name)
		}
		re, err := regexp.Compile(value)
		if err != nil {
			return nil, err
		}
		return func(e Event) bool { return re.MatchString(field.text(e)) }, nil
	}
	holds, known := operators[op]
	if !known {
		return nil, fmt.Errorf("unknown operator %q", op)
	}
	compare, err := field.compare(value)
	if err != nil {
		return nil, err
	}
	return func(e Event) bool { return holds(compare(e)) }, nil
}

var operators = map[string]func(int) bool{
	"=":  func(c int) bool { return c == 0 },
	"!=": func(c int) bool { return c != 0 },
	">":  func(c int) bool { return c > 0 },
	"<":  func(c int) bool { return c < 0 },
	">=": func(c int) bool { return c >= 0 },
	"<=": func(c int) bool { return c <= 0 },
}

type field struct {
	text func(Event) string // nil unless the field is text
	// compare parses a value, and returns how an event's compares to it.
	compare func(value string) (func(Event) int, error)
}

func textField(get func(Event) string) field {
	return field{text: get, compare: func(value string) (func(Event) int, error) {
		return func(e Event) int { return cmp.Compare(get(e), value) }, nil
	}}
}

var fields = map[string]field{
	"key":          textField(func(e Event) string { return e.Object.Key }),
	"event-type":   textField(func(e Event) string { return e.EventName }),
	"content-type": textField(func(e Event) string { return e.ContentType }),
	"content-length": {compare: func(value string) (func(Event) int, error) {
		n, err := strconv.ParseInt(value, 10, 64)
		return func(e Event) int { return cmp.Compare(e.Object.Size, n) }, err
	}},
	"last-modified": {compare: func(value string) (func(Event) int, error) {
		at, err := time.Parse(time.RFC3339, value)
		return func(e Event) int { return e.LastModified.Compare(at) }, err
	}},
}
