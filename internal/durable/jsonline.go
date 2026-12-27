package durable

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"unicode/utf8"
)

// StringField refers to a quoted value in an inspected line, without copying its payload.
type StringField struct {
	line          *io.SectionReader
	start, length int64
}

func (v StringField) ReadChunks(emit func(string) error) error {
	if v.line == nil {
		return nil
	}
	r := bufio.NewReader(io.NewSectionReader(v.line, v.start, v.length))
	return quoted(r, emit)
}

// Keep escape pairs, surrogate pairs and UTF-8 runes in the same JSON fragment.
func quoted(r *bufio.Reader, emit func(string) error) error {
	buf := make([]byte, 1, 8192)
	buf[0] = '"'
	for {
		b, e := r.ReadByte()
		if e != nil {
			return e
		}
		if b != '"' {
			buf = append(buf, b)
			if b == '\\' {
				c, e := r.ReadByte()
				if e != nil {
					return e
				}
				buf = append(buf, c)
				if c == 'u' {
					var hex [4]byte
					if _, e = io.ReadFull(r, hex[:]); e != nil {
						return e
					}
					buf = append(buf, hex[:]...)
					if (hex[0] == 'd' || hex[0] == 'D') && strings.ContainsRune("89aAbB", rune(hex[1])) {
						if next, _ := r.Peek(6); len(next) == 6 && next[0] == '\\' && next[1] == 'u' {
							buf = append(buf, next...)
							r.Discard(6)
						}
					}
				}
			} else if b >= utf8.RuneSelf {
				for i := 0; i < 3; i++ {
					next, _ := r.Peek(1)
					if len(next) == 0 || next[0]&0xc0 != 0x80 {
						break
					}
					c, _ := r.ReadByte()
					buf = append(buf, c)
				}
			}
			if len(buf) < 4096 {
				continue
			}
		}
		var s string
		if e = json.Unmarshal(append(buf, '"'), &s); e != nil {
			return e
		}
		if e = emit(s); e != nil {
			return e
		}
		if b == '"' {
			return nil
		}
		buf = buf[:1]
	}
}

// CompactLine retains the scalar metadata of the two flat schema-1 wire formats.
// Long strings are validated in chunks and can be revisited by their byte range.
func CompactLine(line *io.SectionReader, schema any, payload ...string) ([]byte, map[string]StringField, error) {
	r := bufio.NewReader(line)
	fields := map[string]StringField{}
	invalid := errors.New("invalid persistent JSON object")
	take := func() (byte, error) {
		for {
			b, e := r.ReadByte()
			if e != nil || !bytes.ContainsRune([]byte(" \t\r\n"), rune(b)) {
				return b, e
			}
		}
	}
	pos := func() int64 { n, _ := line.Seek(0, io.SeekCurrent); return n - int64(r.Buffered()) }
	b, e := take()
	if e != nil {
		return nil, nil, e
	}
	if b != '{' {
		return nil, nil, invalid
	}
	// Only retain schema fields. Validate each occurrence before overwriting a duplicate.
	tags := map[string]bool{}
	typ := reflect.TypeOf(schema).Elem()
	for i := 0; i < typ.NumField(); i++ {
		tags[strings.Split(typ.Field(i).Tag.Get("json"), ",")[0]] = true
	}
	values := map[string]json.RawMessage{}
	for {
		b, e = take()
		if e != nil {
			return nil, nil, e
		}
		if b != '"' {
			return nil, nil, invalid
		}
		key := ""
		e = quoted(r, func(s string) error {
			if len(key) < 128 {
				key += s
			}
			return nil
		})
		if e != nil {
			return nil, nil, e
		}
		b, e = take()
		if e != nil {
			return nil, nil, e
		}
		if b != ':' {
			return nil, nil, invalid
		}
		var out bytes.Buffer
		b, e = take()
		if e != nil {
			return nil, nil, e
		}
		if b == '"' {
			start := pos()
			field := ""
			for _, p := range payload {
				if strings.EqualFold(key, p) {
					field = p
				}
			}
			var small strings.Builder
			e = quoted(r, func(s string) error {
				if field == "" && small.Len() < 128 {
					small.WriteString(s)
				}
				return nil
			})
			if e != nil {
				return nil, nil, e
			}
			if field != "" {
				fields[field] = StringField{line, start, pos() - start}
			}
			v, _ := json.Marshal(small.String())
			out.Write(v)
			b, e = take()
		} else {
			for n := 0; b != ',' && b != '}' && !strings.ContainsRune(" \r\n\t", rune(b)); n++ {
				if n > 64 || !strings.ContainsRune("0123456789+-.eEtrufalsn", rune(b)) {
					return nil, nil, invalid
				}
				out.WriteByte(b)
				b, e = r.ReadByte()
				if e != nil {
					return nil, nil, e
				}
			}
			if b != ',' && b != '}' {
				b, e = take()
			}
		}
		if e != nil {
			return nil, nil, e
		}
		if b != ',' && b != '}' {
			return nil, nil, invalid
		}
		if !json.Valid(out.Bytes()) {
			return nil, nil, invalid
		}
		for name := range tags {
			if !strings.EqualFold(name, key) {
				continue
			}
			obj, _ := json.Marshal(map[string]json.RawMessage{name: out.Bytes()})
			if err := json.Unmarshal(obj, schema); err != nil {
				return nil, nil, err
			}
			if name == key || tags["crc"] {
				values[name] = out.Bytes()
			}
			break
		}
		if b == '}' {
			break
		}
	}
	if _, e = take(); e != io.EOF {
		if e != nil {
			return nil, nil, e
		}
		return nil, nil, invalid
	}
	result, e := json.Marshal(values)
	return result, fields, e
}
