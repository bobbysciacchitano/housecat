package handlers

import (
	"encoding/base64"
	"encoding/json"
	"encoding/xml"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/bobbysciacchitano/housecat/internal/notifications"
	"github.com/bobbysciacchitano/housecat/internal/s3err"
	"github.com/bobbysciacchitano/housecat/internal/sigv4"
	"github.com/bobbysciacchitano/housecat/internal/storage"
)

func isForm(r *http.Request) bool {
	kind, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	return err == nil && kind == "multipart/form-data"
}

// postObject is an upload from a browser's form, whose policy says what can be uploaded and until when.
func (s *server) postObject(q *request) error {
	reader, err := q.r.MultipartReader()
	if err != nil {
		return s3err.MalformedPOST
	}
	fields, file, err := readFields(reader)
	if err != nil {
		return err
	}
	q.key = strings.ReplaceAll(fields["key"], "${filename}", path.Base(strings.ReplaceAll(file.FileName(), `\`, "/")))
	if q.key == "" {
		return s3err.InvalidArgument.With("Bucket POST must contain a field named 'key'. If it is specified, please check the order of the fields.")
	}
	if len(q.key) > 1024 {
		return s3err.KeyTooLong
	}
	if fields["policy"] == "" {
		return s3err.AccessDenied.With("The form needs a policy and its signature.")
	}
	if err := s.Verifier.VerifyPolicy(func(name string) string { return fields[name] }); err != nil {
		return err
	}
	allowed, err := parsePolicy(fields["policy"])
	if err != nil {
		return err
	}
	// The key is checked as it is with the file's name in it.
	fields["key"], fields["bucket"] = q.key, q.bucket
	if err := allowed.check(fields); err != nil {
		return err
	}
	h := http.Header{}
	for name, value := range fields {
		switch name {
		case "acl":
			name = "x-amz-acl"
		case "tagging":
			var t tagging
			if xml.Unmarshal([]byte(value), &t) != nil {
				return s3err.MalformedXML
			}
			values := url.Values{}
			for _, one := range t.Tags {
				values.Add(one.Key, one.Value)
			}
			name, value = "x-amz-tagging", values.Encode()
		}
		h.Set(name, value)
	}
	o, err := described(q.key, h)
	if err != nil {
		return err
	}
	sum, err := newChecksum(h)
	if err != nil {
		return err
	}
	if _, err := s.Store.Bucket(q.bucket); err != nil {
		return err
	}
	// One more byte than is allowed is enough to know that it is too large.
	staged, err := s.Store.Stage(io.TeeReader(io.LimitReader(file, allowed.most+1), sum))
	if err != nil {
		return err
	}
	switch {
	case staged.Size > allowed.most:
		err = s3err.EntityTooLarge
	case staged.Size < allowed.least:
		err = s3err.EntityTooSmall
	default:
		err = sum.check(staged.MD5, nil)
	}
	if err != nil {
		s.Store.Discard(staged.Blob)
		return err
	}
	o.Blob, o.Size, o.ETag, o.ChecksumName, o.Checksum = staged.Blob, staged.Size, staged.ETag(), sum.name, sum.value
	if o, err = s.Store.Put(q.bucket, o, storage.Conditions{}); err != nil {
		return err
	}
	s.publish(notifications.CreatedPut, q.bucket, o)
	return q.posted(fields, o)
}

// readFields reads up to the file, which has to come last.
func readFields(reader *multipart.Reader) (map[string]string, *multipart.Part, error) {
	const most = 1 << 20
	fields, size := map[string]string{}, 0
	for {
		part, err := reader.NextPart()
		if errors.Is(err, io.EOF) {
			return nil, nil, s3err.InvalidArgument.With("POST requires exactly one file upload per request.")
		}
		if err != nil {
			return nil, nil, s3err.MalformedPOST
		}
		name := strings.ToLower(part.FormName())
		if name == "file" {
			return fields, part, nil
		}
		value, err := io.ReadAll(io.LimitReader(part, most+1))
		if err != nil {
			return nil, nil, s3err.MalformedPOST
		}
		if size += len(name) + len(value); size > most {
			return nil, nil, s3err.InvalidRequest.With("Your POST request fields preceding the upload file were too large.")
		}
		fields[name] = string(value)
	}
}

func (q *request) posted(fields map[string]string, o storage.Object) error {
	etag, h := quote(o.ETag), q.w.Header()
	h.Set("ETag", etag)
	if to, err := url.Parse(fields["success_action_redirect"]); err == nil && (to.Scheme == "http" || to.Scheme == "https") {
		query := to.Query()
		query.Set("bucket", q.bucket)
		query.Set("key", o.Key)
		query.Set("etag", etag)
		to.RawQuery = query.Encode()
		h.Set("Location", to.String())
		return q.empty(http.StatusSeeOther)
	}
	location := strings.TrimSuffix(q.address(), "/") + "/" + sigv4.Escape(o.Key)
	h.Set("Location", location)
	switch fields["success_action_status"] {
	case "200":
		return q.empty(http.StatusOK)
	case "201":
		return q.xml(http.StatusCreated, struct {
			XMLName                     xml.Name `xml:"PostResponse"`
			Location, Bucket, Key, ETag string
		}{Location: location, Bucket: q.bucket, Key: o.Key, ETag: etag})
	}
	return q.empty(http.StatusNoContent)
}

// policy is what a form can upload.
type policy struct {
	equal       map[string][]string // by field, every value that it has to be
	starts      map[string][]string
	least, most int64
}

func parsePolicy(encoded string) (policy, error) {
	invalid := func(why string) (policy, error) {
		return policy{}, s3err.InvalidArgument.With("Invalid Policy: " + why)
	}
	text, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil {
		return invalid("it isn't base64.")
	}
	var sent struct {
		Expiration string            `json:"expiration"`
		Conditions []json.RawMessage `json:"conditions"`
	}
	if json.Unmarshal(text, &sent) != nil {
		return invalid("it isn't JSON.")
	}
	expires, err := time.Parse(time.RFC3339, sent.Expiration)
	if err != nil {
		return invalid("its expiration can't be read.")
	}
	if time.Now().After(expires) {
		return policy{}, s3err.AccessDenied.With("Invalid according to Policy: Policy expired.")
	}
	p := policy{equal: map[string][]string{}, starts: map[string][]string{}, most: maxUpload}
	for _, raw := range sent.Conditions {
		var exact map[string]string
		if json.Unmarshal(raw, &exact) == nil {
			for name, value := range exact {
				name = strings.ToLower(name)
				p.equal[name] = append(p.equal[name], value)
			}
			continue
		}
		var list []any
		if json.Unmarshal(raw, &list) != nil || len(list) != 3 {
			return invalid("a condition can't be read.")
		}
		op, _ := list[0].(string)
		if op = strings.ToLower(op); op == "content-length-range" {
			least, ok1 := number(list[1])
			most, ok2 := number(list[2])
			if !ok1 || !ok2 {
				return invalid("content-length-range needs two whole numbers.")
			}
			p.least, p.most = max(p.least, least), min(p.most, most)
			continue
		}
		name, ok1 := list[1].(string)
		value, ok2 := list[2].(string)
		name, dollar := strings.CutPrefix(strings.ToLower(name), "$")
		switch {
		case !ok1 || !ok2 || !dollar:
			return invalid("a condition can't be read.")
		case op == "eq":
			p.equal[name] = append(p.equal[name], value)
		case op == "starts-with":
			p.starts[name] = append(p.starts[name], value)
		default:
			return invalid("a condition must be eq, starts-with or content-length-range.")
		}
	}
	return p, nil
}

// number is a whole one, as JSON's or in a string.
func number(v any) (int64, bool) {
	switch v := v.(type) {
	case float64:
		return int64(v), v >= 0 && v == float64(int64(v))
	case string:
		n, err := strconv.ParseInt(v, 10, 64)
		return n, err == nil && n >= 0
	}
	return 0, false
}

// check is that every condition holds, and that there is one for every field.
func (p policy) check(fields map[string]string) error {
	failed := func(what string) error {
		return s3err.AccessDenied.With("Invalid according to Policy: " + what)
	}
	for name, values := range p.equal {
		for _, want := range values {
			if fields[name] != want {
				return failed(`Policy Condition failed: ["eq", "$` + name + `", "` + want + `"]`)
			}
		}
	}
	for name, values := range p.starts {
		for _, want := range values {
			if !strings.HasPrefix(fields[name], want) {
				return failed(`Policy Condition failed: ["starts-with", "$` + name + `", "` + want + `"]`)
			}
		}
	}
	for name := range fields {
		if name == "policy" || name == "x-amz-signature" || strings.HasPrefix(name, "x-ignore-") {
			continue
		}
		if p.equal[name] == nil && p.starts[name] == nil {
			return failed("Extra input fields: " + name)
		}
	}
	return nil
}
