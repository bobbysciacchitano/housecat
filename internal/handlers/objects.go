package handlers

import (
	"cmp"
	"encoding/xml"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bobbysciacchitano/housecat/internal/notifications"
	"github.com/bobbysciacchitano/housecat/internal/s3err"
	"github.com/bobbysciacchitano/housecat/internal/storage"
)

// maxUpload is the most that can be sent in one request.
const maxUpload = 5 << 30

// kept are the headers that an object is answered with as it was sent, and the query that replaces each.
var kept = map[string]string{
	"Cache-Control":       "response-cache-control",
	"Content-Disposition": "response-content-disposition",
	"Content-Encoding":    "response-content-encoding",
	"Content-Language":    "response-content-language",
	"Content-Type":        "response-content-type",
	"Expires":             "response-expires",
}

const metaPrefix = "X-Amz-Meta-"

func sortedKeys[V any](m map[string]V) []string { return slices.Sorted(maps.Keys(m)) }

func asS3(err error) *s3err.Error {
	if known, ok := errors.AsType[*s3err.Error](err); ok {
		return known
	}
	return s3err.InternalError
}

// described is an object with what a request's headers say of it, and none of its bytes.
func described(key string, h http.Header) (storage.Object, error) {
	o := storage.Object{Key: key, Headers: map[string]string{}, Metadata: map[string]string{}}
	size := 0
	for name, values := range h {
		value := strings.Join(values, ",")
		if _, ok := kept[name]; ok {
			o.Headers[name] = value
		} else if meta, ok := strings.CutPrefix(name, metaPrefix); ok {
			o.Metadata[strings.ToLower(meta)] = value
			size += len(meta) + len(value)
		}
	}
	if size > 2048 {
		return o, s3err.InvalidArgument.With("Your metadata headers exceed the maximum allowed metadata size.")
	}
	// aws-chunked is how it was sent, and not part of it.
	var encodings []string
	for e := range strings.SplitSeq(o.Headers["Content-Encoding"], ",") {
		if e = strings.TrimSpace(e); e != "" && e != "aws-chunked" {
			encodings = append(encodings, e)
		}
	}
	delete(o.Headers, "Content-Encoding")
	if len(encodings) > 0 {
		o.Headers["Content-Encoding"] = strings.Join(encodings, ",")
	}
	if o.Headers["Content-Type"] == "" {
		o.Headers["Content-Type"] = "binary/octet-stream"
	}
	var err error
	if o.ACL, err = parseACL(h.Get("X-Amz-Acl")); err != nil {
		return o, err
	}
	o.StorageClass = cmp.Or(h.Get("X-Amz-Storage-Class"), "STANDARD")
	if !slices.Contains([]string{"STANDARD", "STANDARD_IA", "GLACIER", "GLACIER_IR"}, o.StorageClass) {
		return o, s3err.InvalidStorageClass
	}
	if header := h.Get("X-Amz-Tagging"); header != "" {
		values, err := url.ParseQuery(header)
		if err != nil {
			return o, s3err.InvalidTag
		}
		var tags []tag
		for _, name := range sortedKeys(values) {
			for _, value := range values[name] {
				tags = append(tags, tag{name, value})
			}
		}
		if o.Tags, err = checkTags(tags, 10); err != nil {
			return o, err
		}
	}
	return o, nil
}

// conditions are a request's, from headers that start with prefix.
func conditions(h http.Header, prefix string) storage.Conditions {
	at := func(name string) time.Time {
		t, err := http.ParseTime(h.Get(prefix + name))
		if err != nil {
			return time.Time{} // As HTTP says, one that can't be read is ignored.
		}
		return t
	}
	return storage.Conditions{
		IfMatch: h.Get(prefix + "If-Match"), IfNoneMatch: h.Get(prefix + "If-None-Match"),
		IfModifiedSince: at("If-Modified-Since"), IfUnmodifiedSince: at("If-Unmodified-Since"),
	}
}

func (s *server) putObject(q *request) error {
	o, err := described(q.key, q.r.Header)
	if err != nil {
		return err
	}
	if _, err := s.Store.Bucket(q.bucket); err != nil {
		return err // before the body is read
	}
	staged, sum, err := s.receive(q)
	if err != nil {
		return err
	}
	o.Blob, o.Size, o.ETag, o.ChecksumName, o.Checksum = staged.Blob, staged.Size, staged.ETag(), sum.name, sum.value
	if o, err = s.Store.Put(q.bucket, o, conditions(q.r.Header, "")); err != nil {
		return err
	}
	s.publish(notifications.CreatedPut, q.bucket, o)
	q.w.Header().Set("ETag", quote(o.ETag))
	sum.answer(q.w.Header())
	return q.empty(http.StatusOK)
}

// receive saves the body, once it is what the headers say it is.
func (s *server) receive(q *request) (storage.Staged, checksum, error) {
	if q.r.ContentLength < 0 {
		return storage.Staged{}, checksum{}, s3err.MissingContentLength
	}
	if q.r.ContentLength > maxUpload {
		return storage.Staged{}, checksum{}, s3err.EntityTooLarge
	}
	sum, err := newChecksum(q.r.Header)
	if err != nil {
		return storage.Staged{}, checksum{}, err
	}
	staged, err := s.Store.Stage(io.TeeReader(q.r.Body, sum))
	if err != nil {
		return storage.Staged{}, checksum{}, err
	}
	err = sum.check(staged.MD5, q.r.Trailer)
	if err == nil && staged.Size != q.r.ContentLength {
		err = s3err.IncompleteBody
	}
	if err != nil {
		s.Store.Discard(staged.Blob)
		return storage.Staged{}, checksum{}, err
	}
	return staged, *sum, nil
}

// getObject is GetObject and HeadObject.
func (s *server) getObject(q *request) error {
	if !q.signed {
		if err := s.checkPublic(q); err != nil {
			return err
		}
		for _, override := range kept {
			if q.query.Has(override) {
				return s3err.InvalidRequest.With("Request specific response headers cannot be used for anonymous GET requests.")
			}
		}
	}
	o, f, err := s.Store.OpenObject(q.bucket, q.key)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	h := q.w.Header()
	h.Set("ETag", quote(o.ETag))
	h.Set("Last-Modified", httpTime(o.LastModified))
	if err := conditions(q.r.Header, "").Read(o); err != nil {
		return err
	}
	status, start, length := http.StatusOK, int64(0), o.Size
	if part := q.query.Get("partNumber"); part != "" {
		if q.r.Header.Get("Range") != "" {
			return s3err.InvalidRequest.With("Cannot specify both Range header and partNumber query parameter.")
		}
		n, err := strconv.Atoi(part)
		parts := o.Parts
		if len(parts) == 0 {
			parts = []int64{o.Size}
		} else {
			h.Set("X-Amz-Mp-Parts-Count", strconv.Itoa(len(parts)))
		}
		if err != nil || n < 1 || n > len(parts) {
			return s3err.InvalidRange
		}
		for _, size := range parts[:n-1] {
			start += size
		}
		status, length = http.StatusPartialContent, parts[n-1]
	} else if rangeApplies(q.r.Header.Get("If-Range"), o) {
		var partial bool
		if start, length, partial, err = parseRange(q.r.Header.Get("Range"), o.Size); err != nil {
			h.Set("Content-Range", "bytes */"+strconv.FormatInt(o.Size, 10))
			return err
		}
		if partial {
			status = http.StatusPartialContent
		}
	}
	for name, override := range kept {
		if value := cmp.Or(q.query.Get(override), o.Headers[name]); value != "" {
			h.Set(name, value)
		}
	}
	for name, value := range o.Metadata {
		h.Set(metaPrefix+name, value)
	}
	if len(o.Tags) > 0 {
		h.Set("X-Amz-Tagging-Count", strconv.Itoa(len(o.Tags)))
	}
	if o.StorageClass != "STANDARD" {
		h.Set("X-Amz-Storage-Class", o.StorageClass)
	}
	// A checksum is of the whole object.
	if o.ChecksumName != "" && status == http.StatusOK && strings.EqualFold(q.r.Header.Get("X-Amz-Checksum-Mode"), "ENABLED") {
		checksum{name: o.ChecksumName, value: o.Checksum}.answer(h)
	}
	h.Set("Accept-Ranges", "bytes")
	h.Set("Content-Length", strconv.FormatInt(length, 10))
	if status == http.StatusPartialContent && length > 0 {
		h.Set("Content-Range", "bytes "+strconv.FormatInt(start, 10)+"-"+strconv.FormatInt(start+length-1, 10)+"/"+strconv.FormatInt(o.Size, 10))
	}
	q.w.WriteHeader(status)
	if q.r.Method == http.MethodHead {
		return nil
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return err
	}
	if _, err := io.CopyN(q.w, f, length); err != nil && q.r.Context().Err() == nil {
		return err
	}
	return nil
}

// checkPublic is whether anybody can read an object. One that isn't there is only said to be if anybody could have read it.
func (s *server) checkPublic(q *request) error {
	b, err := s.Store.Bucket(q.bucket)
	if err != nil {
		return err
	}
	o, err := s.Store.Object(q.bucket, q.key)
	if cmp.Or(o.ACL, b.ACL) != "public-read" {
		return s3err.AccessDenied
	}
	return err
}

func rangeApplies(ifRange string, o storage.Object) bool {
	if ifRange == "" {
		return true
	}
	if at, err := http.ParseTime(ifRange); err == nil {
		return o.LastModified.Truncate(time.Second).Equal(at)
	}
	return ifRange == quote(o.ETag)
}

// parseRange is which bytes a Range header asks for. As S3 does, it answers with everything if the header can't be read, or has several.
func parseRange(header string, size int64) (start, length int64, partial bool, err error) {
	spec, ok := strings.CutPrefix(header, "bytes=")
	first, last, dash := strings.Cut(strings.TrimSpace(spec), "-")
	if !ok || !dash || strings.Contains(spec, ",") {
		return 0, size, false, nil
	}
	if first == "" {
		n, err := strconv.ParseInt(last, 10, 64)
		if err != nil || n < 0 {
			return 0, size, false, nil
		}
		if n == 0 || size == 0 {
			return 0, 0, false, s3err.InvalidRange
		}
		n = min(n, size)
		return size - n, n, true, nil
	}
	from, err := strconv.ParseInt(first, 10, 64)
	if err != nil || from < 0 {
		return 0, size, false, nil
	}
	to := size - 1
	if last != "" {
		n, err := strconv.ParseInt(last, 10, 64)
		if err != nil || n < from {
			return 0, size, false, nil
		}
		to = min(to, n)
	}
	if from >= size {
		return 0, 0, false, s3err.InvalidRange
	}
	return from, to - from + 1, true, nil
}

func (s *server) deleteObject(q *request) error {
	o, existed, err := s.Store.Delete(q.bucket, q.key, conditions(q.r.Header, ""))
	if err != nil {
		return err
	}
	if existed {
		s.publish(notifications.Deleted, q.bucket, o)
	}
	return q.empty(http.StatusNoContent)
}

// copySource is where x-amz-copy-source says.
func (q *request) copySource() (bucket, key string, err error) {
	path, version, _ := strings.Cut(q.r.Header.Get("X-Amz-Copy-Source"), "?versionId=")
	if version != "" && version != "null" {
		return "", "", s3err.NotImplemented.With("Versioning isn't emulated.")
	}
	path, err = url.PathUnescape(path)
	bucket, key, _ = strings.Cut(strings.TrimPrefix(path, "/"), "/")
	if err != nil || bucket == "" || key == "" {
		return "", "", s3err.InvalidArgument.With("Copy Source must mention the source bucket and key: sourcebucket/sourcekey.")
	}
	return bucket, key, nil
}

// openSource is an object to copy, if the conditions on it hold.
func (s *server) openSource(q *request) (string, storage.Object, io.ReadSeekCloser, error) {
	bucket, key, err := q.copySource()
	if err != nil {
		return "", storage.Object{}, nil, err
	}
	o, f, err := s.Store.OpenObject(bucket, key)
	if err != nil {
		return "", storage.Object{}, nil, err
	}
	err = conditions(q.r.Header, "X-Amz-Copy-Source-").Read(o)
	if errors.Is(err, s3err.NotModified) {
		err = s3err.PreconditionFailed
	}
	if err != nil {
		_ = f.Close()
		return "", storage.Object{}, nil, err
	}
	return bucket, o, f, nil
}

type copied struct {
	XMLName      xml.Name `xml:"CopyObjectResult"`
	XMLNS        string   `xml:"xmlns,attr"`
	LastModified string
	ETag         string
}

func (s *server) copyObject(q *request) error {
	if strings.EqualFold(q.r.Header.Get("X-Tigris-Rename"), "true") {
		bucket, key, err := q.copySource()
		if err != nil {
			return err
		}
		if bucket != q.bucket {
			return s3err.InvalidRequest.With("An object can only be renamed in its own bucket.")
		}
		o, err := s.rename(q, key, "X-Amz-Copy-Source-")
		if err != nil {
			return err
		}
		return q.xml(http.StatusOK, copied{XMLNS: namespace, LastModified: o.LastModified.Format(timeFormat), ETag: quote(o.ETag)})
	}
	o, err := described(q.key, q.r.Header)
	if err != nil {
		return err
	}
	bucket, source, f, err := s.openSource(q)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	directive := func(name string) (replace bool, err error) {
		switch q.r.Header.Get(name) {
		case "", "COPY":
			return false, nil
		case "REPLACE":
			return true, nil
		}
		return false, s3err.InvalidArgument.With(name + " must be COPY or REPLACE.")
	}
	replace, err := directive("X-Amz-Metadata-Directive")
	if err != nil {
		return err
	}
	if !replace {
		o.Headers, o.Metadata = source.Headers, source.Metadata
		if bucket == q.bucket && source.Key == q.key && q.r.Header.Get("X-Amz-Storage-Class") == "" {
			return s3err.InvalidRequest.With("This copy request is illegal because it is trying to copy an object to itself without changing the object's metadata or storage class.")
		}
	}
	if replace, err = directive("X-Amz-Tagging-Directive"); err != nil {
		return err
	} else if !replace {
		o.Tags = source.Tags
	}
	staged, err := s.Store.Stage(f)
	if err != nil {
		return err
	}
	o.Blob, o.Size, o.ETag, o.ChecksumName, o.Checksum = staged.Blob, staged.Size, staged.ETag(), source.ChecksumName, source.Checksum
	if o, err = s.Store.Put(q.bucket, o, conditions(q.r.Header, "")); err != nil {
		return err
	}
	s.publish(notifications.CreatedCopy, q.bucket, o)
	return q.xml(http.StatusOK, copied{XMLNS: namespace, LastModified: o.LastModified.Format(timeFormat), ETag: quote(o.ETag)})
}

// renameObject is RenameObject. The other way to rename is CopyObject with X-Tigris-Rename.
func (s *server) renameObject(q *request) error {
	from, err := url.PathUnescape(q.r.Header.Get("X-Amz-Rename-Source"))
	if err != nil || from == "" {
		return s3err.InvalidArgument.With("x-amz-rename-source must be the key to rename.")
	}
	if _, err := s.rename(q, from, "X-Amz-Rename-Source-"); err != nil {
		return err
	}
	return q.empty(http.StatusOK)
}

func (s *server) rename(q *request, from, sourcePrefix string) (storage.Object, error) {
	o, err := s.Store.Rename(q.bucket, from, q.key, conditions(q.r.Header, sourcePrefix), conditions(q.r.Header, ""))
	if err == nil {
		s.publish(notifications.Renamed, q.bucket, o)
	}
	return o, err
}
