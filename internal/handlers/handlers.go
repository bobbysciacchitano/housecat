// Package handlers is the S3 API, as Tigris has it.
package handlers

import (
	"cmp"
	"crypto/rand"
	"encoding/xml"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/bobbysciacchitano/housecat/internal/notifications"
	"github.com/bobbysciacchitano/housecat/internal/s3err"
	"github.com/bobbysciacchitano/housecat/internal/sigv4"
	"github.com/bobbysciacchitano/housecat/internal/storage"
)

// Config is what the API needs.
type Config struct {
	Store    *storage.Store
	Verifier sigv4.Verifier
	// Publish is told of each change to an object.
	Publish func(notifications.Event)
	// Deliveries are the webhooks that were sent.
	Deliveries *notifications.Dispatcher
	// Strict refuses a presigned URL that has the bucket in its path.
	Strict bool
	// Domains are the hosts that a bucket's name can come before.
	Domains []string
	// CORSAllowOrigins apply to a bucket with no CORS configuration.
	CORSAllowOrigins []string
}

type server struct {
	Config
	defaultCORS []storage.CORSRule
}

// New is the API.
func New(cfg Config) http.Handler {
	s := &server{Config: cfg}
	// The longest first, so that a.b.localhost goes to b.localhost if both that and localhost are domains.
	s.Domains = slices.Clone(cfg.Domains)
	slices.SortFunc(s.Domains, func(a, b string) int { return cmp.Compare(len(b), len(a)) })
	if len(cfg.CORSAllowOrigins) > 0 {
		s.defaultCORS = []storage.CORSRule{{
			AllowedOrigins: cfg.CORSAllowOrigins,
			AllowedMethods: []string{"GET", "HEAD", "PUT", "POST", "DELETE"},
			AllowedHeaders: []string{"*"},
			ExposeHeaders:  []string{"*"},
			MaxAgeSeconds:  3600,
		}}
	}
	return s
}

// request is one call, with what every handler needs of it.
type request struct {
	w           *recorder
	r           *http.Request
	query       url.Values
	bucket, key string
	inHost      bool // the bucket is in the host, and not the path
	signed      bool
}

// recorder remembers the status, for the log and for whether an error can still be sent.
type recorder struct {
	http.ResponseWriter
	status int
}

func (w *recorder) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
	w.ResponseWriter.WriteHeader(status)
}

func (w *recorder) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.ResponseWriter.Write(b)
}

func (w *recorder) Unwrap() http.ResponseWriter { return w.ResponseWriter }

func (s *server) ServeHTTP(writer http.ResponseWriter, r *http.Request) {
	start := time.Now()
	w := &recorder{ResponseWriter: writer}
	id := rand.Text()
	w.Header().Set("X-Amz-Request-Id", id)
	w.Header().Set("Server", "Tigris OS")
	q := &request{w: w, r: r, query: r.URL.Query()}
	q.bucket, q.key, q.inHost = s.locate(r)
	defer func() {
		if cause := recover(); cause != nil {
			if cause == http.ErrAbortHandler {
				panic(cause)
			}
			slog.Error("panic", "cause", cause, "request", id, "stack", string(debug.Stack()))
			s.fail(q, id, s3err.InternalError)
		}
		if r.URL.Path != "/health" || w.status != http.StatusNoContent {
			// Without the query, which has a presigned URL's signature.
			slog.Info("request", "method", r.Method, "host", r.Host, "path", r.URL.Path, "status", w.status, "duration", time.Since(start), "request", id)
		}
	}()
	if err := s.handle(q); err != nil {
		s.fail(q, id, err)
	}
}

// locate is the bucket and key, from the host if it has the bucket, or else the path.
func (s *server) locate(r *http.Request) (bucket, key string, inHost bool) {
	path := strings.TrimPrefix(r.URL.Path, "/")
	host := r.Host
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	host = strings.ToLower(host)
	if !slices.Contains(s.Domains, host) {
		for _, domain := range s.Domains {
			if name, found := strings.CutSuffix(host, "."+domain); found {
				return name, path, true
			}
		}
	}
	bucket, key, _ = strings.Cut(path, "/")
	return bucket, key, false
}

func (s *server) fail(q *request, id string, err error) {
	if q.w.status != 0 {
		// Part of an answer is out, so cut the connection rather than have it look whole.
		slog.Error("stopped part of the way", "error", err, "request", id)
		panic(http.ErrAbortHandler)
	}
	known, ok := errors.AsType[*s3err.Error](err)
	switch {
	case ok:
	case errors.Is(err, io.ErrUnexpectedEOF):
		known = s3err.IncompleteBody
	default:
		slog.Error("failed", "error", err, "request", id)
		known = s3err.InternalError
	}
	for _, name := range []string{"Content-Length", "Content-Type", "Content-Range", "Content-Encoding", "Content-Disposition"} {
		q.w.Header().Del(name)
	}
	if known.Status == http.StatusNotModified {
		q.w.WriteHeader(known.Status)
		return
	}
	resource := "/" + q.bucket
	if q.key != "" {
		resource += "/" + q.key
	}
	_ = q.xml(known.Status, struct {
		XMLName   xml.Name `xml:"Error"`
		Code      string
		Message   string
		Resource  string
		RequestID string `xml:"RequestId"`
	}{Code: known.Code, Message: known.Message, Resource: resource, RequestID: id})
}

func (q *request) xml(status int, v any) error {
	body, err := xml.Marshal(v)
	if err != nil {
		return err
	}
	q.w.Header().Set("Content-Type", "application/xml")
	q.w.WriteHeader(status)
	if q.r.Method == http.MethodHead {
		return nil
	}
	_, _ = q.w.Write(append([]byte(xml.Header), body...)) // It only fails if the client has gone.
	return nil
}

// readXML reads a small body into v.
func (q *request) readXML(v any) error {
	body, err := io.ReadAll(http.MaxBytesReader(q.w, q.r.Body, 4<<20))
	if err != nil {
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
			return s3err.MalformedXML
		}
		return err
	}
	if xml.Unmarshal(body, v) != nil {
		return s3err.MalformedXML
	}
	return nil
}

func (q *request) empty(status int) error {
	q.w.WriteHeader(status)
	return nil
}

func (s *server) publish(name, bucket string, o storage.Object) {
	s.Publish(notifications.Event{
		EventName: name, Bucket: bucket,
		Object:      notifications.Object{Key: o.Key, Size: o.Size, ETag: o.ETag},
		ContentType: o.Headers["Content-Type"], LastModified: o.LastModified,
	})
}

// subresources are the queries that make a call something else, by whether they are here. Those that aren't are a 501, as doing what the
// call would be without them could replace or delete an object.
var subresources = map[string]bool{
	"acl": true, "cors": true, "delete": true, "location": true, "renameObject": true, "tagging": true, "uploadId": true, "uploads": true, "versioning": true,

	"abac": false, "accelerate": false, "analytics": false, "annotation": false, "attributes": false, "encryption": false, "intelligent-tiering": false,
	"inventory": false, "legal-hold": false, "lifecycle": false, "logging": false, "metadataConfiguration": false, "metadataTable": false,
	"metrics": false, "notification": false, "object-lock": false, "ownershipControls": false, "policy": false, "policyStatus": false,
	"publicAccessBlock": false, "replication": false, "requestPayment": false, "restore": false, "retention": false, "select": false,
	"session": false, "torrent": false, "versions": false, "website": false,
}

// unsupportedHeaders ask for something that would be wrong to leave out silently.
var unsupportedHeaders = []string{
	"X-Tigris-Enable-Snapshot", "X-Tigris-Snapshot", "X-Tigris-Snapshot-Version", "X-Tigris-Fork-Source-Bucket",
	"X-Tigris-Fork-Source-Bucket-Snapshot", "X-Tigris-Query", "X-Amz-Object-Lock-Mode", "X-Amz-Object-Lock-Retain-Until-Date",
	"X-Amz-Object-Lock-Legal-Hold", "X-Amz-Write-Offset-Bytes",
}

func (s *server) handle(q *request) error {
	method := q.r.Method
	if q.bucket == "health" && q.key == "" && (method == http.MethodGet || method == http.MethodHead) {
		return q.empty(http.StatusNoContent)
	}
	if q.bucket == managementPath && !q.inHost {
		return s.manage(q)
	}
	if done, err := s.cors(q); done || err != nil {
		return err
	}
	if method == http.MethodPost && q.bucket != "" && q.key == "" && isForm(q.r) {
		return s.postObject(q) // Its signature is in the form.
	}
	var err error
	if q.signed, err = s.Verifier.Verify(q.r); err != nil {
		return err
	}
	if s.Strict && !q.inHost && q.query.Has("X-Amz-Signature") {
		return s3err.AccessDenied.With("housecat is in strict mode, where a presigned URL must have the bucket in its host, as in " +
			"http://<bucket>.localhost, and not its path. Turn off path-style in the client that signs it.")
	}
	sub := ""
	for name := range q.query {
		supported, known := subresources[name]
		if known && !supported {
			return s3err.NotImplemented.With("?" + name + " isn't emulated.")
		}
		if known {
			sub = name
		}
	}
	if !q.signed && (q.key == "" || sub != "" || (method != http.MethodGet && method != http.MethodHead)) {
		return s3err.AccessDenied
	}
	for _, name := range unsupportedHeaders {
		if value := q.r.Header.Get(name); value != "" && !strings.EqualFold(value, "false") {
			return s3err.NotImplemented.With(name + " isn't emulated.")
		}
	}
	if v := q.query.Get("versionId"); v != "" && v != "null" {
		return s3err.NotImplemented.With("Versioning isn't emulated.")
	}
	switch {
	case q.bucket == "" && method == http.MethodGet:
		return s.listBuckets(q)
	case q.bucket == "":
		return s3err.MethodNotAllowed
	case q.key == "":
		return s.bucketCall(q, method+" "+sub)
	case len(q.key) > 1024:
		return s3err.KeyTooLong
	}
	return s.objectCall(q, method+" "+sub)
}

func (s *server) bucketCall(q *request, call string) error {
	switch call {
	case "GET ":
		return s.listObjects(q)
	case "HEAD ":
		if _, err := s.Store.Bucket(q.bucket); err != nil {
			return err
		}
		q.w.Header().Set("X-Tigris-Enable-Snapshot", "false")
		return q.empty(http.StatusOK)
	case "PUT ":
		return s.createBucket(q)
	case "DELETE ":
		if err := s.Store.DeleteBucket(q.bucket); err != nil {
			return err
		}
		return q.empty(http.StatusNoContent)
	case "POST delete":
		return s.deleteObjects(q)
	case "GET uploads":
		return s.listUploads(q)
	case "GET location":
		return s.bucketLocation(q)
	case "GET versioning":
		return s.bucketVersioning(q)
	case "PUT versioning":
		return s3err.NotImplemented.With("Versioning isn't emulated.")
	case "GET cors":
		return s.getCORS(q)
	case "PUT cors":
		return s.putCORS(q)
	case "DELETE cors":
		return s.updateBucket(q, http.StatusNoContent, func(b *storage.Bucket) { b.CORS = nil })
	case "GET tagging":
		return s.getBucketTags(q)
	case "PUT tagging":
		tags, err := q.readTags(50)
		if err != nil {
			return err
		}
		return s.updateBucket(q, http.StatusNoContent, func(b *storage.Bucket) { b.Tags = tags })
	case "DELETE tagging":
		return s.updateBucket(q, http.StatusNoContent, func(b *storage.Bucket) { b.Tags = nil })
	case "GET acl":
		b, err := s.Store.Bucket(q.bucket)
		if err != nil {
			return err
		}
		return s.answerACL(q, b.ACL)
	case "PUT acl":
		acl, err := q.requiredACL()
		if err != nil {
			return err
		}
		return s.updateBucket(q, http.StatusOK, func(b *storage.Bucket) { b.ACL = acl })
	}
	return s3err.MethodNotAllowed
}

func (s *server) objectCall(q *request, call string) error {
	switch call {
	case "GET ", "HEAD ":
		return s.getObject(q)
	case "PUT ":
		if q.r.Header.Get("X-Amz-Copy-Source") != "" {
			return s.copyObject(q)
		}
		return s.putObject(q)
	case "DELETE ":
		return s.deleteObject(q)
	case "PUT renameObject":
		return s.renameObject(q)
	case "POST uploads":
		return s.createUpload(q)
	case "PUT uploadId":
		return s.uploadPart(q)
	case "GET uploadId":
		return s.listParts(q)
	case "POST uploadId":
		return s.completeUpload(q)
	case "DELETE uploadId":
		if err := s.Store.AbortUpload(q.bucket, q.key, q.query.Get("uploadId")); err != nil {
			return err
		}
		return q.empty(http.StatusNoContent)
	case "GET tagging":
		o, err := s.Store.Object(q.bucket, q.key)
		if err != nil {
			return err
		}
		return q.xml(http.StatusOK, tagsXML(o.Tags))
	case "PUT tagging":
		tags, err := q.readTags(10)
		if err != nil {
			return err
		}
		return s.updateObject(q, http.StatusOK, func(o *storage.Object) { o.Tags = tags })
	case "DELETE tagging":
		return s.updateObject(q, http.StatusNoContent, func(o *storage.Object) { o.Tags = nil })
	case "GET acl":
		b, err := s.Store.Bucket(q.bucket)
		if err != nil {
			return err
		}
		o, err := s.Store.Object(q.bucket, q.key)
		if err != nil {
			return err
		}
		return s.answerACL(q, cmp.Or(o.ACL, b.ACL))
	case "PUT acl":
		acl, err := q.requiredACL()
		if err != nil {
			return err
		}
		return s.updateObject(q, http.StatusOK, func(o *storage.Object) { o.ACL = acl })
	}
	return s3err.MethodNotAllowed
}

func (s *server) updateBucket(q *request, status int, change func(*storage.Bucket)) error {
	if err := s.Store.UpdateBucket(q.bucket, change); err != nil {
		return err
	}
	return q.empty(status)
}

func (s *server) updateObject(q *request, status int, change func(*storage.Object)) error {
	if err := s.Store.UpdateObject(q.bucket, q.key, change); err != nil {
		return err
	}
	return q.empty(status)
}
