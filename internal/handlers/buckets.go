package handlers

import (
	"encoding/base64"
	"encoding/xml"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/bobbysciacchitano/housecat/internal/notifications"
	"github.com/bobbysciacchitano/housecat/internal/s3err"
	"github.com/bobbysciacchitano/housecat/internal/sigv4"
	"github.com/bobbysciacchitano/housecat/internal/storage"
)

const (
	namespace  = "http://s3.amazonaws.com/doc/2006-03-01/"
	timeFormat = "2006-01-02T15:04:05.000Z"
	region     = "auto"
)

type owner struct{ ID, DisplayName string }

func (s *server) owner() owner { return owner{s.Verifier.AccessKeyID, s.Verifier.AccessKeyID} }

func (s *server) listBuckets(q *request) error {
	type entry struct{ Name, CreationDate string }
	answer := struct {
		XMLName xml.Name `xml:"ListAllMyBucketsResult"`
		XMLNS   string   `xml:"xmlns,attr"`
		Owner   owner
		Buckets []entry `xml:"Buckets>Bucket"`
	}{XMLNS: namespace, Owner: s.owner()}
	for _, b := range s.Store.Buckets() {
		answer.Buckets = append(answer.Buckets, entry{b.Name, b.Created.Format(timeFormat)})
	}
	return q.xml(http.StatusOK, answer)
}

func (s *server) createBucket(q *request) error {
	acl, err := parseACL(q.r.Header.Get("X-Amz-Acl"))
	if err != nil {
		return err
	}
	// It can have a location, which makes no difference here.
	if _, err := io.Copy(io.Discard, http.MaxBytesReader(q.w, q.r.Body, 64<<10)); err != nil {
		return err
	}
	if err := s.Store.CreateBucket(q.bucket, acl); err != nil {
		return err
	}
	q.w.Header().Set("Location", "/"+q.bucket)
	return q.empty(http.StatusOK)
}

func (s *server) bucketLocation(q *request) error {
	if _, err := s.Store.Bucket(q.bucket); err != nil {
		return err
	}
	return q.xml(http.StatusOK, struct {
		XMLName xml.Name `xml:"LocationConstraint"`
		XMLNS   string   `xml:"xmlns,attr"`
		Region  string   `xml:",chardata"`
	}{XMLNS: namespace, Region: region})
}

func (s *server) bucketVersioning(q *request) error {
	if _, err := s.Store.Bucket(q.bucket); err != nil {
		return err
	}
	return q.xml(http.StatusOK, struct { // With no status, it has never been enabled.
		XMLName xml.Name `xml:"VersioningConfiguration"`
		XMLNS   string   `xml:"xmlns,attr"`
	}{XMLNS: namespace})
}

// ACLs. Tigris only has canned ones, private and public-read.

func parseACL(value string) (string, error) {
	switch value {
	case "", "private", "public-read":
		return value, nil
	}
	return "", s3err.InvalidArgument.With("The ACL must be private or public-read.")
}

func (q *request) requiredACL() (string, error) {
	value := q.r.Header.Get("X-Amz-Acl")
	if value == "" {
		return "", s3err.NotImplemented.With("Only a canned ACL, in x-amz-acl, is supported.")
	}
	return parseACL(value)
}

func (s *server) answerACL(q *request, acl string) error {
	type grantee struct {
		XSI         string `xml:"xmlns:xsi,attr"`
		Type        string `xml:"xsi:type,attr"`
		ID          string `xml:",omitempty"`
		DisplayName string `xml:",omitempty"`
		URI         string `xml:",omitempty"`
	}
	type grant struct {
		Grantee    grantee
		Permission string
	}
	const xsi = "http://www.w3.org/2001/XMLSchema-instance"
	o := s.owner()
	grants := []grant{{grantee{XSI: xsi, Type: "CanonicalUser", ID: o.ID, DisplayName: o.DisplayName}, "FULL_CONTROL"}}
	if acl == "public-read" {
		grants = append(grants, grant{grantee{XSI: xsi, Type: "Group", URI: "http://acs.amazonaws.com/groups/global/AllUsers"}, "READ"})
	}
	return q.xml(http.StatusOK, struct {
		XMLName xml.Name `xml:"AccessControlPolicy"`
		XMLNS   string   `xml:"xmlns,attr"`
		Owner   owner
		Grants  []grant `xml:"AccessControlList>Grant"`
	}{XMLNS: namespace, Owner: o, Grants: grants})
}

// Listing.

type listedObject struct {
	Key, LastModified, ETag string
	Size                    int64
	StorageClass            string
	Owner                   *owner `xml:",omitempty"`
}

type commonPrefix struct{ Prefix string }

// limit is how many to list, of at most 1,000.
func (q *request) limit(name string) (int, error) {
	value := q.query.Get(name)
	if value == "" {
		return 1000, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 0 {
		return 0, s3err.InvalidArgument.With(name + " must be a whole number, of 0 or more.")
	}
	return min(n, 1000), nil
}

// encoder is how to write keys, as a key can have characters that XML can't.
func (q *request) encoder() (func(string) string, error) {
	switch q.query.Get("encoding-type") {
	case "":
		return func(s string) string { return s }, nil
	case "url":
		return sigv4.Escape, nil
	}
	return nil, s3err.InvalidArgument.With("encoding-type must be url.")
}

// listObjects is ListObjectsV2 with list-type=2, and ListObjects without.
func (s *server) listObjects(q *request) error {
	limit, err := q.limit("max-keys")
	if err != nil {
		return err
	}
	encode, err := q.encoder()
	if err != nil {
		return err
	}
	v2 := q.query.Get("list-type") == "2"
	prefix, delimiter, after := q.query.Get("prefix"), q.query.Get("delimiter"), q.query.Get("marker")
	token := q.query.Get("continuation-token")
	if v2 {
		after = q.query.Get("start-after")
		if token != "" {
			decoded, err := base64.RawURLEncoding.DecodeString(token)
			if err != nil {
				return s3err.InvalidArgument.With("The continuation token provided is incorrect.")
			}
			after = string(decoded)
		}
	}
	page, err := s.Store.List(q.bucket, prefix, delimiter, after, limit)
	if err != nil {
		return err
	}
	answer := struct {
		XMLName               xml.Name `xml:"ListBucketResult"`
		XMLNS                 string   `xml:"xmlns,attr"`
		Name                  string
		Prefix                string
		Marker                *string `xml:",omitempty"`
		NextMarker            string  `xml:",omitempty"`
		StartAfter            string  `xml:",omitempty"`
		ContinuationToken     string  `xml:",omitempty"`
		NextContinuationToken string  `xml:",omitempty"`
		KeyCount              *int    `xml:",omitempty"`
		MaxKeys               int
		Delimiter             string `xml:",omitempty"`
		EncodingType          string `xml:",omitempty"`
		IsTruncated           bool
		Contents              []listedObject
		CommonPrefixes        []commonPrefix
	}{
		XMLNS: namespace, Name: q.bucket, Prefix: encode(prefix), MaxKeys: limit, Delimiter: encode(delimiter),
		EncodingType: q.query.Get("encoding-type"), IsTruncated: page.Next != "",
	}
	var who *owner
	if !v2 || q.query.Get("fetch-owner") == "true" {
		o := s.owner()
		who = &o
	}
	for _, o := range page.Objects {
		answer.Contents = append(answer.Contents, listedObject{encode(o.Key), o.LastModified.Format(timeFormat), quote(o.ETag), o.Size, o.StorageClass, who})
	}
	for _, p := range page.Prefixes {
		answer.CommonPrefixes = append(answer.CommonPrefixes, commonPrefix{encode(p)})
	}
	if v2 {
		count := len(page.Objects) + len(page.Prefixes)
		answer.KeyCount, answer.StartAfter, answer.ContinuationToken = &count, encode(q.query.Get("start-after")), token
		answer.NextContinuationToken = base64.RawURLEncoding.EncodeToString([]byte(page.Next))
	} else {
		marker := encode(after)
		answer.Marker = &marker
		if delimiter != "" { // Without one, S3 leaves it to the client to use the last key.
			answer.NextMarker = encode(page.Next)
		}
	}
	return q.xml(http.StatusOK, answer)
}

// deleteObjects deletes up to 1,000 at once, and answers for each.
func (s *server) deleteObjects(q *request) error {
	var sent struct {
		Quiet   bool
		Objects []struct {
			Key, ETag string
			Version   string `xml:"VersionId"`
		} `xml:"Object"`
	}
	if err := q.readXML(&sent); err != nil {
		return err
	}
	if len(sent.Objects) == 0 || len(sent.Objects) > 1000 {
		return s3err.MalformedXML
	}
	if _, err := s.Store.Bucket(q.bucket); err != nil {
		return err
	}
	type deleted struct{ Key string }
	type failed struct{ Key, Code, Message string }
	answer := struct {
		XMLName xml.Name `xml:"DeleteResult"`
		XMLNS   string   `xml:"xmlns,attr"`
		Deleted []deleted
		Error   []failed
	}{XMLNS: namespace}
	for _, want := range sent.Objects {
		var o storage.Object
		var existed bool
		var err error
		if want.Version != "" && want.Version != "null" {
			err = s3err.NotImplemented.With("Versioning isn't emulated.")
		} else {
			o, existed, err = s.Store.Delete(q.bucket, want.Key, storage.Conditions{IfMatch: want.ETag})
		}
		if err != nil {
			known := asS3(err)
			answer.Error = append(answer.Error, failed{want.Key, known.Code, known.Message})
			continue
		}
		if existed {
			s.publish(notifications.Deleted, q.bucket, o)
		}
		if !sent.Quiet {
			answer.Deleted = append(answer.Deleted, deleted{want.Key})
		}
	}
	return q.xml(http.StatusOK, answer)
}

// Tags.

type tagging struct {
	XMLName xml.Name `xml:"Tagging"`
	Tags    []tag    `xml:"TagSet>Tag"`
}

type tag struct{ Key, Value string }

func tagsXML(tags map[string]string) tagging {
	var t tagging
	for _, name := range sortedKeys(tags) {
		t.Tags = append(t.Tags, tag{name, tags[name]})
	}
	return t
}

func (q *request) readTags(most int) (map[string]string, error) {
	var sent tagging
	if err := q.readXML(&sent); err != nil {
		return nil, err
	}
	return checkTags(sent.Tags, most)
}

func checkTags(sent []tag, most int) (map[string]string, error) {
	tags := map[string]string{}
	for _, t := range sent {
		if _, twice := tags[t.Key]; twice || t.Key == "" || len([]rune(t.Key)) > 128 || len([]rune(t.Value)) > 256 {
			return nil, s3err.InvalidTag
		}
		tags[t.Key] = t.Value
	}
	if len(tags) > most {
		return nil, s3err.InvalidTag.With("There can be at most " + strconv.Itoa(most) + " tags.")
	}
	return tags, nil
}

func (s *server) getBucketTags(q *request) error {
	b, err := s.Store.Bucket(q.bucket)
	if err != nil {
		return err
	}
	if len(b.Tags) == 0 {
		return s3err.NoSuchTagSet
	}
	return q.xml(http.StatusOK, tagsXML(b.Tags))
}

// CORS.

type corsXML struct {
	XMLName xml.Name           `xml:"CORSConfiguration"`
	Rules   []storage.CORSRule `xml:"CORSRule"`
}

func (s *server) getCORS(q *request) error {
	b, err := s.Store.Bucket(q.bucket)
	if err != nil {
		return err
	}
	if len(b.CORS) == 0 {
		return s3err.NoSuchCORSConfiguration
	}
	return q.xml(http.StatusOK, corsXML{Rules: b.CORS})
}

func (s *server) putCORS(q *request) error {
	var sent corsXML
	if err := q.readXML(&sent); err != nil {
		return err
	}
	if len(sent.Rules) == 0 || len(sent.Rules) > 100 {
		return s3err.MalformedXML
	}
	for _, rule := range sent.Rules {
		if len(rule.AllowedOrigins) == 0 || len(rule.AllowedMethods) == 0 {
			return s3err.MalformedXML
		}
		for _, m := range rule.AllowedMethods {
			if m != "GET" && m != "PUT" && m != "POST" && m != "DELETE" && m != "HEAD" {
				return s3err.InvalidRequest.With("Found unsupported HTTP method in CORS config. Unsupported method is " + m)
			}
		}
	}
	return s.updateBucket(q, http.StatusOK, func(b *storage.Bucket) { b.CORS = sent.Rules })
}

// cors adds what a browser needs to the answer, whether or not the call then works. done is if it was only a preflight.
func (s *server) cors(q *request) (done bool, err error) {
	origin, preflight := q.r.Header.Get("Origin"), q.r.Method == http.MethodOptions
	if origin == "" {
		if preflight {
			return true, s3err.InvalidRequest.With("A preflight needs an Origin header.")
		}
		return false, nil
	}
	rules := s.defaultCORS
	if b, err := s.Store.Bucket(q.bucket); err == nil && len(b.CORS) > 0 {
		rules = b.CORS
	}
	method, headers := q.r.Method, ""
	if preflight {
		method, headers = q.r.Header.Get("Access-Control-Request-Method"), q.r.Header.Get("Access-Control-Request-Headers")
	}
	h := q.w.Header()
	h.Add("Vary", "Origin, Access-Control-Request-Method, Access-Control-Request-Headers")
	for _, rule := range rules {
		pattern, ok := corsAllows(rule, origin, method, headers)
		if !ok {
			continue
		}
		if pattern == "*" {
			h.Set("Access-Control-Allow-Origin", "*")
		} else {
			h.Set("Access-Control-Allow-Origin", origin)
			h.Set("Access-Control-Allow-Credentials", "true")
		}
		if len(rule.ExposeHeaders) > 0 {
			h.Set("Access-Control-Expose-Headers", strings.Join(rule.ExposeHeaders, ", "))
		}
		if preflight {
			h.Set("Access-Control-Allow-Methods", strings.Join(rule.AllowedMethods, ", "))
			if headers != "" {
				h.Set("Access-Control-Allow-Headers", headers)
			}
			if rule.MaxAgeSeconds > 0 {
				h.Set("Access-Control-Max-Age", strconv.Itoa(rule.MaxAgeSeconds))
			}
			return true, q.empty(http.StatusOK)
		}
		return false, nil
	}
	if preflight {
		return true, s3err.AccessDenied.With("CORSResponse: This CORS request is not allowed.")
	}
	return false, nil
}

// corsAllows is which of the rule's origins allows a request.
func corsAllows(rule storage.CORSRule, origin, method, headers string) (string, bool) {
	allowed := false
	for _, m := range rule.AllowedMethods {
		allowed = allowed || m == method
	}
	if !allowed {
		return "", false
	}
	for header := range strings.SplitSeq(headers, ",") {
		if header = strings.TrimSpace(header); header == "" {
			continue
		}
		if _, ok := anyMatch(rule.AllowedHeaders, header); !ok {
			return "", false
		}
	}
	return anyMatch(rule.AllowedOrigins, origin)
}

// anyMatch is the first pattern that matches, each of which can have one *.
func anyMatch(patterns []string, value string) (string, bool) {
	value = strings.ToLower(value)
	for _, pattern := range patterns {
		before, after, wild := strings.Cut(strings.ToLower(pattern), "*")
		if (!wild && before == value) ||
			(wild && len(value) >= len(before)+len(after) && strings.HasPrefix(value, before) && strings.HasSuffix(value, after)) {
			return pattern, true
		}
	}
	return "", false
}

func httpTime(t time.Time) string { return t.UTC().Format(http.TimeFormat) }

func quote(etag string) string { return `"` + etag + `"` }
