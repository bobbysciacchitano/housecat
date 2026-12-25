// Package sigv4 checks who sent a request, by AWS's Signature Version 4: in its headers, in a presigned URL, or in a form's policy.
package sigv4

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"hash"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bobbysciacchitano/housecat/internal/s3err"
)

const (
	algorithm  = "AWS4-HMAC-SHA256"
	timeFormat = "20060102T150405Z"
	unsigned   = "UNSIGNED-PAYLOAD"
	// skew is how far a clock can be out.
	skew = 15 * time.Minute
	// maxExpires is how long a presigned URL can last.
	maxExpires = 7 * 24 * time.Hour
)

// Verifier knows one key.
type Verifier struct{ AccessKeyID, SecretAccessKey string }

// scope is what a credential says after its key: a date, region, service and aws4_request.
type scope struct{ date, region, service string }

func (s scope) String() string { return s.date + "/" + s.region + "/" + s.service + "/aws4_request" }

func (v Verifier) scope(credential string) (scope, error) {
	// The key can have a slash of its own.
	parts := strings.Split(credential, "/")
	n := len(parts)
	if n < 5 || parts[n-1] != "aws4_request" || parts[n-2] != "s3" {
		return scope{}, s3err.InvalidArgument.With("The credential must be <key>/<date>/<region>/s3/aws4_request.")
	}
	if strings.Join(parts[:n-4], "/") != v.AccessKeyID {
		return scope{}, s3err.InvalidAccessKeyID
	}
	// Any region will do.
	return scope{parts[n-4], parts[n-3], parts[n-2]}, nil
}

func (v Verifier) key(s scope) []byte {
	key := []byte("AWS4" + v.SecretAccessKey)
	for _, part := range []string{s.date, s.region, s.service, "aws4_request"} {
		key = sum(key, part)
	}
	return key
}

func sum(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(data))
	return h.Sum(nil)
}

func same(key []byte, toSign, signature string) bool {
	return subtle.ConstantTimeCompare([]byte(hex.EncodeToString(sum(key, toSign))), []byte(signature)) == 1
}

func hashed(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

// Verify is whether a request is signed, and an error if it is signed wrongly. It replaces the body with one that is only what was sent,
// and that ends in an error if that isn't what was signed. Any trailers are in r.Trailer once it has been read.
func (v Verifier) Verify(r *http.Request) (bool, error) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return false, s3err.InvalidArgument.With("The query can't be read.")
	}
	header := r.Header.Get("Authorization")
	switch {
	case header != "":
		return true, v.header(r, query, header)
	case query.Has("X-Amz-Algorithm") || query.Has("X-Amz-Signature"):
		return true, v.presigned(r, query)
	case query.Has("AWSAccessKeyId"):
		return false, s3err.InvalidRequest.With("Signature Version 2 isn't supported. Use AWS4-HMAC-SHA256.")
	}
	return false, nil
}

func (v Verifier) header(r *http.Request, query url.Values, header string) error {
	rest, found := strings.CutPrefix(header, algorithm+" ")
	if !found {
		return s3err.InvalidArgument.With("The Authorization header must be AWS4-HMAC-SHA256.")
	}
	fields := map[string]string{}
	for field := range strings.SplitSeq(rest, ",") {
		name, value, _ := strings.Cut(strings.TrimSpace(field), "=")
		fields[name] = value
	}
	s, err := v.scope(fields["Credential"])
	if err != nil {
		return err
	}
	at, err := time.Parse(timeFormat, r.Header.Get("X-Amz-Date"))
	if err != nil {
		at, err = http.ParseTime(r.Header.Get("Date"))
	}
	if err != nil {
		return s3err.AccessDenied.With("A signed request needs a valid x-amz-date or Date header.")
	}
	if time.Since(at).Abs() > skew {
		return s3err.RequestTimeTooSkewed
	}
	payload := r.Header.Get("X-Amz-Content-Sha256")
	if payload == "" {
		return s3err.InvalidRequest.With("Missing required header for this request: x-amz-content-sha256.")
	}
	return v.check(r, query, s, at, fields["SignedHeaders"], fields["Signature"], payload, true)
}

func (v Verifier) presigned(r *http.Request, query url.Values) error {
	if query.Get("X-Amz-Algorithm") != algorithm {
		return s3err.InvalidArgument.With("X-Amz-Algorithm must be AWS4-HMAC-SHA256.")
	}
	s, err := v.scope(query.Get("X-Amz-Credential"))
	if err != nil {
		return err
	}
	at, err := time.Parse(timeFormat, query.Get("X-Amz-Date"))
	if err != nil {
		return s3err.InvalidArgument.With("X-Amz-Date must be as 20060102T150405Z.")
	}
	seconds, err := strconv.Atoi(query.Get("X-Amz-Expires"))
	if err != nil || seconds < 1 || seconds > int(maxExpires.Seconds()) {
		return s3err.InvalidArgument.With("X-Amz-Expires must be from 1 to 604800 seconds.")
	}
	if time.Until(at) > skew {
		return s3err.AccessDenied.With("Request is not valid yet.")
	}
	if time.Since(at) > time.Duration(seconds)*time.Second {
		return s3err.AccessDenied.With("Request has expired.")
	}
	signature := query.Get("X-Amz-Signature")
	query.Del("X-Amz-Signature")
	signedHeaders, payload := query.Get("X-Amz-SignedHeaders"), unsigned
	if slices.Contains(strings.Split(signedHeaders, ";"), "x-amz-content-sha256") {
		payload = r.Header.Get("X-Amz-Content-Sha256")
	} else if value := query.Get("X-Amz-Content-Sha256"); value != "" {
		payload = value
	}
	return v.check(r, query, s, at, signedHeaders, signature, payload, false)
}

// check checks the signature, then has the body check itself as it is read.
func (v Verifier) check(r *http.Request, query url.Values, s scope, at time.Time, signedHeaders, signature, payload string, strict bool) error {
	stamp := at.UTC().Format(timeFormat)
	if stamp[:8] != s.date {
		return s3err.SignatureDoesNotMatch.With("The credential's date isn't the request's.")
	}
	names := strings.Split(signedHeaders, ";")
	if !slices.Contains(names, "host") {
		return s3err.AccessDenied.With("The host header must be signed.")
	}
	for name := range r.Header {
		name = strings.ToLower(name)
		if !strings.HasPrefix(name, "x-amz-") || slices.Contains(names, name) || (!strict && name == "x-amz-content-sha256") {
			continue
		}
		return s3err.AccessDenied.With("There were headers present in the request which were not signed: " + name + ".")
	}
	var canonical strings.Builder
	canonical.WriteString(r.Method + "\n" + escape(r.URL.Path, true) + "\n" + canonicalQuery(query) + "\n")
	for _, name := range names {
		canonical.WriteString(name + ":" + headerValue(r, name) + "\n")
	}
	canonical.WriteString("\n" + signedHeaders + "\n" + payload)
	key := v.key(s)
	if !same(key, algorithm+"\n"+stamp+"\n"+s.String()+"\n"+hashed(canonical.String()), signature) {
		return s3err.SignatureDoesNotMatch
	}
	return body(r, payload, signer{key: key, stamp: stamp, scope: s.String(), last: signature})
}

func headerValue(r *http.Request, name string) string {
	switch name {
	case "host":
		return r.Host
	case "content-length":
		return strconv.FormatInt(r.ContentLength, 10)
	}
	var values []string
	for _, value := range r.Header.Values(name) {
		values = append(values, strings.Join(strings.Fields(value), " "))
	}
	return strings.Join(values, ",")
}

func canonicalQuery(query url.Values) string {
	var pairs [][2]string
	for name, values := range query {
		for _, value := range values {
			pairs = append(pairs, [2]string{escape(name, false), escape(value, false)})
		}
	}
	// By name and then value, and not as a=b, as "-" sorts before "=".
	slices.SortFunc(pairs, func(a, b [2]string) int { return slices.Compare(a[:], b[:]) })
	var joined []string
	for _, pair := range pairs {
		joined = append(joined, pair[0]+"="+pair[1])
	}
	return strings.Join(joined, "&")
}

// escape is as AWS wants it, which is more than net/url escapes.
func escape(s string, path bool) string {
	const hexDigits = "0123456789ABCDEF"
	var b strings.Builder
	for i := range len(s) {
		c := s[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.IndexByte("-_.~", c) >= 0 || (path && c == '/') {
			b.WriteByte(c)
		} else {
			b.Write([]byte{'%', hexDigits[c>>4], hexDigits[c&15]})
		}
	}
	return b.String()
}

// Escape is a key or prefix as a list has it with encoding-type=url.
func Escape(s string) string { return escape(s, true) }

// VerifyPolicy checks the signature of a form's policy, as it was sent. get is a field of the form.
func (v Verifier) VerifyPolicy(get func(name string) string) error {
	if get("x-amz-algorithm") != algorithm {
		return s3err.InvalidArgument.With("x-amz-algorithm must be AWS4-HMAC-SHA256.")
	}
	s, err := v.scope(get("x-amz-credential"))
	if err != nil {
		return err
	}
	if !same(v.key(s), get("policy"), get("x-amz-signature")) {
		return s3err.SignatureDoesNotMatch
	}
	return nil
}

// body replaces the request's body with one that checks itself.
func body(r *http.Request, payload string, sign signer) error {
	switch payload {
	case unsigned:
		return nil
	case "STREAMING-AWS4-HMAC-SHA256-PAYLOAD", "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER", "STREAMING-UNSIGNED-PAYLOAD-TRAILER":
		length, err := strconv.ParseInt(r.Header.Get("X-Amz-Decoded-Content-Length"), 10, 64)
		if err != nil || length < 0 {
			return s3err.MissingContentLength.With("You must provide the x-amz-decoded-content-length HTTP header.")
		}
		c := newChunked(r.Body, length)
		if payload != "STREAMING-UNSIGNED-PAYLOAD-TRAILER" {
			c.sign = &sign
		}
		r.Body, r.ContentLength, r.Trailer = c, length, c.trailer
		return nil
	}
	if strings.HasPrefix(payload, "STREAMING-") {
		return s3err.NotImplemented.With(payload + " isn't implemented.")
	}
	if want, err := hex.DecodeString(payload); err != nil || len(want) != sha256.Size {
		return s3err.InvalidArgument.With("x-amz-content-sha256 must be UNSIGNED-PAYLOAD, a STREAMING- value, or a SHA256.")
	}
	r.Body = &hashedBody{ReadCloser: r.Body, sum: sha256.New(), want: strings.ToLower(payload)}
	return nil
}

type hashedBody struct {
	io.ReadCloser
	sum  hash.Hash
	want string
}

func (b *hashedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.sum.Write(p[:n])
	if err == io.EOF && hex.EncodeToString(b.sum.Sum(nil)) != b.want {
		err = s3err.SHA256Mismatch
	}
	return n, err
}
