package handlers_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc64"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/bobbysciacchitano/housecat/internal/handlers"
	"github.com/bobbysciacchitano/housecat/internal/notifications"
	"github.com/bobbysciacchitano/housecat/internal/sigv4"
	"github.com/bobbysciacchitano/housecat/internal/storage"
)

func TestMain(m *testing.M) {
	slog.SetDefault(slog.New(slog.DiscardHandler))
	m.Run()
}

type emulator struct {
	*s3.Client
	t   *testing.T
	url string
	dir string
	// close stops it, so that another can open its directory.
	close func()

	mu     sync.Mutex
	events []string
}

func open(t *testing.T, dir string, change ...func(*handlers.Config)) *emulator {
	t.Helper()
	store, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	e := &emulator{t: t, dir: dir}
	hook := httptest.NewServer(http.NotFoundHandler())
	t.Cleanup(hook.Close)
	dispatcher, err := notifications.New(t.TempDir(), []notifications.Webhook{{URL: hook.URL}}, notifications.Options{Timeout: time.Second, History: 10})
	if err != nil {
		t.Fatal(err)
	}
	cfg := handlers.Config{
		Store: store, Verifier: sigv4.Verifier{AccessKeyID: "key", SecretAccessKey: "secret"},
		Domains: []string{"localhost"}, CORSAllowOrigins: []string{"*"},
		Publish: func(n notifications.Event) {
			e.mu.Lock()
			defer e.mu.Unlock()
			e.events = append(e.events, fmt.Sprintf("%s %s/%s %d", n.EventName, n.Bucket, n.Object.Key, n.Object.Size))
			dispatcher.Publish(n)
		},
		Deliveries: dispatcher,
	}
	for _, c := range change {
		c(&cfg)
	}
	server := httptest.NewServer(handlers.New(cfg))
	e.close = sync.OnceFunc(func() {
		server.Close()
		dispatcher.Close()
		_ = store.Close()
	})
	t.Cleanup(e.close)
	e.url = server.URL
	e.Client = e.client("key", "secret", true)
	return e
}

func (e *emulator) client(key, secret string, pathStyle bool) *s3.Client {
	return s3.New(s3.Options{
		BaseEndpoint: aws.String(strings.Replace(e.url, "127.0.0.1", "localhost", 1)), Region: "auto", UsePathStyle: pathStyle,
		Credentials: credentials.NewStaticCredentialsProvider(key, secret, ""), RetryMaxAttempts: 1,
		RequestChecksumCalculation: aws.RequestChecksumCalculationWhenSupported,
	})
}

// start is an emulator with a bucket called pics.
func start(t *testing.T) *emulator {
	e := open(t, t.TempDir())
	must(e.CreateBucket(t.Context(), &s3.CreateBucketInput{Bucket: b()}))(t)
	return e
}

func must[T any](v T, err error) func(*testing.T) T {
	return func(t *testing.T) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func refused(t *testing.T, err error, code string) {
	t.Helper()
	var api interface{ ErrorCode() string }
	if !errors.As(err, &api) || api.ErrorCode() != code {
		t.Errorf("got error %v, want %s", err, code)
	}
}

func (e *emulator) put(key, body string) *s3.PutObjectOutput {
	e.t.Helper()
	return must(e.PutObject(e.t.Context(), &s3.PutObjectInput{Bucket: b(), Key: &key, Body: strings.NewReader(body)}))(e.t)
}

func (e *emulator) get(key string) string {
	e.t.Helper()
	res := must(e.GetObject(e.t.Context(), &s3.GetObjectInput{Bucket: b(), Key: &key}))(e.t)
	return string(must(io.ReadAll(res.Body))(e.t))
}

func (e *emulator) heard(want ...string) {
	e.t.Helper()
	e.mu.Lock()
	defer e.mu.Unlock()
	if !slices.Equal(e.events, want) {
		e.t.Errorf("events:\n%s\nwant:\n%s", strings.Join(e.events, "\n"), strings.Join(want, "\n"))
	}
	e.events = nil
}

func b() *string { return aws.String("pics") }

func TestBuckets(t *testing.T) {
	e, ctx := start(t), t.Context()
	_, err := e.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: b()})
	refused(t, err, "BucketAlreadyOwnedByYou")
	for _, name := range []string{"ab", "Upper", "192.168.0.1", "a..b", "health"} {
		_, err := e.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: &name})
		refused(t, err, "InvalidBucketName")
	}
	if got := must(e.ListBuckets(ctx, nil))(t); len(got.Buckets) != 1 || *got.Buckets[0].Name != "pics" {
		t.Errorf("got %v", got.Buckets)
	}
	must(e.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: b()}))(t)
	if got := must(e.GetBucketLocation(ctx, &s3.GetBucketLocationInput{Bucket: b()}))(t); got.LocationConstraint != "auto" {
		t.Errorf("got %s", got.LocationConstraint)
	}
	if got := must(e.GetBucketVersioning(ctx, &s3.GetBucketVersioningInput{Bucket: b()}))(t); got.Status != "" {
		t.Errorf("got %s", got.Status)
	}
	e.put("k", "x")
	_, err = e.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: b()})
	refused(t, err, "BucketNotEmpty")
	must(e.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: b(), Key: aws.String("k")}))(t)
	must(e.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: b()}))(t)
	_, err = e.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: b()})
	refused(t, err, "NoSuchBucket")
}

func TestObjects(t *testing.T) {
	e, ctx := start(t), t.Context()
	for _, key := range []string{"plain", "a b+c&d=é/☃?x#y%20z", "//double//", "a/../b", "dir/"} {
		must(e.PutObject(ctx, &s3.PutObjectInput{Bucket: b(), Key: &key, Body: strings.NewReader("hello " + key), ContentType: aws.String("text/plain"),
			CacheControl: aws.String("no-store"), Metadata: map[string]string{"colour": "red"}, Tagging: aws.String("x=1&y=two%20words")}))(t)
		got := must(e.GetObject(ctx, &s3.GetObjectInput{Bucket: b(), Key: &key, ChecksumMode: types.ChecksumModeEnabled}))(t)
		body := must(io.ReadAll(got.Body))(t)
		if string(body) != "hello "+key || *got.ContentType != "text/plain" || *got.CacheControl != "no-store" || got.Metadata["colour"] != "red" || *got.TagCount != 2 || got.ChecksumCRC32 == nil {
			t.Errorf("%s: got %s, %+v", key, body, got)
		}
		tags := must(e.GetObjectTagging(ctx, &s3.GetObjectTaggingInput{Bucket: b(), Key: &key}))(t)
		if len(tags.TagSet) != 2 || *tags.TagSet[1].Value != "two words" {
			t.Errorf("%s: got tags %v", key, tags.TagSet)
		}
		must(e.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: b(), Key: &key}))(t)
		_, err := e.GetObject(ctx, &s3.GetObjectInput{Bucket: b(), Key: &key})
		refused(t, err, "NoSuchKey")
		size := len("hello " + key)
		e.heard(fmt.Sprintf("OBJECT_CREATED_PUT pics/%s %d", key, size), fmt.Sprintf("OBJECT_DELETED pics/%s %d", key, size))
	}
	must(e.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: b(), Key: aws.String("never there")}))(t)
	e.heard()
	_, err := e.HeadObject(ctx, &s3.HeadObjectInput{Bucket: b(), Key: aws.String("never there")})
	if _, ok := errors.AsType[*types.NotFound](err); !ok {
		t.Errorf("got %v", err)
	}
	_, err = e.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String("no-such"), Key: b(), Body: strings.NewReader("")})
	refused(t, err, "NoSuchBucket")
	_, err = e.PutObject(ctx, &s3.PutObjectInput{Bucket: b(), Key: aws.String(strings.Repeat("k", 1025)), Body: strings.NewReader("")})
	refused(t, err, "KeyTooLongError")
}

func TestVirtualHost(t *testing.T) {
	e := start(t)
	e.put("k", "hello")
	c := e.client("key", "secret", false)
	c = s3.New(c.Options(), func(o *s3.Options) {
		// Not every system finds bucket.localhost.
		o.HTTPClient = &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			r.Host, r.URL.Host = r.URL.Host, strings.TrimPrefix(e.url, "http://")
			return http.DefaultTransport.RoundTrip(r)
		})}
	})
	got := must(c.GetObject(t.Context(), &s3.GetObjectInput{Bucket: b(), Key: aws.String("k")}))(t)
	if body, _ := io.ReadAll(got.Body); string(body) != "hello" {
		t.Errorf("got %s", body)
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestSurvivesARestart(t *testing.T) {
	e, ctx := start(t), t.Context()
	e.put("k", "one")
	e.put("k", "two")
	up := must(e.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: b(), Key: aws.String("m")}))(t)
	part := must(e.UploadPart(ctx, &s3.UploadPartInput{Bucket: b(), Key: aws.String("m"), UploadId: up.UploadId, PartNumber: aws.Int32(1), Body: strings.NewReader("part")}))(t)
	if _, err := storage.Open(e.dir); !errors.Is(err, storage.ErrInUse) {
		t.Errorf("a second emulator: got %v", err)
	}
	e.close()
	again := open(t, e.dir)
	if got := again.get("k"); got != "two" {
		t.Errorf("got %s", got)
	}
	must(again.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: b(), Key: aws.String("m"), UploadId: up.UploadId,
		MultipartUpload: &types.CompletedMultipartUpload{Parts: []types.CompletedPart{{PartNumber: aws.Int32(1), ETag: part.ETag}}}}))(t)
	if got := again.get("m"); got != "part" {
		t.Errorf("got %s", got)
	}
}

func TestRanges(t *testing.T) {
	e, ctx := start(t), t.Context()
	e.put("k", "0123456789")
	e.put("empty", "")
	for header, want := range map[string]string{"bytes=0-3": "0123", "bytes=7-": "789", "bytes=-2": "89", "bytes=5-99": "56789", "bytes=0-1,3-4": "0123456789", "junk": "0123456789"} {
		got := must(e.GetObject(ctx, &s3.GetObjectInput{Bucket: b(), Key: aws.String("k"), Range: &header}))(t)
		if body, _ := io.ReadAll(got.Body); string(body) != want || *got.ContentLength != int64(len(want)) {
			t.Errorf("%s: got %s", header, body)
		}
	}
	for _, key := range []string{"k", "empty"} {
		_, err := e.GetObject(ctx, &s3.GetObjectInput{Bucket: b(), Key: &key, Range: aws.String("bytes=10-")})
		refused(t, err, "InvalidRange")
	}
}

func TestConditions(t *testing.T) {
	e, ctx := start(t), t.Context()
	etag, other := e.put("k", "one").ETag, aws.String(`"other"`)
	put := func(key string, change func(*s3.PutObjectInput)) error {
		in := &s3.PutObjectInput{Bucket: b(), Key: &key, Body: strings.NewReader("two")}
		change(in)
		_, err := e.PutObject(ctx, in)
		return err
	}
	refused(t, put("k", func(in *s3.PutObjectInput) { in.IfNoneMatch = aws.String("*") }), "PreconditionFailed")
	refused(t, put("k", func(in *s3.PutObjectInput) { in.IfMatch = other }), "PreconditionFailed")
	refused(t, put("new", func(in *s3.PutObjectInput) { in.IfMatch = other }), "NoSuchKey")
	_, err := e.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: b(), Key: aws.String("k"), IfMatch: other})
	refused(t, err, "PreconditionFailed")
	_, err = e.GetObject(ctx, &s3.GetObjectInput{Bucket: b(), Key: aws.String("k"), IfNoneMatch: etag})
	refused(t, err, "NotModified")
	_, err = e.GetObject(ctx, &s3.GetObjectInput{Bucket: b(), Key: aws.String("k"), IfMatch: other})
	refused(t, err, "PreconditionFailed")
	_, err = e.GetObject(ctx, &s3.GetObjectInput{Bucket: b(), Key: aws.String("k"), IfModifiedSince: aws.Time(time.Now().Add(time.Hour))})
	refused(t, err, "NotModified")
	if got := e.get("k"); got != "one" {
		t.Errorf("got %s", got)
	}
	if err := put("k", func(in *s3.PutObjectInput) { in.IfMatch = etag }); err != nil {
		t.Error(err)
	}
	// Of many at once, one makes it.
	var wins sync.WaitGroup
	won := make(chan struct{}, 20)
	for range 20 {
		wins.Go(func() {
			if put("race", func(in *s3.PutObjectInput) { in.IfNoneMatch = aws.String("*") }) == nil {
				won <- struct{}{}
			}
		})
	}
	wins.Wait()
	if len(won) != 1 {
		t.Errorf("%d made it", len(won))
	}
}

func TestChecksums(t *testing.T) {
	e, ctx := start(t), t.Context()
	for _, a := range types.ChecksumAlgorithm("").Values() {
		_, err := e.PutObject(ctx, &s3.PutObjectInput{Bucket: b(), Key: aws.String(string(a)), Body: strings.NewReader("hello"), ChecksumAlgorithm: a})
		if known := []types.ChecksumAlgorithm{"CRC32", "CRC32C", "SHA1", "SHA256", "SHA512", "CRC64NVME"}; (err == nil) != slices.Contains(known, a) {
			t.Errorf("%s: got %v", a, err)
		}
	}
	_, err := e.PutObject(ctx, &s3.PutObjectInput{Bucket: b(), Key: aws.String("bad"), Body: strings.NewReader("hello"), ChecksumCRC32: aws.String("AAAAAA==")})
	refused(t, err, "BadDigest")
	_, err = e.PutObject(ctx, &s3.PutObjectInput{Bucket: b(), Key: aws.String("bad"), Body: strings.NewReader("hello"), ContentMD5: aws.String("1B2M2Y8AsgTpgAmY7PhCfg==")})
	refused(t, err, "BadDigest")
	req := must(http.NewRequestWithContext(ctx, "PUT", e.url+"/pics/bad", strings.NewReader("hello")))(t)
	req.Header.Set("X-Amz-Checksum-Xxhash64", "AAAAAAAAAAA=")
	if status, body := e.signed(req, ""); status != 501 {
		t.Errorf("one that can't be checked: got %d %s", status, body)
	}
	// The algorithm's published check value.
	if got := crc64.Checksum([]byte("123456789"), crc64.MakeTable(0x9a6c9329ac4bc9b5)); got != 0xae8b14860a799888 {
		t.Errorf("CRC64NVME: got %x", got)
	}
}

func TestLists(t *testing.T) {
	e, ctx := start(t), t.Context()
	all := []string{"a", "b/1", "b/2", "b/c/3", "c", "d/1", "e&f é"}
	for _, key := range all {
		e.put(key, "x")
	}
	for size := int32(1); size <= 8; size++ {
		for _, tt := range []struct {
			prefix, delimiter string
			want              []string
		}{
			{"", "", all}, {"", "/", []string{"a", "b/", "c", "d/", "e&f é"}}, {"b/", "/", []string{"b/1", "b/2", "b/c/"}}, {"b", "", all[1:4]}, {"z", "", nil},
		} {
			var got []string
			pages := s3.NewListObjectsV2Paginator(e, &s3.ListObjectsV2Input{Bucket: b(), Prefix: &tt.prefix, Delimiter: &tt.delimiter, MaxKeys: &size})
			for pages.HasMorePages() {
				page := must(pages.NextPage(ctx))(t)
				if n := len(page.Contents) + len(page.CommonPrefixes); n > int(size) || n != int(*page.KeyCount) {
					t.Fatalf("a page of %d", n)
				}
				for _, o := range page.Contents {
					got = append(got, *o.Key)
				}
				for _, p := range page.CommonPrefixes {
					got = append(got, *p.Prefix)
				}
			}
			slices.Sort(got)
			if !slices.Equal(got, tt.want) {
				t.Errorf("%q %q by %d: got %q", tt.prefix, tt.delimiter, size, got)
			}
		}
	}
	v1 := must(e.ListObjects(ctx, &s3.ListObjectsInput{Bucket: b(), Delimiter: aws.String("/"), MaxKeys: aws.Int32(2)}))(t)
	if !*v1.IsTruncated || *v1.NextMarker != "b/" {
		t.Errorf("got %+v", v1)
	}
	after := must(e.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: b(), StartAfter: aws.String("c"), EncodingType: types.EncodingTypeUrl}))(t)
	if len(after.Contents) != 2 || *after.Contents[1].Key != "e%26f%20%C3%A9" {
		t.Errorf("got %v", *after.Contents[1].Key)
	}
}

func TestDeleteObjects(t *testing.T) {
	e := start(t)
	e.put("a", "1")
	e.put("b", "2")
	e.heard("OBJECT_CREATED_PUT pics/a 1", "OBJECT_CREATED_PUT pics/b 1")
	got := must(e.DeleteObjects(t.Context(), &s3.DeleteObjectsInput{Bucket: b(), Delete: &types.Delete{Objects: []types.ObjectIdentifier{
		{Key: aws.String("a")}, {Key: aws.String("missing")}, {Key: aws.String("b"), ETag: aws.String("other")}}}}))(t)
	if len(got.Deleted) != 2 || len(got.Errors) != 1 || *got.Errors[0].Code != "PreconditionFailed" {
		t.Errorf("got %+v", got)
	}
	e.heard("OBJECT_DELETED pics/a 1")
}

func TestCopyAndRename(t *testing.T) {
	e, ctx := start(t), t.Context()
	must(e.PutObject(ctx, &s3.PutObjectInput{Bucket: b(), Key: aws.String("from é"), Body: strings.NewReader("hello"), Metadata: map[string]string{"a": "1"}}))(t)
	e.events = nil
	source := aws.String("pics/from%20%C3%A9")
	must(e.CopyObject(ctx, &s3.CopyObjectInput{Bucket: b(), Key: aws.String("copy"), CopySource: source}))(t)
	must(e.CopyObject(ctx, &s3.CopyObjectInput{Bucket: b(), Key: aws.String("changed"), CopySource: source, MetadataDirective: "REPLACE", Metadata: map[string]string{"a": "2"}}))(t)
	e.heard("OBJECT_CREATED_COPY pics/copy 5", "OBJECT_CREATED_COPY pics/changed 5")
	for key, want := range map[string]string{"copy": "1", "changed": "2"} {
		if got := must(e.HeadObject(ctx, &s3.HeadObjectInput{Bucket: b(), Key: &key}))(t); got.Metadata["a"] != want {
			t.Errorf("%s: got %v", key, got.Metadata)
		}
	}
	_, err := e.CopyObject(ctx, &s3.CopyObjectInput{Bucket: b(), Key: aws.String("copy"), CopySource: aws.String("pics/copy")})
	refused(t, err, "InvalidRequest")
	_, err = e.CopyObject(ctx, &s3.CopyObjectInput{Bucket: b(), Key: aws.String("x"), CopySource: source, CopySourceIfNoneMatch: aws.String("*")})
	refused(t, err, "PreconditionFailed")

	rename := func(o *s3.Options) {
		o.APIOptions = append(o.APIOptions, smithyhttp.SetHeaderValue("X-Tigris-Rename", "true"))
	}
	must(e.CopyObject(ctx, &s3.CopyObjectInput{Bucket: b(), Key: aws.String("copy"), CopySource: source}, rename))(t)
	e.heard("OBJECT_RENAME pics/copy 5")
	_, err = e.CopyObject(ctx, &s3.CopyObjectInput{Bucket: b(), Key: aws.String("copy"), CopySource: source}, rename)
	refused(t, err, "NoSuchKey")

	do := func(to string, headers map[string]string) (int, string) {
		req, _ := http.NewRequestWithContext(ctx, http.MethodPut, e.url+"/pics/"+to+"?renameObject=", nil)
		for name, value := range headers {
			req.Header.Set(name, value)
		}
		return e.signed(req, "")
	}
	if status, body := do("copy", map[string]string{"X-Amz-Rename-Source": "changed", "If-None-Match": "*"}); status != 412 {
		t.Errorf("got %d %s", status, body)
	}
	if status, body := do("moved", map[string]string{"X-Amz-Rename-Source": "copy"}); status != 200 || body != "" {
		t.Errorf("got %d %s", status, body)
	}
	if got := e.get("moved"); got != "hello" {
		t.Errorf("got %s", got)
	}
	e.heard("OBJECT_RENAME pics/moved 5")
}

func TestMultipart(t *testing.T) {
	e, ctx := start(t), t.Context()
	key, big := aws.String("m"), strings.Repeat("0123456789abcdef", 5<<16) // 5 MB
	e.put("source", big)
	e.events = nil
	up := must(e.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: b(), Key: key, ContentType: aws.String("text/x")}))(t)
	part := func(n int32, body string) types.CompletedPart {
		got := must(e.UploadPart(ctx, &s3.UploadPartInput{Bucket: b(), Key: key, UploadId: up.UploadId, PartNumber: &n, Body: strings.NewReader(body)}))(t)
		return types.CompletedPart{PartNumber: &n, ETag: got.ETag}
	}
	complete := func(parts ...types.CompletedPart) (*s3.CompleteMultipartUploadOutput, error) {
		return e.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: b(), Key: key, UploadId: up.UploadId, MultipartUpload: &types.CompletedMultipartUpload{Parts: parts}})
	}
	stale := part(1, "replaced")
	one, small, end := part(1, big), part(2, "small"), part(9, "end")
	copied := must(e.UploadPartCopy(ctx, &s3.UploadPartCopyInput{Bucket: b(), Key: key, UploadId: up.UploadId, PartNumber: aws.Int32(5), CopySource: aws.String("pics/source")}))(t)
	five := types.CompletedPart{PartNumber: aws.Int32(5), ETag: copied.CopyPartResult.ETag}
	must(e.UploadPartCopy(ctx, &s3.UploadPartCopyInput{Bucket: b(), Key: key, UploadId: up.UploadId, PartNumber: aws.Int32(6), CopySource: aws.String("pics/source"), CopySourceRange: aws.String("bytes=1-3")}))(t)

	_, err := complete(stale)
	refused(t, err, "InvalidPart")
	_, err = complete(end, one)
	refused(t, err, "InvalidPartOrder")
	_, err = complete(one, small, end)
	refused(t, err, "EntityTooSmall")
	listed := must(e.ListParts(ctx, &s3.ListPartsInput{Bucket: b(), Key: key, UploadId: up.UploadId, MaxParts: aws.Int32(4)}))(t)
	if len(listed.Parts) != 4 || !*listed.IsTruncated || *listed.NextPartNumberMarker != "6" || *listed.Parts[3].Size != 3 {
		t.Errorf("got %+v", listed)
	}
	if got := must(e.ListMultipartUploads(ctx, &s3.ListMultipartUploadsInput{Bucket: b()}))(t); len(got.Uploads) != 1 || *got.Uploads[0].UploadId != *up.UploadId {
		t.Errorf("got %+v", got.Uploads)
	}
	e.heard()
	done := must(complete(one, five, end))(t)
	if !strings.HasSuffix(*done.ETag, `-3"`) {
		t.Errorf("got ETag %s", *done.ETag)
	}
	e.heard(fmt.Sprintf("OBJECT_CREATED_MULTIPART pics/m %d", 2*len(big)+3))
	if e.get("m") != big+big+"end" {
		t.Error("the parts aren't in order")
	}
	third := must(e.GetObject(ctx, &s3.GetObjectInput{Bucket: b(), Key: key, PartNumber: aws.Int32(3)}))(t)
	if body, _ := io.ReadAll(third.Body); string(body) != "end" || *third.PartsCount != 3 || *third.ContentType != "text/x" {
		t.Errorf("got %s, %+v", body, third)
	}
	_, err = complete(one)
	refused(t, err, "NoSuchUpload")

	up = must(e.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: b(), Key: key}))(t)
	must(e.AbortMultipartUpload(ctx, &s3.AbortMultipartUploadInput{Bucket: b(), Key: key, UploadId: up.UploadId}))(t)
	_, err = e.ListParts(ctx, &s3.ListPartsInput{Bucket: b(), Key: key, UploadId: up.UploadId})
	refused(t, err, "NoSuchUpload")
}

func TestSignatures(t *testing.T) {
	e, ctx := start(t), t.Context()
	e.put("k", "hello")
	in := &s3.GetObjectInput{Bucket: b(), Key: aws.String("k")}
	_, err := e.client("key", "wrong", true).GetObject(ctx, in)
	refused(t, err, "SignatureDoesNotMatch")
	_, err = e.client("nobody", "secret", true).GetObject(ctx, in)
	refused(t, err, "InvalidAccessKeyId")

	call := func(method, url, body string) (int, string) {
		t.Helper()
		req := must(http.NewRequestWithContext(ctx, method, url, strings.NewReader(body)))(t)
		return e.do(req)
	}
	signer := s3.NewPresignClient(e.Client)
	in.ResponseContentDisposition = aws.String(`attachment; filename="a b.txt"`)
	get := must(signer.PresignGetObject(ctx, in))(t)
	if status, body := call("GET", get.URL, ""); status != 200 || body != "hello" {
		t.Errorf("got %d %s", status, body)
	}
	if status, _ := call("DELETE", get.URL, ""); status != 403 {
		t.Errorf("another method: got %d", status)
	}
	if status, _ := call("GET", strings.Replace(get.URL, "/k?", "/other?", 1), ""); status != 403 {
		t.Errorf("another key: got %d", status)
	}
	put := must(signer.PresignPutObject(ctx, &s3.PutObjectInput{Bucket: b(), Key: aws.String("signed up")}, s3.WithPresignExpires(time.Second)))(t)
	if status, body := call("PUT", put.URL, "from a URL"); status != 200 {
		t.Errorf("got %d %s", status, body)
	}
	if got := e.get("signed up"); got != "from a URL" {
		t.Errorf("got %s", got)
	}
	time.Sleep(2100 * time.Millisecond)
	if status, body := call("PUT", put.URL, "late"); status != 403 || !strings.Contains(body, "expired") {
		t.Errorf("got %d %s", status, body)
	}

	// A body that isn't the one that was signed.
	req := must(http.NewRequestWithContext(ctx, "PUT", e.url+"/pics/k", strings.NewReader("changed")))(t)
	if status, body := e.signed(req, "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824"); status != 400 || !strings.Contains(body, "XAmzContentSHA256Mismatch") {
		t.Errorf("got %d %s", status, body)
	}
	if got := e.get("k"); got != "hello" {
		t.Errorf("got %s", got)
	}
}

// signed signs a request by hand, for what the SDK can't send.
func (e *emulator) signed(req *http.Request, payload string) (int, string) {
	e.t.Helper()
	if payload == "" {
		payload = "UNSIGNED-PAYLOAD"
	}
	req.Header.Set("X-Amz-Content-Sha256", payload)
	if err := v4.NewSigner(func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true }).SignHTTP(context.Background(),
		aws.Credentials{AccessKeyID: "key", SecretAccessKey: "secret"}, req, payload, "s3", "auto", time.Now()); err != nil {
		e.t.Fatal(err)
	}
	return e.do(req)
}

func (e *emulator) do(req *http.Request) (int, string) {
	e.t.Helper()
	res := must(http.DefaultClient.Do(req))(e.t)
	defer func() { _ = res.Body.Close() }()
	return res.StatusCode, string(must(io.ReadAll(res.Body))(e.t))
}

func TestPublicObjects(t *testing.T) {
	e, ctx := start(t), t.Context()
	e.put("private", "x")
	must(e.PutObject(ctx, &s3.PutObjectInput{Bucket: b(), Key: aws.String("public"), Body: strings.NewReader("x"), ACL: "public-read"}))(t)
	status := func(method, path string) int {
		got, _ := e.do(must(http.NewRequestWithContext(ctx, method, e.url+path, nil))(t))
		return got
	}
	for path, want := range map[string]int{"/pics/public": 200, "/pics/private": 403, "/pics/missing": 403, "/pics": 403, "/": 403, "/pics/public?acl": 403, "/pics/public?versionId=1": 501, "/health": 204} {
		if got := status("GET", path); got != want {
			t.Errorf("%s: got %d, want %d", path, got, want)
		}
	}
	if got := status("DELETE", "/pics/public"); got != 403 {
		t.Errorf("deleted: got %d", got)
	}
	must(e.PutBucketAcl(ctx, &s3.PutBucketAclInput{Bucket: b(), ACL: "public-read"}))(t)
	if got := status("GET", "/pics/private"); got != 200 {
		t.Errorf("in a public bucket: got %d", got)
	}
	if got := must(e.GetObjectAcl(ctx, &s3.GetObjectAclInput{Bucket: b(), Key: aws.String("public")}))(t); len(got.Grants) != 2 {
		t.Errorf("got %v", got.Grants)
	}
}

// Doing part of what was asked would be worse than refusing: PUT ?retention would otherwise replace the object.
func TestWhatIsNotEmulatedChangesNothing(t *testing.T) {
	e, ctx := start(t), t.Context()
	e.put("k", "hello")
	for _, query := range []string{"retention", "legal-hold", "restore", "versionId=abc"} {
		req := must(http.NewRequestWithContext(ctx, "PUT", e.url+"/pics/k?"+query+map[bool]string{true: "="}[!strings.Contains(query, "=")], strings.NewReader("<x/>")))(t)
		if status, body := e.signed(req, ""); status != 501 || !strings.Contains(body, "NotImplemented") {
			t.Errorf("%s: got %d %s", query, status, body)
		}
	}
	_, err := e.PutBucketNotificationConfiguration(ctx, &s3.PutBucketNotificationConfigurationInput{Bucket: b(), NotificationConfiguration: &types.NotificationConfiguration{}})
	refused(t, err, "NotImplemented")
	if got := e.get("k"); got != "hello" {
		t.Errorf("got %s", got)
	}
}

func TestForms(t *testing.T) {
	e, ctx := start(t), t.Context()
	signer := s3.NewPresignClient(e.Client)
	sign := func(conditions ...any) *s3.PresignedPostRequest {
		return must(signer.PresignPostObject(ctx, &s3.PutObjectInput{Bucket: b(), Key: aws.String("up/é")}, func(o *s3.PresignPostOptions) {
			o.Conditions = append([]any{[]any{"content-length-range", 2, 10}}, conditions...)
		}))(t)
	}
	send := func(signed *s3.PresignedPostRequest, body string, extra map[string]string) (int, string) {
		var form bytes.Buffer
		w := multipart.NewWriter(&form)
		for name, value := range signed.Values {
			if changed, ok := extra[name]; ok {
				value = changed
			}
			_ = w.WriteField(name, value)
		}
		for name, value := range extra {
			if _, there := signed.Values[name]; !there {
				_ = w.WriteField(name, value)
			}
		}
		_, _ = must(w.CreateFormFile("file", "cat.png"))(t).Write([]byte(body))
		_ = w.Close()
		req := must(http.NewRequestWithContext(ctx, "POST", signed.URL, &form))(t)
		req.Header.Set("Content-Type", w.FormDataContentType())
		return e.do(req)
	}
	signed := sign()
	for name, tt := range map[string]struct {
		body   string
		extra  map[string]string
		status int
		code   string
	}{
		"too large":             {"12345678901", nil, 400, "EntityTooLarge"},
		"too small":             {"1", nil, 400, "EntityTooSmall"},
		"another key":           {"hello", map[string]string{"key": "other"}, 403, "AccessDenied"},
		"a field not in it":     {"hello", map[string]string{"Content-Type": "text/html"}, 403, "Extra input fields"},
		"another signature":     {"hello", map[string]string{"X-Amz-Signature": "00"}, 403, "SignatureDoesNotMatch"},
		"a policy of their own": {"hello", map[string]string{"policy": base64.StdEncoding.EncodeToString([]byte(`{}`))}, 403, "SignatureDoesNotMatch"},
		"a field to be ignored": {"hello", map[string]string{"x-ignore-me": "1"}, 204, ""},
	} {
		if status, body := send(signed, tt.body, tt.extra); status != tt.status || !strings.Contains(body, tt.code) {
			t.Errorf("%s: got %d %s", name, status, body)
		}
	}
	e.heard("OBJECT_CREATED_PUT pics/up/é 5")
	typed := sign([]any{"starts-with", "$Content-Type", "image/"}, map[string]string{"success_action_status": "201"})
	if status, body := send(typed, "hello", map[string]string{"Content-Type": "image/png", "success_action_status": "201"}); status != 201 || !strings.Contains(body, "<Key>up/é</Key>") {
		t.Errorf("got %d %s", status, body)
	}
	if got := must(e.HeadObject(ctx, &s3.HeadObjectInput{Bucket: b(), Key: aws.String("up/é")}))(t); *got.ContentType != "image/png" {
		t.Errorf("got %s", *got.ContentType)
	}
	blobs := must(http.Dir(e.dir + "/blobs").Open("/"))(t)
	if left := must(blobs.Readdir(-1))(t); len(left) != 1 {
		t.Errorf("%d blobs are left of one object", len(left))
	}
}

func TestCORS(t *testing.T) {
	e, ctx := start(t), t.Context()
	preflight := func(origin, method, headers string) http.Header {
		req := must(http.NewRequestWithContext(ctx, "OPTIONS", e.url+"/pics/k", nil))(t)
		req.Header.Set("Origin", origin)
		req.Header.Set("Access-Control-Request-Method", method)
		req.Header.Set("Access-Control-Request-Headers", headers)
		res := must(http.DefaultClient.Do(req))(t)
		_ = res.Body.Close()
		if (res.StatusCode == 200) != (res.Header.Get("Access-Control-Allow-Origin") != "") {
			t.Errorf("got %d, %v", res.StatusCode, res.Header)
		}
		return res.Header
	}
	if got := preflight("http://localhost:3000", "PUT", "content-type").Get("Access-Control-Allow-Origin"); got != "*" {
		t.Errorf("by default: got %q", got)
	}
	must(e.PutBucketCors(ctx, &s3.PutBucketCorsInput{Bucket: b(), CORSConfiguration: &types.CORSConfiguration{CORSRules: []types.CORSRule{
		{AllowedOrigins: []string{"https://*.example.com"}, AllowedMethods: []string{"PUT"}, AllowedHeaders: []string{"content-*"}, MaxAgeSeconds: aws.Int32(60)}}}}))(t)
	for _, tt := range [][4]string{
		{"https://app.example.com", "PUT", "Content-Type", "https://app.example.com"},
		{"https://app.example.com", "GET", "", ""}, {"https://app.example.com", "PUT", "x-other", ""}, {"https://example.org", "PUT", "", ""},
	} {
		if got := preflight(tt[0], tt[1], tt[2]).Get("Access-Control-Allow-Origin"); got != tt[3] {
			t.Errorf("%v: got %q", tt, got)
		}
	}
	if got := must(e.GetBucketCors(ctx, &s3.GetBucketCorsInput{Bucket: b()}))(t); *got.CORSRules[0].MaxAgeSeconds != 60 {
		t.Errorf("got %+v", got.CORSRules)
	}
	must(e.DeleteBucketCors(ctx, &s3.DeleteBucketCorsInput{Bucket: b()}))(t)
	_, err := e.GetBucketCors(ctx, &s3.GetBucketCorsInput{Bucket: b()})
	refused(t, err, "NoSuchCORSConfiguration")
}

func TestStrict(t *testing.T) {
	e, ctx := open(t, t.TempDir(), func(c *handlers.Config) { c.Strict = true }), t.Context()
	must(e.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: b()}))(t)
	e.put("k", "hello") // Only presigned URLs are refused.
	for _, pathStyle := range []bool{true, false} {
		signed := must(s3.NewPresignClient(e.client("key", "secret", pathStyle)).PresignGetObject(ctx, &s3.GetObjectInput{Bucket: b(), Key: aws.String("k")}))(t)
		req := must(http.NewRequestWithContext(ctx, "GET", signed.URL, nil))(t)
		req.URL.Host = strings.TrimPrefix(e.url, "http://") // and Host stays as it was signed
		status, body := e.do(req)
		if want := map[bool]int{true: 403, false: 200}[pathStyle]; status != want || strings.Contains(body, "strict mode") != pathStyle {
			t.Errorf("path style %t: got %d %s", pathStyle, status, body)
		}
	}
}

func TestDeliveries(t *testing.T) {
	e, ctx := start(t), t.Context()
	e.put("k", "hello")
	call := func(method, path, secret string) (int, string) {
		req := must(http.NewRequestWithContext(ctx, method, e.url+"/_emulator/"+path, nil))(t)
		req.Header.Set("Origin", "https://example.com")
		req.SetBasicAuth("key", secret)
		return e.do(req)
	}
	var list struct{ Deliveries []notifications.Delivery }
	for deadline := time.Now().Add(5 * time.Second); len(list.Deliveries) == 0; time.Sleep(5 * time.Millisecond) {
		status, body := call("GET", "deliveries?status=failed&bucket=pics&event=OBJECT_CREATED_PUT&key=k&limit=5", "secret")
		if err := json.Unmarshal([]byte(body), &list); err != nil || status != 200 || time.Now().After(deadline) {
			t.Fatalf("got %d %s", status, body)
		}
	}
	id := list.Deliveries[0].ID
	for _, tt := range []struct {
		method, path, secret string
		want                 int
	}{
		{"GET", "deliveries/" + id, "secret", 200}, {"POST", "deliveries/" + id + "/replay", "secret", 202},
		{"GET", "deliveries", "wrong", 401}, {"POST", "deliveries/" + id + "/replay", "", 401},
		{"GET", "deliveries/none", "secret", 404}, {"POST", "deliveries/none/replay", "secret", 404}, {"GET", "other", "secret", 404}, {"DELETE", "deliveries", "secret", 404},
		{"GET", "deliveries?status=lost", "secret", 400}, {"GET", "deliveries?limit=0", "secret", 400}, {"GET", "deliveries?sort=a", "secret", 400},
	} {
		if status, body := call(tt.method, tt.path, tt.secret); status != tt.want {
			t.Errorf("%s %s: got %d %s", tt.method, tt.path, status, body)
		}
	}
}
