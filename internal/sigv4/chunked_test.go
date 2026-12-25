package sigv4

import (
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/bobbysciacchitano/housecat/internal/s3err"
)

// The example in AWS's documentation of signed chunks: 65 KB of the letter a, sent as 64 KB and 1 KB.
const (
	seed   = "4f232c4386841ef735655705268965c44a0e4690baa4adea153f7db9fa80a0a9"
	first  = "ad80c730a21e5b8d04586a2213dd63b9a0e99e0e2307b0ade35a65485a288648"
	second = "0055627c9e194cb4542bae2aa5492e3c1575bbb81b612b7d234b86a503ef5497"
	last   = "b6c6ea8a5354eaf15b3cb7646744f4275b71ea724fed81ceb9323e279d449df9"
)

func example() string {
	return "10000;chunk-signature=" + first + "\r\n" + strings.Repeat("a", 65536) + "\r\n" +
		"400;chunk-signature=" + second + "\r\n" + strings.Repeat("a", 1024) + "\r\n" +
		"0;chunk-signature=" + last + "\r\n\r\n"
}

func TestSignedChunks(t *testing.T) {
	v := Verifier{"AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"}
	s := scope{"20130524", "us-east-1", "s3"}
	whole := example()
	tests := map[string]struct {
		body string
		want error
	}{
		"whole":                      {whole, nil},
		"a changed byte":             {strings.Replace(whole, "aaa", "aba", 1), s3err.SignatureDoesNotMatch},
		"a changed signature":        {strings.Replace(whole, last, first, 1), s3err.SignatureDoesNotMatch},
		"cut off in a chunk":         {whole[:100], s3err.IncompleteBody},
		"cut off between chunks":     {whole[:strings.Index(whole, "400;")], s3err.IncompleteBody},
		"without its last chunk":     {whole[:strings.LastIndex(whole, "0;")], s3err.IncompleteBody},
		"a size that isn't a number": {"zz\r\n", s3err.IncompleteBody},
		"more than it says":          {"fffffff\r\n", s3err.IncompleteBody},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			c := newChunked(io.NopCloser(strings.NewReader(tt.body)), 66560)
			c.sign = &signer{key: v.key(s), stamp: "20130524T000000Z", scope: s.String(), last: seed}
			got, err := io.ReadAll(c)
			if !errors.Is(err, tt.want) {
				t.Fatalf("got error %v, want %v", err, tt.want)
			}
			if tt.want == nil && string(got) != strings.Repeat("a", 66560) {
				t.Errorf("got %d bytes", len(got))
			}
		})
	}
}

func TestUnsignedChunksWithATrailer(t *testing.T) {
	c := newChunked(io.NopCloser(strings.NewReader("5\r\nhello\r\n0\r\nx-amz-checksum-crc32:NhCmhg==\r\n\r\n")), 5)
	got, err := io.ReadAll(c)
	if err != nil || string(got) != "hello" || c.trailer.Get("x-amz-checksum-crc32") != "NhCmhg==" {
		t.Errorf("got %q, %v, %v", got, c.trailer, err)
	}
}

func TestCanonicalQuery(t *testing.T) {
	got := canonicalQuery(map[string][]string{"a": {"2", "1"}, "a-b": {"é /"}, "acl": {""}})
	if want := "a=1&a=2&a-b=%C3%A9%20%2F&acl="; got != want {
		t.Errorf("got %s, want %s", got, want)
	}
}
