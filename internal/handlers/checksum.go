package handlers

import (
	"bytes"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/base64"
	"hash"
	"hash/crc32"
	"hash/crc64"
	"net/http"
	"strings"

	"github.com/bobbysciacchitano/housecat/internal/s3err"
)

// checksums are those that an upload can come with, by the end of their header's name.
var checksums = map[string]func() hash.Hash{
	"Crc32":     func() hash.Hash { return crc32.NewIEEE() },
	"Crc32c":    func() hash.Hash { return crc32.New(crc32.MakeTable(crc32.Castagnoli)) },
	"Crc64nvme": func() hash.Hash { return crc64.New(crc64.MakeTable(0x9a6c9329ac4bc9b5)) },
	"Sha1":      sha1.New,
	"Sha256":    sha256.New,
	"Sha512":    sha512.New,
}

const checksumPrefix = "X-Amz-Checksum-"

// checksum works one out as it is written to, if the upload has one.
type checksum struct {
	name, value string
	sum         hash.Hash
	md5         []byte
}

func newChecksum(h http.Header) (*checksum, error) {
	c := &checksum{}
	if value := h.Get("Content-Md5"); value != "" {
		var err error
		if c.md5, err = base64.StdEncoding.DecodeString(value); err != nil || len(c.md5) != 16 {
			return nil, s3err.InvalidDigest
		}
	}
	trailer := http.CanonicalHeaderKey(strings.TrimSpace(h.Get("X-Amz-Trailer")))
	for name, start := range checksums {
		if value := h.Get(checksumPrefix + name); value != "" || trailer == checksumPrefix+name {
			if c.name != "" {
				return nil, s3err.InvalidRequest.With("Expecting a single x-amz-checksum- header.")
			}
			c.name, c.value, c.sum = checksumPrefix+name, value, start()
		}
	}
	// One that can't be checked is refused, so that a wrong one isn't taken for right.
	for name := range h {
		kind, found := strings.CutPrefix(name, checksumPrefix)
		if found && checksums[kind] == nil && kind != "Mode" && kind != "Algorithm" && kind != "Type" {
			return nil, s3err.NotImplemented.With(name + " isn't emulated.")
		}
	}
	if kind, found := strings.CutPrefix(trailer, checksumPrefix); found && checksums[kind] == nil {
		return nil, s3err.NotImplemented.With(trailer + " isn't emulated.")
	}
	return c, nil
}

func (c *checksum) Write(p []byte) (int, error) {
	if c.sum == nil {
		return len(p), nil
	}
	return c.sum.Write(p)
}

// check is once everything is written, as a trailer comes last.
func (c *checksum) check(md5 []byte, trailer http.Header) error {
	if c.md5 != nil && !bytes.Equal(c.md5, md5) {
		return s3err.BadDigest
	}
	if c.sum == nil {
		return nil
	}
	if c.value == "" {
		c.value = trailer.Get(c.name)
	}
	if c.value != base64.StdEncoding.EncodeToString(c.sum.Sum(nil)) {
		return s3err.BadDigest
	}
	return nil
}

func (c checksum) answer(h http.Header) {
	if c.name != "" {
		h.Set(c.name, c.value)
		h.Set("X-Amz-Checksum-Type", "FULL_OBJECT")
	}
}
