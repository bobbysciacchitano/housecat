package sigv4

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/bobbysciacchitano/housecat/internal/s3err"
)

// signer signs each chunk with the signature of the one before, and the first with the request's.
type signer struct {
	key                []byte
	stamp, scope, last string
}

func (s *signer) check(kind, hashes, signature string) error {
	if !same(s.key, algorithm+"-"+kind+"\n"+s.stamp+"\n"+s.scope+"\n"+s.last+"\n"+hashes, signature) {
		return s3err.SignatureDoesNotMatch
	}
	s.last = signature
	return nil
}

// chunked reads a body that is sent as aws-chunked: each chunk after its size, then any trailers.
type chunked struct {
	from    io.Closer
	r       *bufio.Reader
	sign    *signer // nil if the chunks aren't signed
	trailer http.Header
	total   int64 // how much there is still to come of everything
	left    int64 // and of this chunk
	sum     hash.Hash
	expect  string // this chunk's signature
	err     error
}

func newChunked(from io.ReadCloser, total int64) *chunked {
	return &chunked{from: from, r: bufio.NewReader(from), trailer: http.Header{}, total: total, sum: sha256.New()}
}

func (c *chunked) Close() error { return c.from.Close() }

func (c *chunked) Read(p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	if c.err == nil && c.left == 0 {
		c.err = c.next()
	}
	if c.err != nil {
		return 0, c.err
	}
	n, err := c.r.Read(p[:min(int64(len(p)), c.left)])
	c.left -= int64(n)
	c.total -= int64(n)
	if c.sign != nil {
		c.sum.Write(p[:n])
	}
	if err != nil {
		c.err = s3err.IncompleteBody
	} else if c.left == 0 {
		c.err = c.end()
	}
	return n, c.err
}

// next reads a chunk's size, or what comes after the last one, which has none. It is then io.EOF.
func (c *chunked) next() error {
	line, err := c.line()
	if err != nil {
		return s3err.IncompleteBody // An io.EOF here is a body that was cut off, not one that is whole.
	}
	digits, extension, _ := strings.Cut(line, ";")
	c.left, err = strconv.ParseInt(digits, 16, 64)
	if err != nil || c.left < 0 || c.left > c.total {
		return s3err.IncompleteBody.With("The body isn't as aws-chunked and x-amz-decoded-content-length say.")
	}
	c.expect = strings.TrimPrefix(extension, "chunk-signature=")
	c.sum.Reset()
	if c.left > 0 {
		return nil
	}
	if c.total != 0 {
		return s3err.IncompleteBody
	}
	if err := c.verify(); err != nil {
		return err
	}
	return c.trailers()
}

// end is after a chunk's bytes.
func (c *chunked) end() error {
	if line, err := c.line(); err != nil || line != "" {
		return s3err.IncompleteBody
	}
	return c.verify()
}

func (c *chunked) verify() error {
	if c.sign == nil {
		return nil
	}
	return c.sign.check("PAYLOAD", hashed("")+"\n"+hex.EncodeToString(c.sum.Sum(nil)), c.expect)
}

func (c *chunked) trailers() error {
	var signed strings.Builder
	signature := ""
	for {
		line, err := c.line()
		if errors.Is(err, io.EOF) || (err == nil && line == "") {
			break // Some leave out the last line.
		}
		if err != nil {
			return err
		}
		name, value, found := strings.Cut(line, ":")
		if !found {
			return s3err.IncompleteBody.With("A trailer can't be read.")
		}
		name, value = strings.ToLower(strings.TrimSpace(name)), strings.TrimSpace(value)
		if name == "x-amz-trailer-signature" {
			signature = value
			continue
		}
		c.trailer.Add(name, value)
		signed.WriteString(name + ":" + value + "\n")
	}
	if c.sign != nil && signed.Len() > 0 {
		if err := c.sign.check("TRAILER", hashed(signed.String()), signature); err != nil {
			return err
		}
	}
	return io.EOF
}

// line is the next, without its end. It is io.EOF only if there is nothing at all.
func (c *chunked) line() (string, error) {
	line, err := c.r.ReadSlice('\n')
	if errors.Is(err, io.EOF) && len(line) == 0 {
		return "", io.EOF
	}
	if err != nil {
		return "", s3err.IncompleteBody
	}
	return strings.TrimRight(string(line), "\r\n"), nil
}
