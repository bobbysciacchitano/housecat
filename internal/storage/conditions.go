package storage

import (
	"strings"
	"time"

	"github.com/bobbysciacchitano/housecat/internal/s3err"
)

// Conditions are what has to be true of an object, as HTTP's headers of the same names have them. Blank ones always hold.
type Conditions struct {
	IfMatch, IfNoneMatch               string
	IfModifiedSince, IfUnmodifiedSince time.Time
}

// write is whether to change what is at a key.
func (c Conditions) write(o Object, exists bool) error {
	if !exists {
		if c.IfMatch != "" {
			return s3err.NoSuchKey
		}
		return nil
	}
	if (c.IfMatch != "" && !matches(c.IfMatch, o.ETag)) || (c.IfNoneMatch != "" && matches(c.IfNoneMatch, o.ETag)) ||
		(!c.IfModifiedSince.IsZero() && !modified(o, c.IfModifiedSince)) || (!c.IfUnmodifiedSince.IsZero() && modified(o, c.IfUnmodifiedSince)) {
		return s3err.PreconditionFailed
	}
	return nil
}

// Read is whether to answer with an object. One on its ETag is instead of the one on its date.
func (c Conditions) Read(o Object) error {
	if c.IfMatch != "" {
		if !matches(c.IfMatch, o.ETag) {
			return s3err.PreconditionFailed
		}
	} else if !c.IfUnmodifiedSince.IsZero() && modified(o, c.IfUnmodifiedSince) {
		return s3err.PreconditionFailed
	}
	if c.IfNoneMatch != "" {
		if matches(c.IfNoneMatch, o.ETag) {
			return s3err.NotModified
		}
	} else if !c.IfModifiedSince.IsZero() && !modified(o, c.IfModifiedSince) {
		return s3err.NotModified
	}
	return nil
}

// modified is by the second, as that is all that the headers have.
func modified(o Object, since time.Time) bool {
	return o.LastModified.Truncate(time.Second).After(since)
}

func matches(header, etag string) bool {
	for want := range strings.SplitSeq(header, ",") {
		want = strings.TrimPrefix(strings.TrimSpace(want), "W/")
		if want == "*" || strings.Trim(want, `"`) == etag {
			return true
		}
	}
	return false
}
