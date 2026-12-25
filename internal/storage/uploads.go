package storage

import (
	"cmp"
	"crypto/md5"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bobbysciacchitano/housecat/internal/s3err"
)

// minPart is the least that every part but the last can be.
const minPart = 5 << 20

// Upload is an object that is being uploaded in parts.
type Upload struct {
	ID        string       `json:"id"`
	Bucket    string       `json:"bucket"`
	Initiated time.Time    `json:"initiated"`
	Object    Object       `json:"object"` // what it will be, without its bytes
	Parts     map[int]Part `json:"parts"`
}

// Part is one of them.
type Part struct {
	Number       int       `json:"number"`
	Size         int64     `json:"size"`
	ETag         string    `json:"etag"`
	LastModified time.Time `json:"lastModified"`
	Blob         string    `json:"blob"`
}

// upload has a lock of its own, so that its parts stay while they are put together. It is taken before the store's.
type upload struct {
	Upload
	mu   sync.Mutex
	done bool
}

func (s *Store) uploadPath(id string) string { return filepath.Join(s.dir, "uploads", id+".json") }

// CreateUpload starts one.
func (s *Store) CreateUpload(bucket string, o Object) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, err := s.bucket(bucket); err != nil {
		return "", err
	}
	u := &upload{Upload: Upload{ID: rand.Text(), Bucket: bucket, Initiated: now(), Object: o, Parts: map[int]Part{}}}
	if err := writeJSON(s.uploadPath(u.ID), u.Upload); err != nil {
		return "", err
	}
	s.uploads[u.ID] = u
	return u.ID, nil
}

// upload is one, locked, for the caller to unlock.
func (s *Store) upload(bucket, key, id string) (*upload, error) {
	s.mu.RLock()
	_, err := s.bucket(bucket)
	u := s.uploads[id]
	s.mu.RUnlock()
	if err != nil {
		return nil, err
	}
	if u == nil || u.Bucket != bucket || u.Object.Key != key {
		return nil, s3err.NoSuchUpload
	}
	u.mu.Lock()
	if u.done {
		u.mu.Unlock()
		return nil, s3err.NoSuchUpload
	}
	return u, nil
}

// Upload is one and its parts so far.
func (s *Store) Upload(bucket, key, id string) (Upload, error) {
	u, err := s.upload(bucket, key, id)
	if err != nil {
		return Upload{}, err
	}
	defer u.mu.Unlock()
	copied := u.Upload
	copied.Parts = maps.Clone(u.Parts)
	return copied, nil
}

// PutPart makes staged bytes a part, in place of any with its number. If it fails, the bytes are discarded.
func (s *Store) PutPart(bucket, key, id string, number int, staged Staged) (Part, error) {
	u, err := s.upload(bucket, key, id)
	if err != nil {
		s.Discard(staged.Blob)
		return Part{}, err
	}
	defer u.mu.Unlock()
	old := u.Parts[number]
	p := Part{Number: number, Size: staged.Size, ETag: staged.ETag(), LastModified: now(), Blob: staged.Blob}
	changed := u.Upload
	changed.Parts = maps.Clone(u.Parts)
	changed.Parts[number] = p
	if err := writeJSON(s.uploadPath(id), changed); err != nil {
		s.Discard(staged.Blob)
		return Part{}, err
	}
	u.Parts = changed.Parts
	s.Discard(old.Blob)
	return p, nil
}

// AbortUpload deletes one and its parts.
func (s *Store) AbortUpload(bucket, key, id string) error {
	u, err := s.upload(bucket, key, id)
	if err != nil {
		return err
	}
	defer u.mu.Unlock()
	s.finish(u)
	return nil
}

// finish needs the upload's lock.
func (s *Store) finish(u *upload) {
	u.done = true
	s.mu.Lock()
	defer s.mu.Unlock()
	s.dropUpload(u.ID, u)
}

// dropUpload needs the store's lock.
func (s *Store) dropUpload(id string, u *upload) {
	delete(s.uploads, id)
	if err := os.Remove(s.uploadPath(id)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		slog.Warn("couldn't delete an upload", "upload", id, "error", err)
	}
	for _, p := range u.Parts {
		s.Discard(p.Blob)
	}
}

// Chosen is a part to finish an upload with.
type Chosen struct {
	Number int
	ETag   string
}

// CompleteUpload puts parts together into an object, if the conditions hold. If it fails, the upload is still there.
func (s *Store) CompleteUpload(bucket, key, id string, chosen []Chosen, c Conditions) (Object, error) {
	u, err := s.upload(bucket, key, id)
	if err != nil {
		return Object{}, err
	}
	defer u.mu.Unlock()
	o := u.Object
	sums := md5.New()
	var blobs []string
	for i := 1; i < len(chosen); i++ {
		if chosen[i].Number <= chosen[i-1].Number {
			return Object{}, s3err.InvalidPartOrder
		}
	}
	for i, want := range chosen {
		p, ok := u.Parts[want.Number]
		if !ok || strings.Trim(want.ETag, `"`) != p.ETag {
			return Object{}, s3err.InvalidPart
		}
		if i < len(chosen)-1 && p.Size < minPart {
			return Object{}, s3err.EntityTooSmall
		}
		sum, err := hex.DecodeString(p.ETag)
		if err != nil {
			return Object{}, err
		}
		sums.Write(sum)
		blobs, o.Parts = append(blobs, p.Blob), append(o.Parts, p.Size)
	}
	parts := &partsReader{store: s, blobs: blobs}
	staged, err := s.Stage(parts)
	if err = errors.Join(err, parts.Close()); err != nil {
		s.Discard(staged.Blob)
		return Object{}, err
	}
	o.Blob, o.Size, o.ETag = staged.Blob, staged.Size, fmt.Sprintf("%x-%d", sums.Sum(nil), len(chosen))
	if o, err = s.Put(bucket, o, c); err != nil {
		return Object{}, err
	}
	s.finish(u)
	return o, nil
}

// partsReader reads blobs one after another, with only one open, as there can be 10,000.
type partsReader struct {
	store *Store
	blobs []string
	open  *os.File
}

func (r *partsReader) Read(p []byte) (int, error) {
	for {
		if r.open == nil {
			if len(r.blobs) == 0 {
				return 0, io.EOF
			}
			f, err := os.Open(r.store.blobPath(r.blobs[0]))
			if err != nil {
				return 0, err
			}
			r.open, r.blobs = f, r.blobs[1:]
		}
		n, err := r.open.Read(p)
		if errors.Is(err, io.EOF) {
			err = r.Close()
		}
		if n > 0 || err != nil {
			return n, err
		}
	}
}

func (r *partsReader) Close() error {
	if r.open == nil {
		return nil
	}
	f := r.open
	r.open = nil
	return f.Close()
}

// Uploads is every one to a bucket whose key starts with prefix, by key and then age, without its parts.
func (s *Store) Uploads(bucket, prefix string) ([]Upload, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if _, err := s.bucket(bucket); err != nil {
		return nil, err
	}
	var all []Upload
	for _, u := range s.uploads {
		if u.Bucket == bucket && strings.HasPrefix(u.Object.Key, prefix) {
			all = append(all, Upload{ID: u.ID, Bucket: u.Bucket, Initiated: u.Initiated, Object: u.Object})
		}
	}
	slices.SortFunc(all, func(a, b Upload) int {
		return cmp.Or(cmp.Compare(a.Object.Key, b.Object.Key), a.Initiated.Compare(b.Initiated), cmp.Compare(a.ID, b.ID))
	})
	return all, nil
}
