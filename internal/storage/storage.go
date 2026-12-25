// Package storage keeps buckets and objects in a directory. Every object's details are in memory too, as this is only for local use, and
// what is on disk is there to survive a restart.
//
//	buckets/<name>/bucket.json          the bucket
//	buckets/<name>/objects/<hash>.json  an object's details, by the hash of its key, as a key can be what a file's name can't
//	uploads/<id>.json                   a multipart upload that isn't finished
//	lock                                held by the emulator that is using the directory
//	blobs/<id>                          the bytes of an object or a part. They never change: replacing an object makes another
package storage

import (
	"crypto/md5"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"maps"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/bobbysciacchitano/housecat/internal/s3err"
)

// Object is an object's details. Its maps are never changed once it is saved.
type Object struct {
	Key          string            `json:"key"`
	Size         int64             `json:"size"`
	ETag         string            `json:"etag"` // without quotes
	LastModified time.Time         `json:"lastModified"`
	Headers      map[string]string `json:"headers,omitempty"`  // such as Content-Type, to answer with
	Metadata     map[string]string `json:"metadata,omitempty"` // without x-amz-meta-
	Tags         map[string]string `json:"tags,omitempty"`
	ACL          string            `json:"acl,omitempty"` // as its bucket's, if blank
	StorageClass string            `json:"storageClass"`
	// Checksum is the one that it was uploaded with, by its header's name.
	ChecksumName string `json:"checksumName,omitempty"`
	Checksum     string `json:"checksum,omitempty"`
	// Parts are the sizes of what it was uploaded in, if it was in parts.
	Parts []int64 `json:"parts,omitempty"`
	Blob  string  `json:"blob"`
}

// Bucket is a bucket's details.
type Bucket struct {
	Name    string            `json:"name"`
	Created time.Time         `json:"created"`
	ACL     string            `json:"acl,omitempty"`
	Tags    map[string]string `json:"tags,omitempty"`
	CORS    []CORSRule        `json:"cors,omitempty"`
}

// CORSRule is who can use a bucket from a browser. It is as S3's XML has it.
type CORSRule struct {
	ID             string   `xml:"ID,omitempty" json:"id,omitempty"`
	AllowedOrigins []string `xml:"AllowedOrigin" json:"allowedOrigins"`
	AllowedMethods []string `xml:"AllowedMethod" json:"allowedMethods"`
	AllowedHeaders []string `xml:"AllowedHeader" json:"allowedHeaders,omitempty"`
	ExposeHeaders  []string `xml:"ExposeHeader" json:"exposeHeaders,omitempty"`
	MaxAgeSeconds  int      `xml:"MaxAgeSeconds,omitempty" json:"maxAgeSeconds,omitempty"`
}

type bucket struct {
	Bucket
	objects map[string]Object
	keys    []string // sorted
}

// Store is every bucket.
type Store struct {
	dir     string
	lock    *os.File
	mu      sync.RWMutex
	buckets map[string]*bucket
	uploads map[string]*upload
}

// ErrInUse is another emulator having the directory open.
var ErrInUse = errors.New("another emulator is using it")

// Open reads what is in a directory, which it makes if it isn't there. Nothing else can open it until the store is closed.
func Open(dir string) (*Store, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	held, err := lock(filepath.Join(dir, "lock"))
	if err != nil {
		return nil, err
	}
	s := &Store{dir: dir, lock: held, buckets: map[string]*bucket{}, uploads: map[string]*upload{}}
	if err := s.load(); err != nil {
		return nil, errors.Join(err, s.Close())
	}
	return s, nil
}

// Close lets another emulator open the directory.
func (s *Store) Close() error { return s.lock.Close() }

func (s *Store) load() error {
	dir := s.dir
	for _, d := range []string{"buckets", "uploads", "blobs"} {
		if err := os.MkdirAll(filepath.Join(dir, d), 0o700); err != nil {
			return err
		}
	}
	used := map[string]bool{}
	dirs, err := os.ReadDir(filepath.Join(dir, "buckets"))
	if err != nil {
		return err
	}
	for _, d := range dirs {
		b := &bucket{objects: map[string]Object{}}
		err := readJSON(filepath.Join(s.bucketDir(d.Name()), "bucket.json"), &b.Bucket)
		if errors.Is(err, fs.ErrNotExist) {
			continue // It stopped while making or deleting it.
		}
		if err != nil {
			return err
		}
		if err := readAll(filepath.Join(s.bucketDir(d.Name()), "objects"), func(o Object) {
			b.objects[o.Key] = o
			used[o.Blob] = true
		}); err != nil {
			return err
		}
		b.keys = slices.Sorted(maps.Keys(b.objects))
		s.buckets[b.Name] = b
	}
	if err := readAll(filepath.Join(dir, "uploads"), func(u Upload) {
		s.uploads[u.ID] = &upload{Upload: u}
		for _, p := range u.Parts {
			used[p.Blob] = true
		}
	}); err != nil {
		return err
	}
	blobs, err := os.ReadDir(filepath.Join(dir, "blobs"))
	if err != nil {
		return err
	}
	for _, b := range blobs {
		if !used[b.Name()] { // from an upload that it stopped in the middle of
			s.Discard(b.Name())
		}
	}
	return nil
}

func readAll[T any](dir string, each func(T)) error {
	files, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, f := range files {
		if filepath.Ext(f.Name()) != ".json" {
			continue
		}
		var v T
		if err := readJSON(filepath.Join(dir, f.Name()), &v); err != nil {
			return err
		}
		each(v)
	}
	return nil
}

func readJSON(path string, v any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	return nil
}

// writeJSON replaces a file whole, or not at all.
func writeJSON(path string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if err := os.WriteFile(path+".tmp", data, 0o600); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

func (s *Store) bucketDir(name string) string { return filepath.Join(s.dir, "buckets", name) }

func (s *Store) objectPath(bucket, key string) string {
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(s.bucketDir(bucket), "objects", hex.EncodeToString(sum[:])+".json")
}

func (s *Store) blobPath(id string) string { return filepath.Join(s.dir, "blobs", id) }

// Staged is bytes that are saved, and not yet an object's.
type Staged struct {
	Blob string
	Size int64
	MD5  []byte
}

// ETag is what S3 gives an object that is uploaded in one.
func (s Staged) ETag() string { return hex.EncodeToString(s.MD5) }

// Stage saves bytes for Put or PutPart. Discard them if they come to nothing.
func (s *Store) Stage(r io.Reader) (Staged, error) {
	id := rand.Text()
	f, err := os.OpenFile(s.blobPath(id), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return Staged{}, err
	}
	sum := md5.New()
	n, err := io.Copy(io.MultiWriter(f, sum), r)
	if err = errors.Join(err, f.Close()); err != nil {
		s.Discard(id)
		return Staged{}, err
	}
	return Staged{Blob: id, Size: n, MD5: sum.Sum(nil)}, nil
}

// Discard deletes bytes that nothing has.
func (s *Store) Discard(blob string) {
	if blob == "" {
		return
	}
	if err := os.Remove(s.blobPath(blob)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		slog.Warn("couldn't delete a blob", "blob", blob, "error", err)
	}
}

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

// CreateBucket makes an empty one.
func (s *Store) CreateBucket(name, acl string) error {
	// health is where the emulator says that it is up.
	if !bucketName.MatchString(name) || strings.Contains(name, "..") || net.ParseIP(name) != nil || name == "health" {
		return s3err.InvalidBucketName
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.buckets[name] != nil {
		return s3err.BucketAlreadyOwned
	}
	b := &bucket{Bucket: Bucket{Name: name, Created: now(), ACL: acl}, objects: map[string]Object{}}
	if err := os.MkdirAll(filepath.Join(s.bucketDir(name), "objects"), 0o700); err != nil {
		return err
	}
	if err := writeJSON(filepath.Join(s.bucketDir(name), "bucket.json"), b.Bucket); err != nil {
		return err
	}
	s.buckets[name] = b
	return nil
}

// DeleteBucket deletes one with no objects, and any uploads to it that aren't finished.
func (s *Store) DeleteBucket(name string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(name)
	if err != nil {
		return err
	}
	if len(b.keys) > 0 {
		return s3err.BucketNotEmpty
	}
	if err := os.RemoveAll(s.bucketDir(name)); err != nil {
		return err
	}
	for id, u := range s.uploads {
		if u.Bucket == name {
			s.dropUpload(id, u)
		}
	}
	delete(s.buckets, name)
	return nil
}

// Buckets is all of them, by name.
func (s *Store) Buckets() []Bucket {
	s.mu.RLock()
	defer s.mu.RUnlock()
	var all []Bucket
	for _, name := range slices.Sorted(maps.Keys(s.buckets)) {
		all = append(all, s.buckets[name].Bucket)
	}
	return all
}

// Bucket is one bucket.
func (s *Store) Bucket(name string) (Bucket, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := s.bucket(name)
	if err != nil {
		return Bucket{}, err
	}
	return b.Bucket, nil
}

// UpdateBucket changes a bucket's details. change replaces a map or list, and never changes one.
func (s *Store) UpdateBucket(name string, change func(*Bucket)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(name)
	if err != nil {
		return err
	}
	changed := b.Bucket
	change(&changed)
	if err := writeJSON(filepath.Join(s.bucketDir(name), "bucket.json"), changed); err != nil {
		return err
	}
	b.Bucket = changed
	return nil
}

// bucket needs the lock.
func (s *Store) bucket(name string) (*bucket, error) {
	if b := s.buckets[name]; b != nil {
		return b, nil
	}
	return nil, s3err.NoSuchBucket
}

func now() time.Time { return time.Now().UTC().Truncate(time.Millisecond) }
