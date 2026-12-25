package storage

import (
	"errors"
	"io/fs"
	"os"
	"slices"
	"strings"

	"github.com/bobbysciacchitano/housecat/internal/s3err"
)

// Put makes staged bytes an object, in place of any with its key, if the conditions hold. If it fails, the bytes are discarded.
func (s *Store) Put(bucket string, o Object, c Conditions) (Object, error) {
	saved, err := s.put(bucket, o, c)
	if err != nil {
		s.Discard(o.Blob)
	}
	return saved, err
}

func (s *Store) put(bucket string, o Object, c Conditions) (Object, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return Object{}, err
	}
	old, exists := b.objects[o.Key]
	if err := c.write(old, exists); err != nil {
		return Object{}, err
	}
	o.LastModified = now()
	if err := s.save(b, o); err != nil {
		return Object{}, err
	}
	if exists {
		s.Discard(old.Blob)
	}
	return o, nil
}

// save needs the lock.
func (s *Store) save(b *bucket, o Object) error {
	if err := writeJSON(s.objectPath(b.Name, o.Key), o); err != nil {
		return err
	}
	if at, found := slices.BinarySearch(b.keys, o.Key); !found {
		b.keys = slices.Insert(b.keys, at, o.Key)
	}
	b.objects[o.Key] = o
	return nil
}

// forget needs the lock. It leaves the object's bytes.
func (s *Store) forget(b *bucket, key string) error {
	if err := os.Remove(s.objectPath(b.Name, key)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	if at, found := slices.BinarySearch(b.keys, key); found {
		b.keys = slices.Delete(b.keys, at, at+1)
	}
	delete(b.objects, key)
	return nil
}

// Object is an object's details.
func (s *Store) Object(bucket, key string) (Object, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.object(bucket, key)
}

func (s *Store) object(bucket, key string) (Object, error) {
	b, err := s.bucket(bucket)
	if err != nil {
		return Object{}, err
	}
	o, ok := b.objects[key]
	if !ok {
		return Object{}, s3err.NoSuchKey
	}
	return o, nil
}

// OpenObject is an object with its bytes, for the caller to close. They stay whole if it is replaced or deleted while they are read.
func (s *Store) OpenObject(bucket, key string) (Object, *os.File, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	o, err := s.object(bucket, key)
	if err != nil {
		return Object{}, nil, err
	}
	f, err := os.Open(s.blobPath(o.Blob))
	return o, f, err
}

// UpdateObject changes an object's details, but not when it was modified. change replaces a map, and never changes one.
func (s *Store) UpdateObject(bucket, key string, change func(*Object)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	o, err := s.object(bucket, key)
	if err != nil {
		return err
	}
	change(&o)
	return s.save(s.buckets[bucket], o)
}

// Delete deletes an object if the conditions hold. existed is false, and no error, if there is none.
func (s *Store) Delete(bucket, key string, c Conditions) (o Object, existed bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, err := s.bucket(bucket)
	if err != nil {
		return Object{}, false, err
	}
	o, existed = b.objects[key]
	if err := c.write(o, existed); err != nil || !existed {
		return Object{}, false, err
	}
	if err := s.forget(b, key); err != nil {
		return Object{}, false, err
	}
	s.Discard(o.Blob)
	return o, true, nil
}

// Rename moves an object to another key in its bucket, in place of any that has it, if the conditions on each hold.
func (s *Store) Rename(bucket, from, to string, source, destination Conditions) (Object, error) {
	if from == to {
		return Object{}, s3err.InvalidRequest.With("An object can't be renamed to its own key.")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	o, err := s.object(bucket, from)
	if err != nil {
		return Object{}, err
	}
	b := s.buckets[bucket]
	old, exists := b.objects[to]
	if err := errors.Join(source.write(o, true), destination.write(old, exists)); err != nil {
		return Object{}, err
	}
	o.Key, o.LastModified = to, now()
	if err := s.save(b, o); err != nil {
		return Object{}, err
	}
	if err := s.forget(b, from); err != nil {
		return Object{}, err
	}
	if exists {
		s.Discard(old.Blob)
	}
	return o, nil
}

// Page is some of a bucket's objects.
type Page struct {
	Objects  []Object
	Prefixes []string
	// Next is where the next page starts after, if there is one.
	Next string
}

// List is up to limit objects whose keys start with prefix and come after a key, in order. Those with a delimiter after the prefix are
// one prefix for all that share it.
func (s *Store) List(bucket, prefix, delimiter, after string, limit int) (Page, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, err := s.bucket(bucket)
	if err != nil || limit == 0 {
		return Page{}, err
	}
	var page Page
	var last string
	at, _ := slices.BinarySearch(b.keys, max(prefix, after))
	for _, key := range b.keys[at:] {
		if !strings.HasPrefix(key, prefix) {
			break
		}
		if key == after {
			continue
		}
		shared := ""
		if delimiter != "" {
			if head, _, found := strings.Cut(key[len(prefix):], delimiter); found {
				shared = prefix + head + delimiter
			}
		}
		if shared != "" && (shared == after || shared == last) {
			continue // The page before ended with it, or this one has it.
		}
		if len(page.Objects)+len(page.Prefixes) == limit {
			page.Next = last
			break
		}
		if shared != "" {
			page.Prefixes, last = append(page.Prefixes, shared), shared
		} else {
			page.Objects, last = append(page.Objects, b.objects[key]), key
		}
	}
	return page, nil
}
