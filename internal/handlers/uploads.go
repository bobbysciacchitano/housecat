package handlers

import (
	"cmp"
	"encoding/xml"
	"io"
	"net/http"
	"slices"
	"strconv"

	"github.com/bobbysciacchitano/housecat/internal/notifications"
	"github.com/bobbysciacchitano/housecat/internal/s3err"
	"github.com/bobbysciacchitano/housecat/internal/storage"
)

const maxParts = 10000

func (s *server) createUpload(q *request) error {
	o, err := described(q.key, q.r.Header)
	if err != nil {
		return err
	}
	id, err := s.Store.CreateUpload(q.bucket, o)
	if err != nil {
		return err
	}
	return q.xml(http.StatusOK, struct {
		XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
		XMLNS    string   `xml:"xmlns,attr"`
		Bucket   string
		Key      string
		UploadID string `xml:"UploadId"`
	}{XMLNS: namespace, Bucket: q.bucket, Key: q.key, UploadID: id})
}

// uploadPart is UploadPart, and UploadPartCopy if it has a source.
func (s *server) uploadPart(q *request) error {
	id := q.query.Get("uploadId")
	number, err := strconv.Atoi(q.query.Get("partNumber"))
	if err != nil || number < 1 || number > maxParts {
		return s3err.InvalidArgument.With("Part number must be an integer between 1 and 10000, inclusive.")
	}
	if _, err := s.Store.Upload(q.bucket, q.key, id); err != nil {
		return err // before the body is read
	}
	if q.r.Header.Get("X-Amz-Copy-Source") != "" {
		return s.copyPart(q, id, number)
	}
	staged, sum, err := s.receive(q)
	if err != nil {
		return err
	}
	p, err := s.Store.PutPart(q.bucket, q.key, id, number, staged)
	if err != nil {
		return err
	}
	q.w.Header().Set("ETag", quote(p.ETag))
	sum.answer(q.w.Header())
	return q.empty(http.StatusOK)
}

func (s *server) copyPart(q *request, id string, number int) error {
	_, source, f, err := s.openSource(q)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	start, length := int64(0), source.Size
	if header := q.r.Header.Get("X-Amz-Copy-Source-Range"); header != "" {
		var partial bool
		if start, length, partial, err = parseRange(header, source.Size); err != nil || !partial {
			return s3err.InvalidArgument.With("The x-amz-copy-source-range value must be of the form bytes=first-last, and in the source object.")
		}
	}
	if length > maxUpload {
		return s3err.EntityTooLarge
	}
	if _, err := f.Seek(start, io.SeekStart); err != nil {
		return err
	}
	staged, err := s.Store.Stage(io.LimitReader(f, length))
	if err != nil {
		return err
	}
	p, err := s.Store.PutPart(q.bucket, q.key, id, number, staged)
	if err != nil {
		return err
	}
	return q.xml(http.StatusOK, struct {
		XMLName      xml.Name `xml:"CopyPartResult"`
		XMLNS        string   `xml:"xmlns,attr"`
		LastModified string
		ETag         string
	}{XMLNS: namespace, LastModified: p.LastModified.Format(timeFormat), ETag: quote(p.ETag)})
}

func (s *server) completeUpload(q *request) error {
	var sent struct {
		XMLName xml.Name `xml:"CompleteMultipartUpload"`
		Parts   []struct {
			PartNumber int
			ETag       string
		} `xml:"Part"`
	}
	if err := q.readXML(&sent); err != nil {
		return err
	}
	if len(sent.Parts) == 0 || len(sent.Parts) > maxParts {
		return s3err.MalformedXML
	}
	var chosen []storage.Chosen
	for _, p := range sent.Parts {
		chosen = append(chosen, storage.Chosen{Number: p.PartNumber, ETag: p.ETag})
	}
	o, err := s.Store.CompleteUpload(q.bucket, q.key, q.query.Get("uploadId"), chosen, conditions(q.r.Header, ""))
	if err != nil {
		return err
	}
	s.publish(notifications.CreatedMultipart, q.bucket, o)
	return q.xml(http.StatusOK, struct {
		XMLName  xml.Name `xml:"CompleteMultipartUploadResult"`
		XMLNS    string   `xml:"xmlns,attr"`
		Location string
		Bucket   string
		Key      string
		ETag     string
	}{XMLNS: namespace, Location: q.address(), Bucket: q.bucket, Key: q.key, ETag: quote(o.ETag)})
}

// address is the URL that was called, without its query.
func (q *request) address() string { return "http://" + q.r.Host + q.r.URL.EscapedPath() }

func (s *server) listParts(q *request) error {
	limit, err := q.limit("max-parts")
	if err != nil {
		return err
	}
	after := 0
	if marker := q.query.Get("part-number-marker"); marker != "" {
		if after, err = strconv.Atoi(marker); err != nil {
			return s3err.InvalidArgument.With("part-number-marker must be a whole number.")
		}
	}
	u, err := s.Store.Upload(q.bucket, q.key, q.query.Get("uploadId"))
	if err != nil {
		return err
	}
	type part struct {
		PartNumber         int
		LastModified, ETag string
		Size               int64
	}
	answer := struct {
		XMLName              xml.Name `xml:"ListPartsResult"`
		XMLNS                string   `xml:"xmlns,attr"`
		Bucket, Key          string
		UploadID             string `xml:"UploadId"`
		StorageClass         string
		PartNumberMarker     int
		NextPartNumberMarker int
		MaxParts             int
		IsTruncated          bool
		Part                 []part
	}{XMLNS: namespace, Bucket: q.bucket, Key: q.key, UploadID: u.ID, StorageClass: u.Object.StorageClass, PartNumberMarker: after, MaxParts: limit}
	var numbers []int
	for n := range u.Parts {
		if n > after {
			numbers = append(numbers, n)
		}
	}
	slices.Sort(numbers)
	if len(numbers) > limit {
		numbers, answer.IsTruncated = numbers[:limit], limit > 0
	}
	for _, n := range numbers {
		p := u.Parts[n]
		answer.Part = append(answer.Part, part{n, p.LastModified.Format(timeFormat), quote(p.ETag), p.Size})
		answer.NextPartNumberMarker = n
	}
	return q.xml(http.StatusOK, answer)
}

func (s *server) listUploads(q *request) error {
	limit, err := q.limit("max-uploads")
	if err != nil {
		return err
	}
	encode, err := q.encoder()
	if err != nil {
		return err
	}
	if q.query.Get("delimiter") != "" {
		return s3err.NotImplemented.With("Listing uploads with a delimiter isn't emulated.")
	}
	prefix, keyMarker, idMarker := q.query.Get("prefix"), q.query.Get("key-marker"), q.query.Get("upload-id-marker")
	uploads, err := s.Store.Uploads(q.bucket, prefix)
	if err != nil {
		return err
	}
	if keyMarker != "" {
		// After every upload of the marker's key, or if it has an ID too, after that one.
		start := slices.IndexFunc(uploads, func(u storage.Upload) bool { return u.Object.Key > keyMarker })
		if start < 0 {
			start = len(uploads)
		}
		if at := slices.IndexFunc(uploads, func(u storage.Upload) bool { return u.Object.Key == keyMarker && u.ID == idMarker }); at >= 0 {
			start = at + 1
		}
		uploads = uploads[start:]
	}
	type entry struct {
		Key          string
		UploadID     string `xml:"UploadId"`
		StorageClass string
		Initiated    string
	}
	answer := struct {
		XMLName            xml.Name `xml:"ListMultipartUploadsResult"`
		XMLNS              string   `xml:"xmlns,attr"`
		Bucket             string
		KeyMarker          string
		UploadIDMarker     string `xml:"UploadIdMarker"`
		NextKeyMarker      string `xml:",omitempty"`
		NextUploadIDMarker string `xml:"NextUploadIdMarker,omitempty"`
		Prefix             string
		EncodingType       string `xml:",omitempty"`
		MaxUploads         int
		IsTruncated        bool
		Upload             []entry
	}{
		XMLNS: namespace, Bucket: q.bucket, KeyMarker: encode(keyMarker), UploadIDMarker: idMarker, Prefix: encode(prefix),
		EncodingType: q.query.Get("encoding-type"), MaxUploads: limit,
	}
	if limit > 0 && len(uploads) > limit {
		last := uploads[limit-1]
		answer.IsTruncated, answer.NextKeyMarker, answer.NextUploadIDMarker = true, encode(last.Object.Key), last.ID
	}
	for _, u := range uploads[:min(limit, len(uploads))] {
		answer.Upload = append(answer.Upload, entry{encode(u.Object.Key), u.ID, cmp.Or(u.Object.StorageClass, "STANDARD"), u.Initiated.Format(timeFormat)})
	}
	return q.xml(http.StatusOK, answer)
}
