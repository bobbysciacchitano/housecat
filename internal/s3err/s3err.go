// Package s3err is the errors that S3 answers with, by the codes that its clients look for.
package s3err

import "net/http"

// Error is one of S3's.
type Error struct {
	Status        int
	Code, Message string
}

func (e *Error) Error() string { return e.Code + ": " + e.Message }

// Is matches on the code, so that one With another message is still the same error.
func (e *Error) Is(target error) bool {
	other, ok := target.(*Error)
	return ok && other.Code == e.Code && other.Status == e.Status
}

// With is the same error with its own message.
func (e *Error) With(message string) *Error {
	return &Error{Status: e.Status, Code: e.Code, Message: message}
}

var (
	AccessDenied            = &Error{http.StatusForbidden, "AccessDenied", "Access Denied."}
	BadDigest               = &Error{http.StatusBadRequest, "BadDigest", "The checksum you specified did not match what we received."}
	BucketAlreadyOwned      = &Error{http.StatusConflict, "BucketAlreadyOwnedByYou", "Your previous request to create the named bucket succeeded and you already own it."}
	BucketNotEmpty          = &Error{http.StatusConflict, "BucketNotEmpty", "The bucket you tried to delete is not empty."}
	EntityTooLarge          = &Error{http.StatusBadRequest, "EntityTooLarge", "Your proposed upload exceeds the maximum allowed size."}
	EntityTooSmall          = &Error{http.StatusBadRequest, "EntityTooSmall", "Your proposed upload is smaller than the minimum allowed size."}
	IncompleteBody          = &Error{http.StatusBadRequest, "IncompleteBody", "You did not provide the number of bytes specified by the Content-Length HTTP header."}
	InternalError           = &Error{http.StatusInternalServerError, "InternalError", "We encountered an internal error. Please try again."}
	InvalidAccessKeyID      = &Error{http.StatusForbidden, "InvalidAccessKeyId", "The access key ID you provided does not exist in our records."}
	InvalidArgument         = &Error{http.StatusBadRequest, "InvalidArgument", "Invalid argument."}
	InvalidBucketName       = &Error{http.StatusBadRequest, "InvalidBucketName", "The specified bucket is not valid."}
	InvalidDigest           = &Error{http.StatusBadRequest, "InvalidDigest", "The Content-MD5 or checksum value that you specified is not valid."}
	InvalidPart             = &Error{http.StatusBadRequest, "InvalidPart", "One or more of the specified parts could not be found, or its ETag did not match."}
	InvalidPartOrder        = &Error{http.StatusBadRequest, "InvalidPartOrder", "The list of parts was not in ascending order."}
	InvalidRange            = &Error{http.StatusRequestedRangeNotSatisfiable, "InvalidRange", "The requested range is not satisfiable."}
	InvalidRequest          = &Error{http.StatusBadRequest, "InvalidRequest", "Invalid request."}
	InvalidStorageClass     = &Error{http.StatusBadRequest, "InvalidStorageClass", "The storage class you specified is not valid."}
	InvalidTag              = &Error{http.StatusBadRequest, "InvalidTag", "The tag provided was not a valid tag."}
	KeyTooLong              = &Error{http.StatusBadRequest, "KeyTooLongError", "Your key is too long."}
	MalformedPOST           = &Error{http.StatusBadRequest, "MalformedPOSTRequest", "The body of your POST request is not well-formed multipart/form-data."}
	MalformedXML            = &Error{http.StatusBadRequest, "MalformedXML", "The XML you provided was not well-formed or did not validate against our published schema."}
	MethodNotAllowed        = &Error{http.StatusMethodNotAllowed, "MethodNotAllowed", "The specified method is not allowed against this resource."}
	MissingContentLength    = &Error{http.StatusLengthRequired, "MissingContentLength", "You must provide the Content-Length HTTP header."}
	NoSuchBucket            = &Error{http.StatusNotFound, "NoSuchBucket", "The specified bucket does not exist."}
	NoSuchCORSConfiguration = &Error{http.StatusNotFound, "NoSuchCORSConfiguration", "The CORS configuration does not exist."}
	NoSuchKey               = &Error{http.StatusNotFound, "NoSuchKey", "The specified key does not exist."}
	NoSuchTagSet            = &Error{http.StatusNotFound, "NoSuchTagSet", "The TagSet does not exist."}
	NoSuchUpload            = &Error{http.StatusNotFound, "NoSuchUpload", "The specified multipart upload does not exist."}
	NotImplemented          = &Error{http.StatusNotImplemented, "NotImplemented", "A header or query you provided implies functionality that is not implemented."}
	NotModified             = &Error{http.StatusNotModified, "NotModified", "Not Modified."}
	PreconditionFailed      = &Error{http.StatusPreconditionFailed, "PreconditionFailed", "At least one of the pre-conditions you specified did not hold."}
	RequestTimeTooSkewed    = &Error{http.StatusForbidden, "RequestTimeTooSkewed", "The difference between the request time and the current time is too large."}
	SHA256Mismatch          = &Error{http.StatusBadRequest, "XAmzContentSHA256Mismatch", "The provided 'x-amz-content-sha256' header does not match what was computed."}
	SignatureDoesNotMatch   = &Error{http.StatusForbidden, "SignatureDoesNotMatch", "The request signature we calculated does not match the signature you provided. Check your key and signing method."}
)
