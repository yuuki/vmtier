package simtest

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // G501: Content-MD5 is the S3 upload-integrity header.
	"encoding/base64"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// S3 is an S3 endpoint in memory for objectstore.S3 clients whose requests a
// Sim schedules. Each task has its own client, with the endpoint that
// Endpoint returns for the task; the endpoint's host tells Transport which
// task sent a request. Every HTTP request of a client is one call of its
// task: it stops before it reaches the endpoint, until the test grants it an
// outcome.
//
// The endpoint has what the archive code uses: objects (PUT, GET with an
// optional range, DELETE) and multipart uploads (create, upload part,
// complete, abort). A request for an upload that does not exist answers
// NoSuchUpload, as S3 does after an abort or a completion.
//
// Outcomes. OK sends the request and returns the response. Fail returns
// ErrInjected and sends nothing. Lost sends the request and, when the
// endpoint accepted it, returns ErrLostReply. Torn applies to an object PUT
// and to a completion: the endpoint stores damaged bytes and answers
// success. Partial applies to an object PUT: the endpoint stores damaged
// bytes and the client receives ErrInjected.
//
// Deadlines. A request whose context ends while it waits for its grant is
// never sent, as a call on the other wrappers. An abort is the exception:
// the client gives the abort that follows a failed request a few seconds,
// and a test's steps are minutes of virtual time apart, so an abort that
// ended with its context could never be granted. An abort waits for its
// grant whatever its context says, unless the context had ended before the
// request was made: it stands for a request that was sent in time and
// answered late. The endpoint's state after it is the one of an
// abort in time; the client may report the deadline's error for it.
//
// The log names the object requests as the Store wrapper does (Put, Get,
// GetRange, Delete), and the multipart requests CreateMultipartUpload,
// UploadPart, CompleteMultipartUpload and AbortMultipartUpload.
type S3 struct {
	sim *Sim

	mu      sync.Mutex
	hosts   map[string]string
	objects map[string][]byte
	uploads map[string]*s3Upload
	next    int
}

type s3Upload struct {
	key   string
	parts map[int][]byte
}

// S3Part is the Arg of an UploadPart call: the part's number and bytes.
type S3Part struct {
	Number int
	Data   []byte
}

// S3Upload is a multipart upload that is neither completed nor aborted.
type S3Upload struct {
	ID    string
	Key   string
	Parts int
}

// s3Bucket is the bucket of every client of the endpoint, and s3Prefix the
// prefix of every object key: a request for a key outside the prefix is
// refused, so that a client which drops its prefix does not pass.
const (
	s3Bucket = "sim"
	s3Prefix = "cold/tier"
)

// S3 returns a new, empty endpoint.
func (s *Sim) S3() *S3 {
	return &S3{sim: s, hosts: map[string]string{}, objects: map[string][]byte{}, uploads: map[string]*s3Upload{}}
}

// Bucket is the bucket that the clients of the endpoint must use.
func (f *S3) Bucket() string { return s3Bucket }

// Prefix is the key prefix that the clients of the endpoint must use. The
// keys of Keys, Object and Uploads, and of the calls in the log, are the
// keys without it.
func (f *S3) Prefix() string { return s3Prefix }

// Endpoint returns the endpoint URL for the client of the task. The host
// name is under prefix, which the test chooses so that it can route the
// requests of several endpoints.
func (f *S3) Endpoint(task, prefix string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	host := fmt.Sprintf("t%d.%s", len(f.hosts), prefix)
	f.hosts[host] = task
	return "http://" + host
}

// Owns reports whether the endpoint gave out the host.
func (f *S3) Owns(host string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.hosts[host]
	return ok
}

// Keys returns the keys of the stored objects, sorted.
func (f *S3) Keys() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	keys := make([]string, 0, len(f.objects))
	for key := range f.objects {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// Object returns the bytes of a stored object. The caller must not change
// them.
func (f *S3) Object(key string) ([]byte, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	data, ok := f.objects[key]
	return data, ok
}

// Uploads returns the open multipart uploads, sorted by ID.
func (f *S3) Uploads() []S3Upload {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]S3Upload, 0, len(f.uploads))
	for id, up := range f.uploads {
		out = append(out, S3Upload{ID: id, Key: up.key, Parts: len(up.parts)})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// s3Request is one parsed request.
type s3Request struct {
	name     string
	key      string
	uploadID string
	part     int
	body     []byte
	header   http.Header
}

// RoundTrip schedules one request of a client. It is the http.RoundTripper
// of the clients' transport.
func (f *S3) RoundTrip(r *http.Request) (*http.Response, error) {
	f.mu.Lock()
	task, ok := f.hosts[r.URL.Host]
	f.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("simtest: no S3 client has the host %q", r.URL.Host)
	}
	req, err := parseS3Request(r)
	if err != nil {
		return nil, err
	}
	op := &Op{Name: req.name, Keys: []string{req.key}}
	ctx := r.Context()
	switch req.name {
	case "Put":
		op.Arg = req.body
	case "UploadPart":
		op.Arg = S3Part{Number: req.part, Data: req.body}
	case "AbortMultipartUpload":
		// See S3: an abort waits for its grant past its deadline. One whose
		// context had ended before it was made is never sent: the client
		// must give its abort a context that outlives the failed attempt.
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ctx = context.WithoutCancel(ctx)
	}
	outcome, err := f.sim.enter(ctx, task, op)
	if err != nil {
		return nil, err
	}
	resp, err := f.grant(r, req, outcome)
	logged := err
	if resp != nil && resp.StatusCode >= 300 {
		logged = errors.New(resp.Header.Get("X-Simtest-Code"))
	}
	f.sim.exit(op, logged)
	return resp, err
}

// grant ends a request with the outcome that the test chose.
func (f *S3) grant(r *http.Request, req s3Request, outcome Outcome) (*http.Response, error) {
	damages := map[Outcome]bool{Torn: req.name == "Put" || req.name == "CompleteMultipartUpload", Partial: req.name == "Put"}
	switch outcome {
	case OK:
		return f.serve(r, req, false), nil
	case Fail:
		return nil, ErrInjected
	case Lost, Partial:
		if outcome == Partial && !damages[outcome] {
			break
		}
		// The client sees the endpoint's own refusal, and an error in
		// place of its success.
		resp := f.serve(r, req, outcome == Partial)
		if resp.StatusCode >= 300 {
			return resp, nil
		}
		if outcome == Lost {
			return nil, ErrLostReply
		}
		return nil, ErrInjected
	case Torn:
		if damages[outcome] {
			return f.serve(r, req, true), nil
		}
	}
	panic(fmt.Sprintf("simtest: outcome %q does not apply to %s", outcome, req.name))
}

// s3Requests names the requests by their method and by the query parameter
// that tells them apart; "x-id" is the parameter of the object requests.
var s3Requests = []struct {
	method, param, value, name string
}{
	{http.MethodPost, "uploads", "", "CreateMultipartUpload"},
	{http.MethodPost, "uploadId", "", "CompleteMultipartUpload"},
	{http.MethodPut, "uploadId", "", "UploadPart"},
	{http.MethodDelete, "uploadId", "", "AbortMultipartUpload"},
	{http.MethodPut, "x-id", "PutObject", "Put"},
	{http.MethodGet, "x-id", "GetObject", "Get"},
	{http.MethodDelete, "x-id", "DeleteObject", "Delete"},
}

func parseS3Request(r *http.Request) (s3Request, error) {
	key, ok := strings.CutPrefix(r.URL.Path, "/"+s3Bucket+"/"+s3Prefix+"/")
	if !ok || key == "" {
		return s3Request{}, fmt.Errorf("simtest: S3 request outside the bucket and the prefix: %s", r.URL.Path)
	}
	req := s3Request{key: key, header: r.Header}
	if r.Body != nil {
		body, err := io.ReadAll(r.Body)
		r.Body.Close()
		if err != nil {
			return s3Request{}, err
		}
		req.body = body
	}
	q := r.URL.Query()
	req.uploadID = q.Get("uploadId")
	for _, known := range s3Requests {
		if r.Method != known.method || !q.Has(known.param) || (known.value != "" && (q.Get(known.param) != known.value || len(q) != 1)) {
			continue
		}
		req.name = known.name
		break
	}
	switch req.name {
	case "":
		return s3Request{}, fmt.Errorf("simtest: unsupported S3 request %s %s", r.Method, r.URL.RequestURI())
	case "UploadPart":
		part, err := strconv.Atoi(q.Get("partNumber"))
		if err != nil || part < 1 {
			return s3Request{}, fmt.Errorf("simtest: invalid part number %q", q.Get("partNumber"))
		}
		req.part = part
	case "Get":
		if r.Header.Get("Range") != "" {
			req.name = "GetRange"
		}
	}
	return req, nil
}

// serve applies the request to the endpoint. damage makes a PUT or a
// completion store damaged bytes.
func (f *S3) serve(r *http.Request, req s3Request, damage bool) *http.Response {
	f.mu.Lock()
	defer f.mu.Unlock()
	switch req.name {
	case "Put":
		if !validMD5(req) {
			return s3Failure(r, http.StatusBadRequest, "BadDigest")
		}
		f.objects[req.key] = f.stored(req.body, damage)
		return s3Response(r, http.StatusOK, nil, nil)
	case "Get", "GetRange":
		return f.get(r, req)
	case "Delete":
		delete(f.objects, req.key)
		return s3Response(r, http.StatusNoContent, nil, nil)
	case "CreateMultipartUpload":
		f.next++
		id := fmt.Sprintf("upload-%d", f.next)
		f.uploads[id] = &s3Upload{key: req.key, parts: map[int][]byte{}}
		body := fmt.Sprintf(`<InitiateMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key><UploadId>%s</UploadId></InitiateMultipartUploadResult>`, s3Bucket, xmlText(req.key), id)
		return s3Response(r, http.StatusOK, http.Header{"Content-Type": {"application/xml"}}, []byte(body))
	}
	// The other requests are for an upload that must exist.
	up := f.uploads[req.uploadID]
	if up == nil || up.key != req.key {
		return s3Failure(r, http.StatusNotFound, "NoSuchUpload")
	}
	switch req.name {
	case "UploadPart":
		if !validMD5(req) {
			return s3Failure(r, http.StatusBadRequest, "BadDigest")
		}
		up.parts[req.part] = req.body
		return s3Response(r, http.StatusOK, http.Header{"Etag": {partToken(req.uploadID, req.part)}}, nil)
	case "CompleteMultipartUpload":
		return f.complete(r, req, up, damage)
	case "AbortMultipartUpload":
		delete(f.uploads, req.uploadID)
		return s3Response(r, http.StatusNoContent, nil, nil)
	}
	panic("simtest: unknown S3 request " + req.name)
}

// get answers a read of an object or of a range of it.
func (f *S3) get(r *http.Request, req s3Request) *http.Response {
	data, ok := f.objects[req.key]
	if !ok {
		return s3Failure(r, http.StatusNotFound, "NoSuchKey")
	}
	if req.name == "Get" {
		return s3Response(r, http.StatusOK, nil, data)
	}
	var first, last int64
	if n, err := fmt.Sscanf(req.header.Get("Range"), "bytes=%d-%d", &first, &last); err != nil || n != 2 || first < 0 || last < first || first >= int64(len(data)) {
		return s3Failure(r, http.StatusRequestedRangeNotSatisfiable, "InvalidRange")
	}
	last = min(last, int64(len(data))-1)
	header := http.Header{"Content-Range": {fmt.Sprintf("bytes %d-%d/%d", first, last, len(data))}}
	return s3Response(r, http.StatusPartialContent, header, data[first:last+1])
}

// complete stores the parts that the request lists, in their order, as the
// object, and ends the upload. Every listed part must have been uploaded
// and carry the token that its upload returned.
func (f *S3) complete(r *http.Request, req s3Request, up *s3Upload, damage bool) *http.Response {
	var listed struct {
		Parts []struct {
			PartNumber int    `xml:"PartNumber"`
			ETag       string `xml:"ETag"`
		} `xml:"Part"`
	}
	if err := xml.Unmarshal(req.body, &listed); err != nil || len(listed.Parts) == 0 {
		return s3Failure(r, http.StatusBadRequest, "MalformedXML")
	}
	var object []byte
	for i, part := range listed.Parts {
		data, ok := up.parts[part.PartNumber]
		if !ok || part.PartNumber != i+1 || part.ETag != partToken(req.uploadID, part.PartNumber) {
			return s3Failure(r, http.StatusBadRequest, "InvalidPart")
		}
		object = append(object, data...)
	}
	f.objects[req.key] = f.stored(object, damage)
	delete(f.uploads, req.uploadID)
	body := fmt.Sprintf(`<CompleteMultipartUploadResult><Bucket>%s</Bucket><Key>%s</Key></CompleteMultipartUploadResult>`, s3Bucket, xmlText(req.key))
	return s3Response(r, http.StatusOK, http.Header{"Content-Type": {"application/xml"}}, []byte(body))
}

// stored returns the bytes that the endpoint keeps for an upload.
func (f *S3) stored(data []byte, damage bool) []byte {
	if damage {
		return f.sim.damaged(data)
	}
	return append([]byte(nil), data...)
}

func validMD5(req s3Request) bool {
	want := req.header.Get("Content-Md5")
	if want == "" {
		return true
	}
	sum := md5.Sum(req.body) //nolint:gosec // G401: Content-MD5 is the S3 upload-integrity header.
	return want == base64.StdEncoding.EncodeToString(sum[:])
}

// partToken is the opaque token of an uploaded part. It is not the MD5 of
// the part, so a client must echo it and cannot compute it.
func partToken(uploadID string, part int) string {
	return fmt.Sprintf(`"part-%s-%d"`, uploadID, part)
}

func xmlText(s string) string {
	var b bytes.Buffer
	_ = xml.EscapeText(&b, []byte(s))
	return b.String()
}

func s3Response(r *http.Request, status int, header http.Header, body []byte) *http.Response {
	if header == nil {
		header = http.Header{}
	}
	header.Set("Content-Length", strconv.Itoa(len(body)))
	return &http.Response{
		Status: fmt.Sprintf("%d %s", status, http.StatusText(status)), StatusCode: status,
		Proto: "HTTP/1.1", ProtoMajor: 1, ProtoMinor: 1,
		Header: header, Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body)), Request: r,
	}
}

func s3Failure(r *http.Request, status int, code string) *http.Response {
	body := fmt.Sprintf(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>%s</Code><Message>%s</Message></Error>`, code, code)
	return s3Response(r, status, http.Header{"Content-Type": {"application/xml"}, "X-Simtest-Code": {code}}, []byte(body))
}
