package objectstore

import (
	"bytes"
	"context"
	"crypto/md5" //nolint:gosec // G501: S3 Content-MD5 is a protocol upload-integrity header, not a security control.
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

const multipartAbortTimeout = 5 * time.Second

// PutRecorded uploads data under an attempt-unique key, selecting S3 multipart
// upload when MultipartThresholdBytes is enabled and len(data) meets it.
// When multipart upload is used, onUploadID (if non-nil) runs after
// CreateMultipartUpload and before the first UploadPart so the caller can
// durably record the upload ID for crash cleanup.
func (s *S3) PutRecorded(ctx context.Context, key string, data []byte, onUploadID func(context.Context, string) error) error {
	if err := validKey(key); err != nil {
		return err
	}
	if int64(len(data)) > s.max {
		return fmt.Errorf("object exceeds %d byte limit", s.max)
	}
	if s.multipartThreshold > 0 && int64(len(data)) >= s.multipartThreshold {
		return s.putMultipart(ctx, key, data, onUploadID)
	}
	return s.putSingle(ctx, key, data)
}

// putMultipart splits data into sequential Content-MD5-verified parts.
// Each S3 request (create, every part attempt and retry, complete, and abort)
// passes through the shared per-process request budget. Part ETags are echoed
// only as opaque completion tokens required by CompleteMultipartUpload; callers
// still read back and verify the complete object by length and SHA-256.
func (s *S3) putMultipart(ctx context.Context, key string, data []byte, onUploadID func(context.Context, string) error) error {
	partSize := s.multipartPartBytes
	if partSize <= 0 {
		return fmt.Errorf("invalid multipart partitioning: size=%d part=%d", len(data), partSize)
	}
	partCount := (int64(len(data)) + partSize - 1) / partSize
	if partCount < 1 || partCount > MaxMultipartParts {
		return fmt.Errorf("invalid multipart partitioning: size=%d part=%d", len(data), partSize)
	}
	uploadID, err := s.createMultipartUpload(ctx, key)
	if err != nil {
		return err
	}
	abortOnError := func(cause error) error {
		abortCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), min(s.timeout, multipartAbortTimeout))
		defer cancel()
		if _, abortErr := s.AbortMultipartUpload(abortCtx, key, uploadID); abortErr != nil {
			return fmt.Errorf("%w (abort multipart upload: %s)", cause, abortErr.Error())
		}
		return cause
	}
	if onUploadID != nil {
		if err := onUploadID(ctx, uploadID); err != nil {
			return abortOnError(fmt.Errorf("record multipart upload: %w", err))
		}
	}
	parts, err := s.uploadMultipartParts(ctx, key, uploadID, data, partSize, int(partCount))
	if err != nil {
		return abortOnError(err)
	}
	if err := s.completeMultipartUpload(ctx, key, uploadID, parts); err != nil {
		return abortOnError(err)
	}
	return nil
}

func (s *S3) createMultipartUpload(ctx context.Context, key string) (string, error) {
	opCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	out, err := s.client.CreateMultipartUpload(opCtx, &s3.CreateMultipartUploadInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(s.prefix + key),
	})
	if err != nil {
		return "", fmt.Errorf("create multipart upload: %w", s3Error(err))
	}
	if out.UploadId == nil {
		return "", errors.New("create multipart upload: missing upload ID")
	}
	if err := ValidUploadID(*out.UploadId); err != nil {
		return "", fmt.Errorf("create multipart upload: %w", err)
	}
	return *out.UploadId, nil
}

func (s *S3) uploadMultipartParts(ctx context.Context, key, uploadID string, data []byte, partSize int64, partCount int) ([]types.CompletedPart, error) {
	parts := make([]types.CompletedPart, 0, partCount)
	for i := range partCount {
		offset := int64(i) * partSize
		end := min(offset+partSize, int64(len(data)))
		partNum := int32(i + 1)
		part, err := s.uploadPart(ctx, key, uploadID, partNum, data[offset:end])
		if err != nil {
			return nil, err
		}
		parts = append(parts, part)
	}
	return parts, nil
}

func (s *S3) uploadPart(ctx context.Context, key, uploadID string, partNum int32, chunk []byte) (types.CompletedPart, error) {
	opCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	digest := md5.Sum(chunk) //nolint:gosec // G401: S3 Content-MD5 compatibility; SHA-256 remains authoritative.
	out, err := s.client.UploadPart(opCtx, &s3.UploadPartInput{
		Bucket:        aws.String(s.bucket),
		Key:           aws.String(s.prefix + key),
		UploadId:      aws.String(uploadID),
		PartNumber:    aws.Int32(partNum),
		Body:          bytes.NewReader(chunk),
		ContentLength: aws.Int64(int64(len(chunk))),
		ContentMD5:    aws.String(base64.StdEncoding.EncodeToString(digest[:])),
	})
	if err != nil {
		return types.CompletedPart{}, fmt.Errorf("upload part %d: %w", partNum, s3Error(err))
	}
	if out.ETag == nil || *out.ETag == "" {
		return types.CompletedPart{}, fmt.Errorf("upload part %d: response missing part completion token", partNum)
	}
	return types.CompletedPart{
		PartNumber: aws.Int32(partNum),
		ETag:       out.ETag,
	}, nil
}

func (s *S3) completeMultipartUpload(ctx context.Context, key, uploadID string, parts []types.CompletedPart) error {
	opCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err := s.client.CompleteMultipartUpload(opCtx, &s3.CompleteMultipartUploadInput{
		Bucket:   aws.String(s.bucket),
		Key:      aws.String(s.prefix + key),
		UploadId: aws.String(uploadID),
		MultipartUpload: &types.CompletedMultipartUpload{
			Parts: parts,
		},
	})
	if err != nil {
		return fmt.Errorf("complete multipart upload: %w", s3Error(err))
	}
	return nil
}

// AbortMultipartUpload cancels an incomplete multipart upload. S3 answers 204
// for an existing upload (returning true, nil) and 404 NoSuchUpload for one
// already aborted or completed (returning false, nil), so retries and crash
// cleanup remain idempotent without overcounting absent uploads.
func (s *S3) AbortMultipartUpload(ctx context.Context, key, uploadID string) (bool, error) {
	if err := validKey(key); err != nil {
		return false, err
	}
	if err := ValidUploadID(uploadID); err != nil {
		return false, err
	}
	opCtx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, err := s.client.AbortMultipartUpload(opCtx, &s3.AbortMultipartUploadInput{
		Bucket:   aws.String(s.bucket),
		Key:      aws.String(s.prefix + key),
		UploadId: aws.String(uploadID),
	})
	if err != nil {
		if err = s3Error(err); errors.Is(err, ErrUploadNotFound) || errors.Is(err, ErrNotFound) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}
