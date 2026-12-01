// Copyright 2024-2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package streamers

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"

	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/io/storage/common"
	"github.com/aerospike/backup-go/models"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
)

// S3API is the part of the AWS S3 client this package uses. Listing is what it
// leans on: one request describes up to a thousand objects with their keys and
// their sizes, and a delimiter turns the same request into a listing of
// directories, which is how a backup is walked without being downloaded.
type S3API interface {
	ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options),
	) (*s3.ListObjectsV2Output, error)
	GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options),
	) (*s3.GetObjectOutput, error)
}

// NewS3 creates a streamer over the backup identified by backupID in a bucket. A
// backup written under a path in the bucket is located with WithPath.
func NewS3(client S3API, bucket, backupID string, opts ...Option) (*Streamer, error) {
	if client == nil {
		return nil, fmt.Errorf("%w: s3 client must not be nil", errclass.ErrInvalidConfig)
	}

	if bucket == "" {
		return nil, fmt.Errorf("%w: bucket must not be empty", errclass.ErrInvalidConfig)
	}

	return newStreamer(&s3Store{client: client, bucket: bucket}, backupID, opts...)
}

// limitedS3 bounds the requests sent to S3 at once. A slot is held for the
// request alone: a listing page is handed over and a download body is read
// once the slot is given back, so a caller slow to consume them never holds up
// a request of another part of the run, and the bodies being read are not
// bounded by it.
type limitedS3 struct {
	api   S3API
	limit *limiter
}

// ListObjectsV2 requests one page of a listing.
func (c *limitedS3) ListObjectsV2(ctx context.Context, in *s3.ListObjectsV2Input, opts ...func(*s3.Options),
) (*s3.ListObjectsV2Output, error) {
	if err := c.limit.acquire(ctx); err != nil {
		return nil, err
	}
	defer c.limit.release()

	return c.api.ListObjectsV2(ctx, in, opts...)
}

// GetObject requests one object, and returns once its body starts.
func (c *limitedS3) GetObject(ctx context.Context, in *s3.GetObjectInput, opts ...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	if err := c.limit.acquire(ctx); err != nil {
		return nil, err
	}
	defer c.limit.release()

	return c.api.GetObject(ctx, in, opts...)
}

// s3Store reads a backup out of an S3 bucket, where a path is an object key and
// a directory is a common prefix.
type s3Store struct {
	client S3API
	bucket string
	// retry is what a download broken off is retried by, resumed where it
	// broke off, and logger is what the retries are logged to.
	retry  *models.RetryPolicy
	logger *slog.Logger
}

// listLevel walks one level of the key tree with a delimiter listing, which
// returns the prefixes of a level as prefixes instead of returning everything
// below them.
func (s *s3Store) listLevel(ctx context.Context, dir string, fn func(levelEntry) error) error {
	prefix := dir + "/"

	pager := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{
		Bucket:    aws.String(s.bucket),
		Prefix:    aws.String(prefix),
		Delimiter: aws.String("/"),
	})

	for pager.HasMorePages() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("%w: list %s: %w", errclass.ErrStorage, prefix, err)
		}

		for _, cp := range page.CommonPrefixes {
			name := strings.Trim(strings.TrimPrefix(aws.ToString(cp.Prefix), prefix), "/")
			if name == "" {
				continue
			}

			if err := fn(levelEntry{Name: name, IsDir: true}); err != nil {
				return stopped(err)
			}
		}

		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)

			// A bucket written through a console holds a zero sized object per
			// directory, which is the directory itself and not a file in it.
			if strings.HasSuffix(key, "/") {
				continue
			}

			entry := levelEntry{
				file: file{Path: key, Size: aws.ToInt64(obj.Size)},
				Name: strings.TrimPrefix(key, prefix),
			}

			if err := fn(entry); err != nil {
				return stopped(err)
			}
		}
	}

	return nil
}

// limited returns the bucket, sending no more requests at once than limit lets
// it.
func (s *s3Store) limited(limit *limiter) store {
	return &s3Store{client: &limitedS3{api: s.client, limit: limit}, bucket: s.bucket, retry: s.retry, logger: s.logger}
}

// listPaths pages through everything below dir. A listing describes every
// object with its size anyway, so it is listFiles.
func (s *s3Store) listPaths(ctx context.Context, dir string, fn func(string) error) error {
	return s.listFiles(ctx, dir, false, func(f file) error {
		return fn(f.Path)
	})
}

// listFiles pages through everything below dir, which a bucket lists in the
// lexical order of the keys, sorted or not. Pages are handed over
// as they arrive, so a caller that has seen enough stops the listing instead
// of paying for the rest of it.
func (s *s3Store) listFiles(ctx context.Context, dir string, _ bool, fn func(file) error) error {
	prefix := dir + "/"

	pager := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket),
		Prefix: aws.String(prefix),
	})

	for pager.HasMorePages() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("%w: list %s: %w", errclass.ErrStorage, prefix, err)
		}

		for _, obj := range page.Contents {
			key := aws.ToString(obj.Key)

			// A bucket written through a console holds a zero sized object per
			// directory, which is not a file of the backup.
			if strings.HasSuffix(key, "/") {
				continue
			}

			if err := fn(file{Path: key, Size: aws.ToInt64(obj.Size)}); err != nil {
				return stopped(err)
			}
		}
	}

	return nil
}

// withRetry returns the store retrying the downloads it serves by policy.
func (s *s3Store) withRetry(policy *models.RetryPolicy, logger *slog.Logger) store {
	return &s3Store{client: s.client, bucket: s.bucket, retry: policy, logger: logger}
}

// open downloads one object. A download the storage breaks off is retried by
// the retry policy of the store, resumed from where it broke off with a range
// request for the same version of the object, the way the readers of
// io/storage do; the request itself is retried by the client. A read that
// still fails is an errclass.ErrStorage.
func (s *s3Store) open(ctx context.Context, key string) (io.ReadCloser, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(s.bucket),
		Key:    aws.String(key),
	})

	switch {
	case isNotFound(err):
		return nil, fmt.Errorf("%w: %s", ErrSegmentMissing, key)
	case err != nil:
		return nil, fmt.Errorf("%w: get object %s: %w", errclass.ErrStorage, key, err)
	}

	// A download of an unknown size cannot be resumed, nor one of an unknown
	// version, which could be resumed from another one; they are read as they
	// are.
	if out.ContentLength == nil {
		return newStorageBody(out.Body, key, unknownSize), nil
	}

	size := *out.ContentLength

	if s.retry == nil || out.ETag == nil {
		return newStorageBody(out.Body, key, size), nil
	}

	// The retries stop as soon as the download is refused to be resumed,
	// which no retry changes, by canceling what they wait on.
	retryCtx, stop := context.WithCancel(ctx)

	object := &s3Object{store: s, key: key, etag: out.ETag, size: size, first: out.Body, stop: stop}

	body, err := common.NewRetryableReader(retryCtx, object, s.retry, s.logger)
	if err != nil {
		stop()

		_ = out.Body.Close()

		return nil, fmt.Errorf("%w: open %s: %w", errclass.ErrStorage, key, err)
	}

	return newStorageBody(&s3Body{ReadCloser: body, object: object}, key, size), nil
}

// s3Body is a retried download of an s3Object. A read failing once the object
// refused to be resumed fails with that refusal, which is why the retries
// stopped, rather than with what stopping them left behind.
type s3Body struct {
	io.ReadCloser

	object *s3Object
}

func (b *s3Body) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && b.object.refused != nil {
		err = b.object.refused
	}

	return n, err
}

func (b *s3Body) Close() error {
	b.object.stop()

	return b.ReadCloser.Close()
}

// s3Object is one object being downloaded, what a retried download resumes
// from. Its size is the one its first download reported, which is the size of
// the object, so nothing but a HEAD-less GET is sent to open it.
type s3Object struct {
	store *s3Store
	key   string
	// etag pins the version of the object the download started on, so a
	// resumed download never splices two versions together.
	etag *string
	size int64
	// first is the body of the first download, handed over by the first
	// OpenRange.
	first io.ReadCloser
	// stop ends the retries of the download, and refused is why: the
	// storage refused to resume it in a way no retry changes. Both are used
	// by the reader of the download alone.
	stop    context.CancelFunc
	refused error
}

// OpenRange downloads the object from offset to its end.
func (o *s3Object) OpenRange(ctx context.Context, offset, _ int64) (io.ReadCloser, error) {
	if offset == 0 && o.first != nil {
		body := o.first
		o.first = nil

		return body, nil
	}

	out, err := o.store.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket:  aws.String(o.store.bucket),
		Key:     aws.String(o.key),
		Range:   aws.String(fmt.Sprintf("bytes=%d-", offset)),
		IfMatch: o.etag,
	})
	switch {
	// The object changed since the download started, which no retry changes.
	case isPreconditionFailed(err):
		return nil, o.refuse(fmt.Errorf("%w: get object %s from %d: the object changed: %w",
			errclass.ErrStorage, o.key, offset, err))
	case err != nil:
		return nil, fmt.Errorf("%w: get object %s from %d: %w", errclass.ErrStorage, o.key, offset, err)
	}

	// A storage that served anything but the rest of the object, such as the
	// whole of it for a range it ignored, would splice it into the download,
	// and serves it the same way however often it is asked.
	if !o.servesFrom(out, offset) {
		_ = out.Body.Close()

		return nil, o.refuse(fmt.Errorf("%w: get object %s from %d: the storage served another range",
			errclass.ErrStorage, o.key, offset))
	}

	return out.Body, nil
}

// refuse records that the download cannot be resumed for err, and stops its
// retries.
func (o *s3Object) refuse(err error) error {
	o.refused = err
	o.stop()

	return err
}

// servesFrom reports whether a download is the rest of the object from offset,
// as its Content-Range, or failing that its length, tells.
func (o *s3Object) servesFrom(out *s3.GetObjectOutput, offset int64) bool {
	if out.ContentRange != nil {
		return strings.HasPrefix(*out.ContentRange, fmt.Sprintf("bytes %d-", offset))
	}

	return out.ContentLength != nil && *out.ContentLength == o.size-offset
}

// GetSize returns the size of the object.
func (o *s3Object) GetSize() int64 {
	return o.size
}

// GetInfo describes the object in the logs of its retries.
func (o *s3Object) GetInfo() string {
	return o.store.bucket + ":" + o.key
}

// isPreconditionFailed reports whether err is the storage refusing a request
// whose condition, the version of the object, no longer holds.
func isPreconditionFailed(err error) bool {
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}

	switch apiErr.ErrorCode() {
	case "PreconditionFailed", "412":
		return true
	default:
		return false
	}
}

// isNotFound reports whether an S3 error means the object is not there, as
// opposed to the request having failed.
func isNotFound(err error) bool {
	if err == nil {
		return false
	}

	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return false
	}

	switch apiErr.ErrorCode() {
	case "NotFound", "404", "NoSuchKey":
		return true
	default:
		return false
	}
}
