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
	"strings"

	"github.com/aerospike/backup-go/errclass"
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
	return &s3Store{client: &limitedS3{api: s.client, limit: limit}, bucket: s.bucket}
}

// listPaths pages through everything below dir. A listing describes every
// object with its size anyway, so it is listFiles.
func (s *s3Store) listPaths(ctx context.Context, dir string, fn func(string) error) error {
	return s.listFiles(ctx, dir, func(f file) error {
		return fn(f.Path)
	})
}

// listFiles pages through everything below dir. Pages are handed over as they
// arrive, so a caller that has seen enough stops the listing instead of paying
// for the rest of it.
func (s *s3Store) listFiles(ctx context.Context, dir string, fn func(file) error) error {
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

// open downloads one object.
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

	return out.Body, nil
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
