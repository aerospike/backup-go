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
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/models"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// testObjectKey is the one object a flakyBucket holds.
	testObjectKey = "bk/ns/ns1/query-stream/manifest/0-7-0000181197010-0.json"
	// testETag is the version of the object.
	testETag = `"v1"`
	// testBodyPattern is what the object is made of.
	testBodyPattern = "0123456789"
)

// flakyBucket serves one object, breaking off the first breaks downloads of
// it, as a connection reset does: the first one halfway through, and the ones
// resuming it before they serve anything, so that they fail one after the
// other.
type flakyBucket struct {
	S3API

	body   []byte
	breaks int
	// failResume fails every request resuming a download, ignoreRange
	// serves the whole object for one, noETag serves no version, and
	// endEarly ends a broken body with a clean end after its error, as a
	// connection that is gone does. short serves half of the object and ends
	// cleanly, wrongRange serves the rest of it under a Content-Range of
	// another range, and changed refuses to resume it as a newer version of
	// the object replaced the one the download started on.
	failResume  bool
	changed     bool
	ignoreRange bool
	noETag      bool
	endEarly    bool
	short       bool
	wrongRange  bool

	mu     sync.Mutex
	ranges []string
	etags  []string
}

func (f *flakyBucket) GetObject(_ context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options),
) (*s3.GetObjectOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.ranges = append(f.ranges, aws.ToString(in.Range))
	f.etags = append(f.etags, aws.ToString(in.IfMatch))

	from := 0
	if r := aws.ToString(in.Range); r != "" {
		if f.failResume {
			return nil, errStorage
		}

		if f.changed {
			return nil, &smithy.GenericAPIError{Code: "PreconditionFailed"}
		}

		if _, err := fmt.Sscanf(r, "bytes=%d-", &from); err != nil {
			return nil, err
		}

		if f.ignoreRange {
			from = 0
		}
	}

	rest := f.body[from:]

	var body io.Reader = bytes.NewReader(rest)

	if f.short {
		body = bytes.NewReader(rest[:len(rest)/2])
	}

	if f.breaks > 0 {
		f.breaks--

		served := 0
		if from == 0 {
			served = len(rest) / 2
		}

		var broken io.Reader = errorReader{err: io.ErrUnexpectedEOF}
		if f.endEarly {
			broken = &onceErrorReader{err: io.ErrUnexpectedEOF}
		}

		body = io.MultiReader(bytes.NewReader(rest[:served]), broken)
	}

	out := &s3.GetObjectOutput{
		Body:          io.NopCloser(body),
		ContentLength: aws.Int64(int64(len(rest))),
	}

	if f.wrongRange && from > 0 {
		out.ContentRange = aws.String(fmt.Sprintf("bytes 0-%d/%d", len(f.body)-1, len(f.body)))
	}

	if !f.noETag {
		out.ETag = aws.String(testETag)
	}

	return out, nil
}

// onceErrorReader fails one read with err, and ends cleanly after it.
type onceErrorReader struct {
	err    error
	failed bool
}

func (r *onceErrorReader) Read([]byte) (int, error) {
	if r.failed {
		return 0, io.EOF
	}

	r.failed = true

	return 0, r.err
}

// errorReader fails every read with err.
type errorReader struct{ err error }

func (r errorReader) Read([]byte) (int, error) {
	return 0, r.err
}

// A download the storage breaks off is resumed from where it broke off, for
// the same version of the object, as long as the retry policy allows; failing
// more times in a row than that, it fails as the storage failing.
func TestS3Store_DownloadIsRetried(t *testing.T) {
	t.Parallel()

	body := []byte(strings.Repeat(testBodyPattern, 100))
	fast := models.NewRetryPolicy(0, 1, 2, nil)

	tests := []struct {
		name       string
		giveBreaks int
		givePolicy *models.RetryPolicy
		wantErr    bool
	}{
		{name: "not broken off", givePolicy: fast},
		{name: "broken off once", giveBreaks: 1, givePolicy: fast},
		{name: "broken off as often in a row as retried", giveBreaks: 2, givePolicy: fast},
		{name: "broken off more often in a row than retried", giveBreaks: 3, givePolicy: fast, wantErr: true},
		{name: "no retries", giveBreaks: 1, givePolicy: models.NewRetryPolicy(0, 1, 0, nil), wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bucket := &flakyBucket{body: body, breaks: tt.giveBreaks}
			st := (&s3Store{client: bucket, bucket: testBucket}).withRetry(tt.givePolicy, slog.New(slog.DiscardHandler))

			r, err := st.open(t.Context(), testObjectKey)
			require.NoError(t, err)

			got, err := io.ReadAll(r)
			require.NoError(t, r.Close())

			if tt.wantErr {
				require.ErrorIs(t, err, errclass.ErrStorage)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, body, got, "downloaded object")

			// Every resumed download starts where the one before it broke
			// off, for the version the first one served.
			for i, r := range bucket.ranges[1:] {
				assert.NotEmpty(t, r, "download %d resumed without a range", i+1)
				assert.Equal(t, testETag, bucket.etags[i+1], "download %d of another version", i+1)
			}
		})
	}
}

// A download that cannot be resumed as it should be fails as the storage
// failing, rather than ending early or splicing in what the storage served.
func TestS3Store_DownloadThatCannotBeResumed(t *testing.T) {
	t.Parallel()

	body := []byte(strings.Repeat(testBodyPattern, 100))
	fast := models.NewRetryPolicy(0, 1, 2, nil)

	tests := []struct {
		name       string
		giveBucket func() *flakyBucket
		givePolicy *models.RetryPolicy
		// wantGets is the number of downloads asked for, 0 for any.
		wantGets int
		// wantChanged tells that the read fails with the storage telling
		// the object changed.
		wantChanged bool
	}{
		{
			// The download that broke off ends cleanly, as a connection that
			// is gone does, and resuming it fails.
			name:       "resume failing",
			giveBucket: func() *flakyBucket { return &flakyBucket{breaks: 1, failResume: true, endEarly: true} },
			givePolicy: fast,
		},
		{
			// A refusal no retry changes is not retried: the download
			// that broke off and the one resuming it are all there is.
			name:       "range served under another content range",
			giveBucket: func() *flakyBucket { return &flakyBucket{breaks: 1, wrongRange: true} },
			givePolicy: fast,
			wantGets:   2,
		},
		{
			name:       "range ignored",
			giveBucket: func() *flakyBucket { return &flakyBucket{breaks: 1, ignoreRange: true} },
			givePolicy: fast,
			wantGets:   2,
		},
		{
			name:        "object changed",
			giveBucket:  func() *flakyBucket { return &flakyBucket{breaks: 1, changed: true} },
			givePolicy:  fast,
			wantGets:    2,
			wantChanged: true,
		},
		{
			// A download of no known version is not resumed at all.
			name:       "no version",
			giveBucket: func() *flakyBucket { return &flakyBucket{breaks: 1, noETag: true} },
			givePolicy: fast,
			wantGets:   1,
		},
		{
			name:       "no retry policy",
			giveBucket: func() *flakyBucket { return &flakyBucket{breaks: 1} },
			wantGets:   1,
		},
		{
			// A body ending cleanly before the size of the object is one the
			// storage broke off.
			name:       "ending early",
			giveBucket: func() *flakyBucket { return &flakyBucket{short: true} },
			wantGets:   1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bucket := tt.giveBucket()
			bucket.body = body

			st := (&s3Store{client: bucket, bucket: testBucket}).withRetry(tt.givePolicy, slog.New(slog.DiscardHandler))

			r, err := st.open(t.Context(), testObjectKey)
			require.NoError(t, err)

			got, err := io.ReadAll(r)
			require.NoError(t, r.Close())
			require.ErrorIs(t, err, errclass.ErrStorage, "read %d of %d bytes", len(got), len(body))

			if tt.wantGets > 0 {
				assert.Len(t, bucket.ranges, tt.wantGets, "downloads asked for")
			}

			if tt.wantChanged {
				assert.True(t, isPreconditionFailed(err), "error %v, want the refusal of the storage", err)
			}
		})
	}
}

// A manifest whose download the storage broke off, past what is retried, is
// the storage failing, not a broken manifest.
func TestWalkManifest_BrokenOffDownloadIsNoIssue(t *testing.T) {
	t.Parallel()

	b := newTestBackupTree(t, 1, 3, 0, 0)
	manifest := b.manifestPath(0)

	bucket := &flakyBucket{body: b.files[manifest], breaks: 10}
	s := newTestStreamer(t, &s3Store{client: bucket, bucket: testBucket}, WithRetryPolicy(models.NewRetryPolicy(0, 1, 1, nil)))

	u := unit{namespace: testNS, stream: QueryStream, root: streamRoot(testBackupID, testNS, QueryStream)}

	_, _, err := s.walkManifest(t.Context(), &u, file{Path: manifest}, func(manifestSegment, Segment, Round) error {
		return nil
	})
	require.ErrorIs(t, err, errclass.ErrStorage)
	require.NotErrorIs(t, err, ErrManifestUnusable)
	assert.False(t, isManifestIssue(t.Context(), err))
}
