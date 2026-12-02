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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"strconv"
	"strings"
	"unicode"

	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/pkg/server/internal/manifestname"
	"github.com/aerospike/backup-go/pkg/server/segvalidator/segment"
)

// A server side backup has a fixed layout, and everything in this package is
// built on it. A namespace holds one directory per stream, and a stream holds
// its manifests together in one directory and its segments in another:
//
//	<backup id>/ns/<namespace>/query-stream/manifest/<partition>-<...>.json
//	<backup id>/ns/<namespace>/query-stream/data/p935/<...>.seg
//	<backup id>/ns/<namespace>/change-stream/<node id>/manifest/<...>.json
//	<backup id>/ns/<namespace>/change-stream/<node id>/data/<...>.seg
//
// The two streams differ in how deep the pair of directories sits and in
// whether the segments are grouped by partition, so neither is assumed: a
// stream is searched for the directories, and a data directory is used as it is
// found, with or without partitions below it.
//
// Knowing the layout is what makes a backup samplable. The manifests of a
// stream sit together in a directory of their own, so a handful of them can be
// picked without walking the segments they describe, and one of them names a
// whole partition worth of segments for the price of a single download.
const (
	// namespacesDir holds one directory per namespace of the backup.
	namespacesDir = "ns"
	// dataDir holds the segments of a stream, grouped by partition or not.
	dataDir = "data"
	// manifestDir holds every manifest of a stream.
	manifestDir = "manifest"
	// segmentSuffix ends the name of a segment file.
	segmentSuffix = ".seg"
	// manifestSuffix ends the name of a manifest file.
	manifestSuffix = ".json"
	// partitionDirPrefix starts the name of a partition directory, p<id>.
	partitionDirPrefix = "p"
	// currentDir and parentDir are the path elements that name no directory
	// of their own.
	currentDir = "."
	parentDir  = ".."
)

// maxManifestsPerPartition is the number of query stream manifests the server
// restores a partition from. A partition with more of them fails the restore.
const maxManifestsPerPartition = 16

// Stream is one of the two streams a server side backup writes. They hold the
// same kind of data and are validated the same way; which one a segment came
// from is worth knowing only when reporting on it.
type Stream string

const (
	// QueryStream holds what the scan of the namespace wrote.
	QueryStream Stream = "query-stream"
	// ChangeStream holds the changes recorded while the backup was running.
	ChangeStream Stream = "change-stream"
)

// BlockType returns the block type the server stamps on the segments of the
// stream, which is the one a restore requires of them. ok is false for a stream
// the server does not write.
func (s Stream) BlockType() (t segment.BlockType, ok bool) {
	switch s {
	case QueryStream:
		return segment.BlockQueryRecords, true
	case ChangeStream:
		return segment.BlockChangeRecords, true
	default:
		return 0, false
	}
}

// streams are the streams of a namespace, in the order they are visited.
var streams = []Stream{QueryStream, ChangeStream}

// ErrNoQueryManifests is reported for a namespace a restore finds no query
// stream manifest for. The server takes that for a backup id that does not
// exist and fails the restore, unless the backup is an incremental one of a
// backup-ids list or its complete commit record names the namespace.
var ErrNoQueryManifests = fmt.Errorf("%w: namespace has no query stream manifest", errclass.ErrNotFound)

// ErrManifestUnusable is returned for a manifest that cannot be turned into a
// list of segments, whether because it did not parse or because it names
// something that cannot be located in the storage.
var ErrManifestUnusable = fmt.Errorf("%w: manifest cannot be read", errclass.ErrCorruptData)

// namespacesRoot locates the directory naming the namespaces of the backup
// whose directory is backupDir.
func namespacesRoot(backupDir string) string {
	return path.Join(backupDir, namespacesDir)
}

// streamRoot locates the directory of one stream of one namespace of the backup
// whose directory is backupDir. What sits below it is discovered rather than
// assumed.
func streamRoot(backupDir, namespace string, stream Stream) string {
	return path.Join(backupDir, namespacesDir, namespace, string(stream))
}

// cleanPrefix normalizes the path a backup was written under. The path is
// relative to the root of the storage, so surrounding slashes are dropped, and
// a path leading out of the storage is refused.
func cleanPrefix(prefix string) (string, error) {
	cleaned := path.Clean(strings.Trim(prefix, "/"))

	switch {
	case cleaned == ".":
		return "", nil
	case leavesRoot(cleaned):
		return "", fmt.Errorf("%w: path %q points outside the storage", errclass.ErrInvalidConfig, prefix)
	case len(cleaned) > maxKeyLength || strings.ContainsFunc(cleaned, unicode.IsControl):
		return "", fmt.Errorf("%w: path %q is no key prefix a storage holds", errclass.ErrInvalidConfig, prefix)
	default:
		return cleaned, nil
	}
}

// leavesRoot reports whether a clean relative path leads out of the directory
// it is relative to.
func leavesRoot(cleaned string) bool {
	return cleaned == parentDir || strings.HasPrefix(cleaned, parentDir+"/")
}

// checkBackupID refuses a backup id that is not the name of a single
// directory. The path a backup was written under is given apart from its id.
func checkBackupID(backupID string) error {
	switch {
	case backupID == "":
		return fmt.Errorf("%w: backup id must not be empty", errclass.ErrInvalidConfig)
	case backupID == "." || leavesRoot(backupID) || strings.Contains(backupID, "/"):
		return fmt.Errorf("%w: backup id %q must name a single directory, a path goes to WithPath",
			errclass.ErrInvalidConfig, backupID)
	default:
		return nil
	}
}

// isSegment reports whether a listed file is a segment. A data directory is
// expected to hold nothing else, but a stray file must not reach a validator as
// if it were backup data.
func isSegment(storagePath string) bool {
	return strings.HasSuffix(storagePath, segmentSuffix)
}

// partitionOfDir returns the partition whose directory, p<id>, holds a
// segment. The server prints the id in canonical decimal, so "p01" or "p+1" is
// not a partition directory it wrote.
func partitionOfDir(segmentPath string) (id int, ok bool) {
	digits, found := strings.CutPrefix(path.Base(path.Dir(segmentPath)), partitionDirPrefix)
	if !found {
		return 0, false
	}

	id, ok = parsePartitionID(digits)
	if !ok || strconv.Itoa(id) != digits {
		return 0, false
	}

	return id, true
}

// parsePartitionID parses a decimal partition id and range checks it.
func parsePartitionID(digits string) (id int, ok bool) {
	n, err := strconv.ParseUint(digits, decimalBase, 32)
	if err != nil || n >= segment.PartitionCount {
		return 0, false
	}

	return int(n), true
}

// isManifest reports whether a listed file is a manifest.
func isManifest(storagePath string) bool {
	return strings.HasSuffix(storagePath, manifestSuffix)
}

// manifestHeader is what a manifest says about itself. Every field is optional:
// the namespace of a manifest is also the directory it was found in, and the
// partition only matters for a manifest that names its segments by their bare
// file name.
//
// The checksum_algorithm a manifest declares is not read: the server checks
// every segment against CRC-32C whatever the manifest declares, and only
// quotes the declaration when the check fails.
type manifestHeader struct {
	Namespace string
	Partition string
	// IncrRecords is the number of records of the incremental round a query
	// stream manifest records, or nil when it records none.
	IncrRecords *int64
	// Records is the number of records a change stream manifest records
	// across all of its segments, num_records, or nil when it records none.
	Records *int64
}

// manifestSegment is one segment a manifest records: where it is, how big it
// was written, what it checksummed to and how many records it holds. A
// manifest says more about a segment than this, but the rest describes its
// contents, which a validator learns by reading the segment itself.
//
// Checksum and Size are nil when the manifest leaves them out or writes them
// as null, which the server refuses: see check.
type manifestSegment struct {
	SegmentName string  `json:"segment_name"`
	Checksum    *string `json:"checksum"`
	Size        *int64  `json:"size"`
	RecordCount int64   `json:"record_count"`
}

// decodeManifest walks a manifest, filling header in as it goes and handing
// every segment it records to fn.
//
// The segments are read one at a time instead of being unmarshalled into a
// slice, because a manifest of a busy partition records a lot of them while a
// caller keeps no more than the few it wants. A caller sending them on as they
// arrive sees of header only what the manifest wrote before them, which is why
// it is filled in in place rather than returned: a manifest states what it is
// before stating what it holds.
func decodeManifest(r io.Reader, header *manifestHeader, fn func(manifestSegment) error) error {
	limited := &valueLimitReader{r: io.LimitReader(r, manifestname.MaxSize)}
	dec := json.NewDecoder(limited)
	limited.dec = dec

	// A number skipped over is kept as it is written, so one no float holds
	// does not make a manifest unusable.
	dec.UseNumber()

	if err := expectDelim(dec, '{'); err != nil {
		return err
	}

	for dec.More() {
		key, err := readKey(dec)
		if err != nil {
			return err
		}

		switch key {
		case "namespace":
			err = decodeValue(dec, &header.Namespace)
		case "partition_id":
			err = decodePartition(dec, &header.Partition)
		case "num_incr_records":
			err = decodeValue(dec, &header.IncrRecords)
		case "num_records":
			err = decodeValue(dec, &header.Records)
		case "segments":
			err = decodeSegments(dec, fn)
		default:
			// A manifest describes more than the segments it holds, and the
			// rest of it changes without this package caring.
			err = skipValue(dec)
		}

		if err != nil {
			return fmt.Errorf("field %q: %w", key, err)
		}
	}

	// A manifest has to end where an object ends. A decoder walking the fields
	// of one stops at the end of what it was given, so without this a manifest
	// whose upload was interrupted halfway would read as a complete manifest
	// that simply recorded fewer segments, which is the one thing a validator
	// must not conclude on its own.
	return expectDelim(dec, '}')
}

// maxManifestValue bounds the bytes a single value of a manifest may take: a
// segment entry, a field of the header or a string, which the server writes in
// a few hundred bytes. A value is refused once reading it took more, so what a
// value costs in memory stays within it and one read of maxManifestRead bytes.
// The segments a manifest records are walked one at a time, so the manifest as
// a whole is not held to it.
const maxManifestValue = 1 << 20

// maxManifestRead is the most bytes a manifest is read by at a time.
const maxManifestRead = 64 << 10

// errValueTooLarge is the error of a manifest holding a value larger than
// maxManifestValue.
var errValueTooLarge = fmt.Errorf("%w: it holds a value larger than %d bytes",
	ErrManifestUnusable, maxManifestValue)

// valueLimitReader feeds a manifest to dec and refuses to feed it more once the
// value dec is reading takes more than maxManifestValue bytes. A decoder holds
// the whole of the value it reads in memory, so without it a manifest that is
// one huge string would cost as much memory as the size of the manifest.
type valueLimitReader struct {
	r   io.Reader
	dec *json.Decoder
	// read is the number of bytes handed to dec.
	read int64
	// err is errValueTooLarge once a value was refused. It is returned by
	// every read from then on, as a decoder may read again past an error.
	err error
}

func (l *valueLimitReader) Read(p []byte) (int, error) {
	if l.err != nil {
		return 0, l.err
	}

	// dec asks for more only while it has not found the end of the value it
	// reads, so what it was handed beyond the start of that value is the
	// part of it read so far.
	if l.read-l.dec.InputOffset() > maxManifestValue {
		l.err = errValueTooLarge

		return 0, l.err
	}

	n, err := l.r.Read(p[:min(len(p), maxManifestRead)])
	l.read += int64(n)

	return n, err
}

// decodeSegments walks the segment array of a manifest.
func decodeSegments(dec *json.Decoder, fn func(manifestSegment) error) error {
	if err := expectDelim(dec, '['); err != nil {
		return err
	}

	for dec.More() {
		var seg manifestSegment

		if err := decodeValue(dec, &seg); err != nil {
			return err
		}

		// The error of the caller belongs to the caller, and is handed back as
		// it is rather than as something wrong with the manifest.
		if err := fn(seg); err != nil {
			return err
		}
	}

	// The closing bracket has to be consumed, so that whatever follows the
	// array is read as a field of the manifest and not as another segment.
	return expectDelim(dec, ']')
}

// decodeValue reads one value of a manifest. A manifest that does not hold what
// it says it holds cannot be turned into a list of segments, whichever of its
// fields it broke on, so every way of failing to read one is reported as the
// same thing.
func decodeValue(dec *json.Decoder, v any) error {
	if err := dec.Decode(v); err != nil {
		return readErr(err)
	}

	return nil
}

// readErr classifies an error of reading a manifest. One the bytes of the
// manifest caused, which do not parse, hold the wrong type or end early, is
// ErrManifestUnusable. Any other is the storage failing to serve them, which
// a store marks errclass.ErrStorage whatever the error is, or the run stopping
// the read; it says nothing about the manifest and is returned as it is.
func readErr(err error) error {
	var (
		syntaxErr *json.SyntaxError
		typeErr   *json.UnmarshalTypeError
	)

	if errors.Is(err, errclass.ErrStorage) {
		return fmt.Errorf("failed to read manifest: %w", err)
	}

	if errors.Is(err, errValueTooLarge) {
		return err
	}

	if errors.As(err, &syntaxErr) || errors.As(err, &typeErr) ||
		errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return fmt.Errorf("%w: %w", ErrManifestUnusable, err)
	}

	return fmt.Errorf("failed to read manifest: %w", err)
}

// decodePartition reads the partition a manifest belongs to, which it writes as
// a number, into the name of the directory holding that partition. The name
// locates the segments the manifest names by their bare file name, so it is
// held to naming one directory of the data directory: a number has to be a
// partition id, and a name one path element.
func decodePartition(dec *json.Decoder, out *string) error {
	var raw json.RawMessage

	if err := decodeValue(dec, &raw); err != nil {
		return err
	}

	// A partition written as null is one the manifest does not name.
	if string(raw) == "null" {
		return nil
	}

	// A number names a partition and a string a directory, whatever the
	// string holds: a quoted number is a name too.
	var number json.Number
	if len(raw) > 0 && raw[0] != '"' && json.Unmarshal(raw, &number) == nil {
		digits := number.String()

		id, ok := parsePartitionID(digits)
		if !ok || strconv.Itoa(id) != digits {
			return fmt.Errorf("%w: partition %s is not a partition id", ErrManifestUnusable, digits)
		}

		*out = partitionDirPrefix + digits

		return nil
	}

	// A manifest that names its partition directly is taken at its word, as
	// long as the word names one directory.
	var name string
	if err := json.Unmarshal(raw, &name); err != nil {
		return readErr(err)
	}

	if !isPathElement(name) {
		return fmt.Errorf("%w: partition %q does not name a directory", ErrManifestUnusable, name)
	}

	*out = name

	return nil
}

// isPathElement reports whether name is one element of a path, which joined to
// a directory stays in it.
func isPathElement(name string) bool {
	return name != "" && name != currentDir && name != parentDir && !strings.ContainsAny(name, `/\`) &&
		isName(name)
}

// skipValue reads one value of a manifest without keeping it. It is read token
// by token, so a value of many parts, as large as the manifest may be, is not
// held whole.
func skipValue(dec *json.Decoder) error {
	depth := 0

	for {
		tok, err := dec.Token()
		if err != nil {
			return readErr(err)
		}

		if delim, ok := tok.(json.Delim); ok {
			switch delim {
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
		}

		if depth == 0 {
			return nil
		}
	}
}

// isManifestIssue reports whether err, met reading a manifest, is an issue of
// the manifest a restore trips over, rather than the storage failing or the run
// stopping the read.
func isManifestIssue(ctx context.Context, err error) bool {
	return ctx.Err() == nil && (errors.Is(err, ErrManifestUnusable) || errors.Is(err, ErrSegmentMissing))
}

// readKey reads the name of the next field of an object.
func readKey(dec *json.Decoder) (string, error) {
	tok, err := dec.Token()
	if err != nil {
		return "", readErr(err)
	}

	key, ok := tok.(string)
	if !ok {
		return "", fmt.Errorf("%w: expected a field name, got %v", ErrManifestUnusable, tok)
	}

	return key, nil
}

// expectDelim consumes one delimiter, refusing a manifest shaped differently
// from what it must be.
func expectDelim(dec *json.Decoder, want json.Delim) error {
	tok, err := dec.Token()
	if err != nil {
		return fmt.Errorf("expected %q: %w", want, readErr(err))
	}

	if got, ok := tok.(json.Delim); !ok || got != want {
		return fmt.Errorf("%w: expected %q, got %v", ErrManifestUnusable, want, tok)
	}

	return nil
}

// check refuses a segment recorded without a size or a checksum. The server
// takes such a manifest entry for a malformed one and aborts the restore on it.
func (m manifestSegment) check() error {
	switch {
	case m.Size == nil:
		return fmt.Errorf("%w: segment %q is recorded without a size",
			ErrManifestUnusable, m.SegmentName)
	case m.Checksum == nil:
		return fmt.Errorf("%w: segment %q is recorded without a checksum",
			ErrManifestUnusable, m.SegmentName)
	default:
		return nil
	}
}

// resolve turns the name a manifest records into the path of the segment in the
// storage.
//
// A manifest names a segment by its path from the path the backup was written
// under, prefix, the backup id included: the server leaves its own path out of
// what it records. Such a path has to start with backupID, so a manifest
// cannot point at a segment of another backup or at any other object of the
// storage. It also has to lead into the data directory, data, and into the
// directory of the partition the manifest belongs to when the manifest names
// one, so a manifest cannot point at a segment of another partition or of
// another stream. A name without a slash is taken to be a file name in the data
// directory of the partition the manifest belongs to, so that a manifest
// written the short way is still usable.
func (m manifestSegment) resolve(prefix, backupID, data, partition string) (string, error) {
	// The name is taken as it is recorded, as a restore takes it: one with
	// spaces around it is not the same object as one without.
	name := m.SegmentName

	// named is the part of the path the manifest says, which is what is held
	// to the names a storage holds; the rest is the layout of the backup.
	var resolved, named string

	switch {
	case name == "":
		return "", fmt.Errorf("%w: it records a segment without a name", ErrManifestUnusable)
	case name == currentDir || name == parentDir:
		return "", fmt.Errorf("%w: segment %q points outside the storage", ErrManifestUnusable, name)
	case strings.Contains(name, "/"):
		named = path.Clean(name)
		if path.IsAbs(named) || leavesRoot(named) {
			return "", fmt.Errorf("%w: segment %q points outside the storage", ErrManifestUnusable, name)
		}

		if !strings.HasPrefix(named, backupID+"/") {
			return "", fmt.Errorf("%w: segment %q points outside backup %q",
				ErrManifestUnusable, name, backupID)
		}

		resolved = path.Join(prefix, named)

		// A restore of the partition the manifest belongs to loads what the
		// manifest records, so a segment of another partition, or of another
		// stream, would restore records the partition does not hold.
		home := path.Join(data, partition)
		if !strings.HasPrefix(resolved, home+"/") {
			return "", fmt.Errorf("%w: segment %q is not in %q",
				ErrManifestUnusable, name, home)
		}
	default:
		named = path.Join(partition, name)
		resolved = path.Join(data, named)
	}

	if !isStoragePath(named) || len(resolved) > maxKeyLength {
		return "", fmt.Errorf("%w: segment %q is no name a storage holds", ErrManifestUnusable, name)
	}

	return resolved, nil
}

const (
	// maxKeyLength is the longest key of an object storage, in bytes.
	maxKeyLength = 1024
	// maxNameLength is the longest name of a file, in bytes.
	maxNameLength = 255
)

// isStoragePath reports whether a storage can hold an object at storagePath as
// far as its elements go: no control character, and no element longer than a
// file name. The length of the whole key is the caller's to check. A path no
// storage holds says something about the manifest naming it, rather than about
// the storage asked for it.
func isStoragePath(storagePath string) bool {
	for elem := range strings.SplitSeq(storagePath, "/") {
		if !isName(elem) {
			return false
		}
	}

	return true
}

// isName reports whether name can be the name of a file: no longer than a file
// name, and holding no control character.
func isName(name string) bool {
	if len(name) > maxNameLength {
		return false
	}

	return !strings.ContainsFunc(name, unicode.IsControl)
}
