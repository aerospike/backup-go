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

package backup

import (
	"bytes"
	"errors"
	"io"
	"log/slog"
	"testing"

	a "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/backup-go/mocks"
	"github.com/aerospike/backup-go/models"
	pipemocks "github.com/aerospike/backup-go/pipe/mocks"
	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type bufferWriteCloser struct {
	*bytes.Buffer
}

func (bwc *bufferWriteCloser) Close() error {
	return nil // no-op
}

func newBufferWriteCloser(buf *bytes.Buffer) io.WriteCloser {
	return &bufferWriteCloser{Buffer: buf}
}

func TestTokenWriter(t *testing.T) {
	t.Parallel()

	namespace := "test"
	set := ""

	key, aerr := a.NewKey(namespace, set, "key")
	if aerr != nil {
		panic(aerr)
	}

	expRecord := &models.Record{
		Record: &a.Record{
			Key: key,
			Bins: a.BinMap{
				"key0": "hi",
				"key1": 1,
			},
		},
	}
	recToken := models.NewRecordToken(expRecord, 0, nil)

	expUDF := &models.UDF{
		Name: "udf",
	}
	UDFToken := models.NewUDFToken(expUDF, 0)

	expSIndex := &models.SIndex{
		Name: "sindex",
	}
	SIndexToken := models.NewSIndexToken(expSIndex, 0)

	invalidToken := &models.Token{Type: models.TokenTypeInvalid}

	mockEncoder := mocks.NewMockEncoder(t)
	mockEncoder.EXPECT().EncodeToken(recToken, mock.Anything).RunAndReturn(func(_ *models.Token, dst []byte) ([]byte, error) {
		return append(dst, "encoded rec "...), nil
	})
	mockEncoder.EXPECT().EncodeToken(SIndexToken, mock.Anything).RunAndReturn(func(_ *models.Token, dst []byte) ([]byte, error) {
		return append(dst, "encoded sindex "...), nil
	})
	mockEncoder.EXPECT().EncodeToken(UDFToken, mock.Anything).RunAndReturn(func(_ *models.Token, dst []byte) ([]byte, error) {
		return append(dst, "encoded UDF "...), nil
	})
	mockEncoder.EXPECT().EncodeToken(invalidToken, mock.Anything).Return(nil, errors.New("error"))

	b := bytes.Buffer{}
	dst := newBufferWriteCloser(&b)
	writer := newTokenWriter(mockEncoder, dst, slog.Default(), nil)
	require.NotNil(t, writer)

	_, err := writer.Write(recToken)
	require.NoError(t, err)
	require.Equal(t, "encoded rec ", b.String())

	_, err = writer.Write(SIndexToken)
	require.NoError(t, err)
	require.Equal(t, "encoded rec encoded sindex ", b.String())

	_, err = writer.Write(UDFToken)
	require.NoError(t, err)
	require.Equal(t, "encoded rec encoded sindex encoded UDF ", b.String())

	_, err = writer.Write(&models.Token{Type: models.TokenTypeInvalid})
	require.Error(t, err)
	require.Equal(t, "encoded rec encoded sindex encoded UDF ", b.String())

	failRec := &models.Record{
		Record: &a.Record{},
	}
	failRecToken := models.NewRecordToken(failRec, 0, nil)
	mockEncoder.EXPECT().EncodeToken(failRecToken, mock.Anything).Return(nil, errors.New("error"))
	_, err = writer.Write(failRecToken)
	require.Error(t, err)

	err = writer.Close()
	require.NoError(t, err)
}

func TestTokenStatsWriter(t *testing.T) {
	t.Parallel()

	mockWriter := pipemocks.NewMockWriter(t)

	mockWriter.EXPECT().Write(models.NewRecordToken(&models.Record{}, 0, nil)).Return(1, nil)
	mockWriter.EXPECT().Write(models.NewSIndexToken(&models.SIndex{}, 0)).Return(1, nil)
	mockWriter.EXPECT().Write(models.NewUDFToken(&models.UDF{}, 0)).Return(1, nil)
	mockWriter.EXPECT().Write(&models.Token{Type: models.TokenTypeInvalid}).Return(0, errors.New("error"))
	mockWriter.EXPECT().Close().Return(nil)

	mockStats := mocks.NewMockstatsSetterToken(t)
	mockStats.EXPECT().AddUDFs(uint32(1))
	mockStats.EXPECT().AddSIndexes(uint32(1))

	writer := newWriterWithTokenStats(mockWriter, mockStats, slog.Default())
	require.NotNil(t, writer)

	_, err := writer.Write(models.NewRecordToken(&models.Record{}, 0, nil))
	require.NoError(t, err)

	_, err = writer.Write(models.NewSIndexToken(&models.SIndex{}, 0))
	require.NoError(t, err)

	_, err = writer.Write(models.NewUDFToken(&models.UDF{}, 0))
	require.NoError(t, err)

	_, err = writer.Write(&models.Token{Type: models.TokenTypeInvalid})
	require.Error(t, err)

	err = writer.Close()
	require.NoError(t, err)
}

func TestTokenStatsWriterWriterFailed(t *testing.T) {
	t.Parallel()

	mockWriter := pipemocks.NewMockWriter(t)

	mockWriter.EXPECT().Write(models.NewSIndexToken(&models.SIndex{}, 0)).Return(0, errors.New("error"))

	mockStats := mocks.NewMockstatsSetterToken(t)

	writer := newWriterWithTokenStats(mockWriter, mockStats, slog.Default())
	require.NotNil(t, writer)

	_, err := writer.Write(models.NewSIndexToken(&models.SIndex{}, 0))
	require.Error(t, err)
}

func TestTokenWriter_SendsStateOncePerPage(t *testing.T) {
	t.Parallel()

	const writerNumber = 3

	// The buffer only makes the test independent of a receiver.
	states := make(chan models.PartitionFilterSerialized, 10)
	encoder := NewEncoder("test", false, false, models.SIndexInfo{})
	w := newTokenWriter(encoder, nopWriteCloser{Writer: io.Discard}, slog.Default(), newStateInfo(states, writerNumber))

	key, aErr := a.NewKey("test", "", "key")
	require.NoError(t, aErr)

	write := func(filter *models.PartitionFilterSerialized) {
		_, err := w.Write(models.NewAerospikeRecordToken(&a.Record{Key: key}, filter))
		require.NoError(t, err)
	}

	first, second := &models.PartitionFilterSerialized{Begin: 1}, &models.PartitionFilterSerialized{Begin: 2}
	for _, filter := range []*models.PartitionFilterSerialized{first, first, first, second, second} {
		write(filter)
	}

	require.Len(t, states, 2)

	for _, begin := range []int{1, 2} {
		state := <-states
		require.Equal(t, begin, state.Begin)
		require.Equal(t, writerNumber, state.N)
	}
}
