// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package internal

import (
	"bytes"
	"context"
	"strconv"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/stretchr/testify/require"
)

func compressionField(id int, name string, typ arrow.DataType) arrow.Field {
	return arrow.Field{
		Name: name, Type: typ,
		Metadata: arrow.NewMetadata([]string{"PARQUET:field_id"}, []string{strconv.Itoa(id)}),
	}
}

func TestParquetColumnCompressionOptions(t *testing.T) {
	fileSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.PrimitiveTypes.String},
		iceberg.NestedField{ID: 3, Name: "items", Type: &iceberg.ListType{
			ElementID: 4, Element: iceberg.PrimitiveTypes.Int32,
		}},
	)
	arrowSchema := arrow.NewSchema([]arrow.Field{
		compressionField(1, "id", arrow.PrimitiveTypes.Int32),
		compressionField(2, "payload", arrow.BinaryTypes.String),
		compressionField(3, "items", arrow.ListOfField(compressionField(4, "element", arrow.PrimitiveTypes.Int32))),
	}, nil)
	format := parquetFormat{}
	props := iceberg.Properties{
		ParquetCompressionKey:                                     "zstd",
		ParquetCompressionLevelKey:                                "9",
		ParquetCompressionColumnCodecKeyPrefix + ".id":            "SNAPPY",
		ParquetCompressionColumnCodecKeyPrefix + ".items.element": "gzip",
		ParquetCompressionColumnLevelKeyPrefix + ".items.element": "6",
		ParquetCompressionColumnLevelKeyPrefix + ".payload":       "3",
	}

	config, ok := format.GetWriteProperties(props).(parquetColumnCompressionConfig)
	require.True(t, ok)
	opts, err := config.forSchema(fileSchema, arrowSchema, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	wp := parquet.NewWriterProperties(opts...)

	require.Equal(t, compress.Codecs.Zstd, wp.Compression())
	require.Equal(t, 9, wp.CompressionLevel())
	require.Equal(t, compress.Codecs.Snappy, wp.CompressionFor("id"))
	require.Equal(t, compress.DefaultCompressionLevel, wp.CompressionLevelFor("id"))
	require.Equal(t, compress.Codecs.Zstd, wp.CompressionFor("payload"))
	require.Equal(t, 3, wp.CompressionLevelFor("payload"))
	require.Equal(t, compress.Codecs.Gzip, wp.CompressionFor("items.list.element"))
	require.Equal(t, 6, wp.CompressionLevelFor("items.list.element"))
}

func TestParquetColumnCompressionInvalidValues(t *testing.T) {
	fileSchema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32,
	})
	arrowSchema := arrow.NewSchema([]arrow.Field{
		compressionField(1, "id", arrow.PrimitiveTypes.Int32),
	}, nil)
	tests := []struct {
		name  string
		props iceberg.Properties
		want  string
	}{
		{"unknown codec", iceberg.Properties{ParquetCompressionColumnCodecKeyPrefix + ".id": "invalid"}, "unsupported Parquet compression codec"},
		{"non-numeric level", iceberg.Properties{ParquetCompressionColumnLevelKeyPrefix + ".id": "abc"}, "invalid Parquet compression level"},
		{"oversized level", iceberg.Properties{ParquetCompressionColumnLevelKeyPrefix + ".id": "2147483648"}, "invalid Parquet compression level"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			config := (parquetFormat{}).GetWriteProperties(tt.props).(parquetColumnCompressionConfig)
			_, err := config.forSchema(fileSchema, arrowSchema, pqarrow.DefaultWriterProps())
			require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			require.ErrorContains(t, err, tt.want)
		})
	}
}

func TestParquetColumnCompressionMissingFieldIsIgnored(t *testing.T) {
	fileSchema := iceberg.NewSchema(0, iceberg.NestedField{
		ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32,
	})
	arrowSchema := arrow.NewSchema([]arrow.Field{
		compressionField(1, "id", arrow.PrimitiveTypes.Int32),
	}, nil)
	props := iceberg.Properties{ParquetCompressionColumnCodecKeyPrefix + ".missing": "bad-codec"}
	config := (parquetFormat{}).GetWriteProperties(props).(parquetColumnCompressionConfig)
	opts, err := config.forSchema(fileSchema, arrowSchema, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.Equal(t, compress.Codecs.Zstd, parquet.NewWriterProperties(opts...).CompressionFor("id"))
}

func TestParquetColumnCompressionWritesMixedCodecs(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)

	fileSchema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int32},
		iceberg.NestedField{ID: 2, Name: "payload", Type: iceberg.PrimitiveTypes.String},
	)
	arrowSchema := arrow.NewSchema([]arrow.Field{
		compressionField(1, "id", arrow.PrimitiveTypes.Int32),
		compressionField(2, "payload", arrow.BinaryTypes.String),
	}, nil)
	builder := array.NewRecordBuilder(mem, arrowSchema)
	defer builder.Release()
	builder.Field(0).(*array.Int32Builder).AppendValues([]int32{1, 2, 3}, nil)
	builder.Field(1).(*array.StringBuilder).AppendValues([]string{"a", "bb", "ccc"}, nil)
	batch := builder.NewRecordBatch()
	defer batch.Release()

	props := iceberg.Properties{
		ParquetCompressionKey:                          "zstd",
		ParquetCompressionLevelKey:                     "9",
		ParquetCompressionColumnCodecKeyPrefix + ".id": "snappy",
	}
	format := parquetFormat{}
	fs := iceio.NewMemFS()
	const path = "mem://column-compression/data.parquet"
	writer, err := format.NewFileWriter(context.Background(), fs, nil, WriteFileInfo{
		FileSchema: fileSchema,
		Spec:       *iceberg.UnpartitionedSpec,
		FileName:   path,
		WriteProps: format.GetWriteProperties(props),
		StatsCols: map[int]StatisticsCollector{
			1: {FieldID: 1, Mode: MetricsMode{Typ: MetricModeFull}, ColName: "id", IcebergTyp: iceberg.PrimitiveTypes.Int32},
			2: {FieldID: 2, Mode: MetricsMode{Typ: MetricModeFull}, ColName: "payload", IcebergTyp: iceberg.PrimitiveTypes.String},
		},
	}, arrowSchema)
	require.NoError(t, err)
	require.NoError(t, writer.Write(batch))
	_, err = writer.Close()
	require.NoError(t, err)

	data, err := fs.ReadFile(path)
	require.NoError(t, err)
	rdr, err := file.NewParquetReader(bytes.NewReader(data))
	require.NoError(t, err)
	defer rdr.Close()
	rg := rdr.MetaData().RowGroup(0)
	first, err := rg.ColumnChunk(0)
	require.NoError(t, err)
	second, err := rg.ColumnChunk(1)
	require.NoError(t, err)
	require.Equal(t, compress.Codecs.Snappy, first.Compression())
	require.Equal(t, compress.Codecs.Zstd, second.Compression())
}
