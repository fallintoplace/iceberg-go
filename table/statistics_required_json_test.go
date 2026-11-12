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

package table

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStatisticsJSONRequiresFields(t *testing.T) {
	tests := []struct {
		name     string
		valid    string
		required []string
		decode   func([]byte) error
	}{
		{
			name:  "statistics file",
			valid: `{"snapshot-id":1,"statistics-path":"s3://bucket/stats.puffin","file-size-in-bytes":10,"file-footer-size-in-bytes":2,"blob-metadata":[]}`,
			required: []string{
				"snapshot-id", "statistics-path", "file-size-in-bytes",
				"file-footer-size-in-bytes", "blob-metadata",
			},
			decode: func(data []byte) error {
				var value StatisticsFile
				return json.Unmarshal(data, &value)
			},
		},
		{
			name:     "blob metadata",
			valid:    `{"type":"vendor-sketch-v1","snapshot-id":1,"sequence-number":0,"fields":[]}`,
			required: []string{"type", "snapshot-id", "sequence-number", "fields"},
			decode: func(data []byte) error {
				var value BlobMetadata
				return json.Unmarshal(data, &value)
			},
		},
		{
			name:     "partition statistics file",
			valid:    `{"snapshot-id":1,"statistics-path":"s3://bucket/partition-stats.parquet","file-size-in-bytes":10}`,
			required: []string{"snapshot-id", "statistics-path", "file-size-in-bytes"},
			decode: func(data []byte) error {
				var value PartitionStatisticsFile
				return json.Unmarshal(data, &value)
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.NoError(t, tt.decode([]byte(tt.valid)))

			var original map[string]json.RawMessage
			require.NoError(t, json.Unmarshal([]byte(tt.valid), &original))
			for _, field := range tt.required {
				t.Run(field, func(t *testing.T) {
					for _, mode := range []string{"missing", "null"} {
						t.Run(mode, func(t *testing.T) {
							fields := make(map[string]json.RawMessage, len(original))
							for key, value := range original {
								fields[key] = value
							}
							if mode == "missing" {
								delete(fields, field)
							} else {
								fields[field] = json.RawMessage("null")
							}
							data, err := json.Marshal(fields)
							require.NoError(t, err)
							require.ErrorContains(t, tt.decode(data), field)
						})
					}
				})
			}
		})
	}
}

func TestStatisticsJSONRejectsMalformedNestedBlob(t *testing.T) {
	var stats StatisticsFile
	err := json.Unmarshal([]byte(`{
		"snapshot-id":1,
		"statistics-path":"s3://bucket/stats.puffin",
		"file-size-in-bytes":10,
		"file-footer-size-in-bytes":2,
		"blob-metadata":[{"type":"vendor-sketch-v1","snapshot-id":1,"fields":[]}]
	}`), &stats)
	require.ErrorContains(t, err, "sequence-number")
}

func TestStatisticsJSONFailedDecodeKeepsReceiver(t *testing.T) {
	stats := StatisticsFile{SnapshotID: 123, StatisticsPath: "original"}
	require.ErrorContains(t, json.Unmarshal([]byte(`{"snapshot-id":456}`), &stats), "statistics-path")
	require.Equal(t, int64(123), stats.SnapshotID)
	require.Equal(t, "original", stats.StatisticsPath)
}
