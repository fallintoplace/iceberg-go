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
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMetadataLogsAllowCloseTimestampsAndClockSkew(t *testing.T) {
	const firstTimestamp = int64(1_000_000)

	tests := []struct {
		name            string
		secondTimestamp int64
		wantValid       bool
	}{
		{"commits-ten-ms-apart", firstTimestamp + 10, true},
		{"same-timestamp", firstTimestamp, true},
		{"clock-skew-within-tolerance", firstTimestamp - oneMinuteInMs + 1, true},
		{"clock-skew-at-tolerance", firstTimestamp - oneMinuteInMs, true},
		{"clock-skew-exceeds-tolerance", firstTimestamp - oneMinuteInMs - 1, false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			metadata := commonMetadata{
				LastUpdatedMS: firstTimestamp + 10_000,
				SnapshotLog: []SnapshotLogEntry{
					{SnapshotID: 1, TimestampMs: firstTimestamp},
					{SnapshotID: 2, TimestampMs: tt.secondTimestamp},
				},
				MetadataLog: []MetadataLogEntry{
					{MetadataFile: "v1.metadata.json", TimestampMs: firstTimestamp},
					{MetadataFile: "v2.metadata.json", TimestampMs: tt.secondTimestamp},
				},
			}

			checks := []struct {
				name     string
				validate func() error
			}{
				{"snapshot-log", metadata.validateChronologicalSnapshotLogs},
				{"metadata-log", metadata.validateChronologicalMetadataLogs},
			}

			for _, check := range checks {
				t.Run(check.name, func(t *testing.T) {
					err := check.validate()
					if tt.wantValid {
						require.NoError(t, err)
					} else {
						require.ErrorIs(t, err, ErrInvalidMetadata)
					}
				})
			}
		})
	}
}
