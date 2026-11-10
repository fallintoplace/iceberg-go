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

package iceberg

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestManifestPartitionSignedZeroBounds(t *testing.T) {
	tests := []struct {
		name                       string
		fieldType                  PrimitiveType
		positiveZero, negativeZero any
		nan                        any
		wantLower, wantUpper       []byte
	}{
		{
			name:         "float",
			fieldType:    PrimitiveTypes.Float32,
			positiveZero: float32(0),
			negativeZero: math.Float32frombits(0x80000000),
			nan:          float32(math.NaN()),
			wantLower:    []byte{0, 0, 0, 0x80},
			wantUpper:    []byte{0, 0, 0, 0},
		},
		{
			name:         "double",
			fieldType:    PrimitiveTypes.Float64,
			positiveZero: float64(0),
			negativeZero: math.Float64frombits(0x8000000000000000),
			nan:          math.NaN(),
			wantLower:    []byte{0, 0, 0, 0, 0, 0, 0, 0x80},
			wantUpper:    []byte{0, 0, 0, 0, 0, 0, 0, 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, ordering := range []struct {
				name   string
				values []any
			}{
				{"positive first", []any{tt.positiveZero, tt.negativeZero, tt.nan}},
				{"negative first", []any{tt.negativeZero, tt.positiveZero, tt.nan}},
			} {
				t.Run(ordering.name, func(t *testing.T) {
					stats, err := newPartitionFieldStat(tt.fieldType)
					require.NoError(t, err)
					for _, value := range ordering.values {
						require.NoError(t, stats.update(value))
					}

					summary := stats.toSummary()
					require.NotNil(t, summary.LowerBound)
					require.NotNil(t, summary.UpperBound)
					require.Equal(t, tt.wantLower, *summary.LowerBound)
					require.Equal(t, tt.wantUpper, *summary.UpperBound)
					require.False(t, summary.ContainsNull)
					require.NotNil(t, summary.ContainsNaN)
					require.True(t, *summary.ContainsNaN)
				})
			}
		})
	}
}
