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
	"math"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/stretchr/testify/require"
)

func TestStrictMetricsNotInNaNUpperBound(t *testing.T) {
	floatLower, err := iceberg.Float32Literal(5).MarshalBinary()
	require.NoError(t, err)
	floatNaN, err := iceberg.Float32Literal(float32(math.NaN())).MarshalBinary()
	require.NoError(t, err)
	floatUpper, err := iceberg.Float32Literal(7).MarshalBinary()
	require.NoError(t, err)

	doubleLower, err := iceberg.Float64Literal(5).MarshalBinary()
	require.NoError(t, err)
	doubleNaN, err := iceberg.Float64Literal(math.NaN()).MarshalBinary()
	require.NoError(t, err)
	doubleUpper, err := iceberg.Float64Literal(7).MarshalBinary()
	require.NoError(t, err)

	tests := []struct {
		name      string
		fieldType iceberg.Type
		lower     []byte
		nanUpper  []byte
		upper     []byte
		overlap   iceberg.BooleanExpression
		disjoint  iceberg.BooleanExpression
		notEqual  iceberg.BooleanExpression
	}{
		{
			name:      "float",
			fieldType: iceberg.PrimitiveTypes.Float32,
			lower:     floatLower,
			nanUpper:  floatNaN,
			upper:     floatUpper,
			overlap:   iceberg.NotIn(iceberg.Reference("value"), float32(5), float32(6)),
			disjoint:  iceberg.NotIn(iceberg.Reference("value"), float32(1), float32(2)),
			notEqual:  iceberg.NotEqualTo(iceberg.Reference("value"), float32(5)),
		},
		{
			name:      "double",
			fieldType: iceberg.PrimitiveTypes.Float64,
			lower:     doubleLower,
			nanUpper:  doubleNaN,
			upper:     doubleUpper,
			overlap:   iceberg.NotIn(iceberg.Reference("value"), float64(5), float64(6)),
			disjoint:  iceberg.NotIn(iceberg.Reference("value"), float64(1), float64(2)),
			notEqual:  iceberg.NotEqualTo(iceberg.Reference("value"), float64(5)),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			schema := iceberg.NewSchema(0,
				iceberg.NestedField{ID: 1, Name: "value", Type: tt.fieldType, Required: true},
			)
			// A legacy ORC upper bound may be NaN even with a numeric value present.
			file := &mockDataFile{
				path:        "file.orc",
				format:      iceberg.OrcFile,
				count:       2,
				valueCounts: map[int]int64{1: 2},
				nullCounts:  map[int]int64{1: 0},
				nanCounts:   map[int]int64{1: 1},
				lowerBounds: map[int][]byte{1: tt.lower},
				upperBounds: map[int][]byte{1: tt.nanUpper},
			}

			check := func(t *testing.T, expr iceberg.BooleanExpression, want bool) {
				t.Helper()
				eval, err := newStrictMetricsEvaluator(schema, expr, true, true)
				require.NoError(t, err)
				got, err := eval(file)
				require.NoError(t, err)
				require.Equal(t, want, got)
			}

			t.Run("overlapping_not_in", func(t *testing.T) {
				// The numeric value 5 does not match NOT IN (5, 6).
				check(t, tt.overlap, false)
			})
			t.Run("not_equal_control", func(t *testing.T) {
				check(t, tt.notEqual, false)
			})
			t.Run("disjoint_set", func(t *testing.T) {
				// The lower bound alone proves every row avoids (1, 2).
				check(t, tt.disjoint, true)
			})
			t.Run("numeric_upper_bound", func(t *testing.T) {
				file.upperBounds[1] = tt.upper
				check(t, tt.overlap, false)
			})
		})
	}
}
