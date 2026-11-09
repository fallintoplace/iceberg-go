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
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/stretchr/testify/assert"
)

func TestBloomBytesMatchPhysicalTypeAfterSchemaPromotion(t *testing.T) {
	tests := []struct {
		name string
		physicalType parquet.Type
		typeLen int
		literals [][]byte
		canPrune bool
	}{
		{"int32 file, int64 query", parquet.Types.Int32, 0, [][]byte{make([]byte, 8)}, false},
		{"float32 file, double query", parquet.Types.Float, 0, [][]byte{make([]byte, 8)}, false},
		{"matching int32", parquet.Types.Int32, 0, [][]byte{make([]byte, 4)}, true},
		{"matching int64", parquet.Types.Int64, 0, [][]byte{make([]byte, 8)}, true},
		{"matching float32", parquet.Types.Float, 0, [][]byte{make([]byte, 4)}, true},
		{"mixed IN literal widths", parquet.Types.Int32, 0, [][]byte{make([]byte, 4), make([]byte, 8)}, false},
		{"matching fixed bytes", parquet.Types.FixedLenByteArray, 16, [][]byte{make([]byte, 16)}, true},
		{"wrong fixed length", parquet.Types.FixedLenByteArray, 16, [][]byte{make([]byte, 8)}, false},
		{"variable-length bytes", parquet.Types.ByteArray, 0, [][]byte{[]byte("test")}, true},
		{"unsupported physical type", parquet.Types.Boolean, 0, [][]byte{{1}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.canPrune, bloomBytesMatchPhysicalType(tt.physicalType, tt.typeLen, tt.literals))
		})
	}
}
