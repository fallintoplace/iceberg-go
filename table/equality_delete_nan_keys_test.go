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
	"bytes"
	"math"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

// Java's Float.floatToIntBits and Double.doubleToLongBits fold all NaN
// bit patterns into one equality class. Both key encoding paths must agree.
func TestEqualityDeleteNaNKeys(t *testing.T) {
	t.Run("float32", func(t *testing.T) {
		builder := array.NewFloat32Builder(memory.DefaultAllocator)
		defer builder.Release()

		builder.Append(math.Float32frombits(0x7fc00000))
		builder.Append(math.Float32frombits(0xffa12345))
		values := builder.NewFloat32Array()
		defer values.Release()

		assertCanonicalNaNEqualityDeleteKeys(t, values)
	})

	t.Run("float64", func(t *testing.T) {
		builder := array.NewFloat64Builder(memory.DefaultAllocator)
		defer builder.Release()

		builder.Append(math.Float64frombits(0x7ff8000000000000))
		builder.Append(math.Float64frombits(0xfff0000000000001))
		values := builder.NewFloat64Array()
		defer values.Release()

		assertCanonicalNaNEqualityDeleteKeys(t, values)
	})
}

func assertCanonicalNaNEqualityDeleteKeys(t *testing.T, values arrow.Array) {
	t.Helper()

	encoder := makeColEncoder(values)
	for _, tc := range []struct {
		name   string
		encode func(buf *bytes.Buffer, row int)
	}{
		{"generic", func(buf *bytes.Buffer, row int) {
			encodeArrowValue(buf, values, row)
		}},
		{"typed", encoder},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var first, second bytes.Buffer
			tc.encode(&first, 0)
			tc.encode(&second, 1)
			if !bytes.Equal(first.Bytes(), second.Bytes()) {
				t.Fatalf("different NaN payloads must produce the same equality key: %x != %x",
					first.Bytes(), second.Bytes())
			}
		})
	}
}
