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

package rest_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/apache/iceberg-go/view"
	"github.com/stretchr/testify/require"
)

func TestRollbackViewRESTRequest(t *testing.T) {
	data, err := os.ReadFile("../../view/testdata/view-metadata.json")
	require.NoError(t, err)
	metadata, err := view.ParseMetadataBytes(data)
	require.NoError(t, err)
	builder, err := view.MetadataBuilderFromBase(metadata)
	require.NoError(t, err)
	require.NoError(t, view.NewSetCurrentVersionUpdate(1).Apply(builder))
	rolledBack, err := builder.Build()
	require.NoError(t, err)
	updatedJSON, err := json.Marshal(rolledBack.Metadata)
	require.NoError(t, err)

	type requestBody struct {
		Identifier struct {
			Namespace []string `json:"namespace"`
			Name      string   `json:"name"`
		} `json:"identifier"`
		Requirements []struct {
			Type string `json:"type"`
			UUID string `json:"uuid"`
		} `json:"requirements"`
		Updates []struct {
			Action    string `json:"action"`
			VersionID int64  `json:"view-version-id"`
		} `json:"updates"`
	}
	for _, tc := range []struct {
		name      string
		version   int64
		wantPost  bool
		wantError bool
	}{
		{"retained version", 1, true, false},
		{"current version", 2, false, false},
		{"missing version", 99, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests := make(chan requestBody, 1)
			var posts atomic.Int32
			mux := http.NewServeMux()
			mux.HandleFunc("/v1/config", func(w http.ResponseWriter, _ *http.Request) {
				if err := json.NewEncoder(w).Encode(map[string]any{"defaults": map[string]any{}, "overrides": map[string]any{}, "endpoints": rest.AllEndpointStrings}); err != nil {
					t.Errorf("write config: %v", err)
				}
			})
			mux.HandleFunc("/v1/namespaces/db/views/view", func(w http.ResponseWriter, req *http.Request) {
				response := data
				if req.Method == http.MethodPost {
					posts.Add(1)
					var body requestBody
					if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
						http.Error(w, err.Error(), http.StatusBadRequest)

						return
					}
					select {
					case requests <- body:
					default:
					}
					response = updatedJSON
				} else if req.Method != http.MethodGet {
					http.Error(w, "unexpected method", http.StatusMethodNotAllowed)

					return
				}
				if err := json.NewEncoder(w).Encode(map[string]any{"metadata-location": "metadata.json", "metadata": json.RawMessage(response)}); err != nil {
					t.Errorf("write response: %v", err)
				}
			})
			server := httptest.NewServer(mux)
			defer server.Close()
			cat, err := rest.NewCatalog(t.Context(), "rest", server.URL)
			require.NoError(t, err)
			defer cat.Close()
			result, err := catalog.RollbackView(t.Context(), cat, table.Identifier{"db", "view"}, tc.version)
			if tc.wantError {
				require.ErrorIs(t, err, iceberg.ErrInvalidArgument)
			} else {
				require.NoError(t, err)
				require.Equal(t, tc.version, result.CurrentVersion().VersionID)
			}
			if !tc.wantPost {
				require.Zero(t, posts.Load())

				return
			}
			require.EqualValues(t, 1, posts.Load())
			body := <-requests
			require.Equal(t, []string{"db"}, body.Identifier.Namespace)
			require.Equal(t, "view", body.Identifier.Name)
			require.Len(t, body.Requirements, 1)
			require.Equal(t, "assert-view-uuid", body.Requirements[0].Type)
			require.Equal(t, metadata.ViewUUID().String(), body.Requirements[0].UUID)
			require.Len(t, body.Updates, 1)
			require.Equal(t, "set-current-view-version", body.Updates[0].Action)
			require.Equal(t, int64(1), body.Updates[0].VersionID)
		})
	}
}
