// Copyright 2017 Percona LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package shared

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/mongo/options"
)

func TestRedactMongoUri(t *testing.T) {
	tests := []struct {
		name     string
		uri      string
		expected string
	}{
		{
			name:     "standard mongodb URI with credentials",
			uri:      "mongodb://mongodb_exporter:s3cr3tpassw0rd@localhost:27017",
			expected: "mongodb://****:****@localhost:27017",
		},
		{
			name:     "mongodb+srv URI with credentials",
			uri:      "mongodb+srv://mongodb_exporter:s3cr3tpassw0rd@cluster.example.com/admin",
			expected: "mongodb+srv://****:****@cluster.example.com",
		},
		{
			name:     "URI with @ in query param and no auth",
			uri:      "mongodb://localhost:27017/admin?appName=user@host",
			expected: "mongodb://localhost:27017/admin?appName=user@host",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			actual := RedactMongoUri(tc.uri)
			assert.Equal(t, tc.expected, actual)
		})
	}
}

func TestMongoClient(t *testing.T) {
	client, err := MongoClient(context.Background(), &options.ClientOptions{})
	require.Nil(t, err)
	require.NotNil(t, client)
	defer client.Disconnect(context.Background())

	serverVersion, err := MongoClientServerVersion(context.Background(), client)
	assert.NoError(t, err)
	assert.NotEmpty(t, serverVersion)

	nodeType, err := MongoClientNodeType(context.Background(), client)
	assert.NoError(t, err)
	assert.Equal(t, "mongod", nodeType)
}

func TestTestConnection(t *testing.T) {
	client, err := MongoClient(context.Background(), &options.ClientOptions{})
	require.Nil(t, err)
	require.NotNil(t, client)
	defer client.Disconnect(context.Background())

	_, err = TestConnection(context.Background(), client)
	require.NoError(t, err)
}
