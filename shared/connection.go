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
	"encoding/json"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/bson"
	"go.mongodb.org/mongo-driver/mongo"
	"go.mongodb.org/mongo-driver/mongo/options"

	"github.com/shatteredsilicon/mongodb_exporter/internal/redact"
)

func RedactMongoUri(uri string) string {
	var scheme string
	switch {
	case strings.HasPrefix(uri, "mongodb://"):
		scheme = "mongodb://"
	case strings.HasPrefix(uri, "mongodb+srv://"):
		scheme = "mongodb+srv://"
	default:
		return uri
	}

	if strings.Contains(uri, "@") {
		parsed, err := url.Parse(uri)
		if err != nil {
			return redact.MongoURI(uri)
		}
		if parsed.User != nil {
			_, hasPassword := parsed.User.Password()
			if parsed.User.Username() != "" && hasPassword {
				return scheme + "****:****@" + parsed.Host
			}
		}
	}
	return uri
}

type MongoSessionOpts struct {
	URI                   string
	TLSConnection         bool
	TLSCertificateFile    string
	TLSPrivateKeyFile     string
	TLSCaFile             string
	TLSHostnameValidation bool
	PoolLimit             int
	SocketTimeout         time.Duration
	SyncTimeout           time.Duration
}

// MongoClient connects to MongoDB and returns ready to use MongoDB client.
func MongoClient(ctx context.Context, opts *options.ClientOptions) (*mongo.Client, error) {
	client, err := mongo.Connect(ctx, opts)
	if err != nil {
		return nil, err
	}

	return client, nil
}

func MongoClientServerVersion(ctx context.Context, client *mongo.Client) (string, error) {
	buildInfo, err := getBuildInfo(ctx, client)
	if err != nil {
		slog.Error(fmt.Sprintf("Could not get MongoDB BuildInfo: %s!", err))
		return "unknown", err
	}
	return buildInfo.Version, nil
}

func MongoClientNodeType(ctx context.Context, client *mongo.Client) (string, error) {
	masterDoc := struct {
		SetName interface{} `bson:"setName"`
		Hosts   interface{} `bson:"hosts"`
		Msg     string      `bson:"msg"`
	}{}
	err := client.Database("admin").RunCommand(ctx, bson.D{{Key: "isMaster", Value: 1}}).Decode(&masterDoc)
	if err != nil {
		slog.Error(fmt.Sprintf("Got unknown node type: %s", err))
		return "unknown", err
	}

	if masterDoc.SetName != nil || masterDoc.Hosts != nil {
		return "replset", nil
	} else if masterDoc.Msg == "isdbgrid" {
		// isdbgrid is always the msg value when calling isMaster on a mongos
		// see http://docs.mongodb.org/manual/core/sharded-cluster-query-router/
		return "mongos", nil
	}
	return "mongod", nil
}

// TestConnection connects to MongoDB and returns BuildInfo.
func TestConnection(ctx context.Context, client *mongo.Client) ([]byte, error) {
	buildInfo, err := getBuildInfo(ctx, client)
	if err != nil {
		return nil, fmt.Errorf("cannot get buildInfo() for MongoDB: %s", err.Error())
	}

	b, err := json.MarshalIndent(buildInfo, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("cannot create json: %s", err)
	}

	return b, nil
}
