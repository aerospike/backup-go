// Copyright 2024-2026 Aerospike, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//go:build integration

package e2e

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	awsS3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// The MinIO account, and the bucket startMinIO creates.
const (
	minioRootUser     = "minioadmin"
	minioRootPassword = "minioadmin123"

	s3Bucket = "backup-go-e2e"
	s3Region = "us-east-1"
	// s3Profile names the MinIO credentials in the node's ~/.aws/credentials. The
	// server takes no keys in its commands: a request names only this profile.
	s3Profile = "e2e-minio"
	// s3WrongProfile is a profile in the node's credentials file whose keys MinIO
	// rejects, so a request naming it fails only if the node reads the profile.
	s3WrongProfile = "e2e-wrong"
)

const (
	// minioImage is the image scripts/integration-services.sh runs, so it is cached.
	minioImage   = "coollabsio/minio:RELEASE.2025-10-15T17-29-55Z"
	minioAPIPort = "9000/tcp"
)

// startMinIO starts MinIO, creates s3Bucket in it, and returns its endpoint on this
// host's LAN address with a client of it. The Aerospike node uploads to MinIO from
// inside Docker and the tests read it from the host, so neither localhost nor
// host.docker.internal works for both.
func (s *Suite) startMinIO() (string, *awsS3.Client) {
	ctx := s.T().Context()

	minio, err := testcontainers.Run(ctx, minioImage,
		testcontainers.WithExposedPorts(minioAPIPort),
		testcontainers.WithEnv(map[string]string{
			"MINIO_ROOT_USER":     minioRootUser,
			"MINIO_ROOT_PASSWORD": minioRootPassword,
		}),
		testcontainers.WithCmd("server", "/data"),
		testcontainers.WithWaitStrategy(wait.ForHTTP("/minio/health/live").WithPort(minioAPIPort)),
	)
	if minio != nil {
		s.terminateOnCleanup(minio, "minio")
	}

	s.Require().NoError(err)

	mapped, err := minio.MappedPort(ctx, minioAPIPort)
	s.Require().NoError(err)

	lanAddress, err := hostLANAddress(ctx)
	s.Require().NoError(err)

	endpoint := "http://" + net.JoinHostPort(lanAddress, strconv.Itoa(int(mapped.Num())))
	client := s3Client(ctx, s, endpoint)

	_, err = client.CreateBucket(ctx, &awsS3.CreateBucketInput{Bucket: aws.String(s3Bucket)})
	s.Require().NoError(err)

	return endpoint, client
}

// s3Client returns a client of the MinIO at endpoint that authenticates as its root user.
func s3Client(ctx context.Context, s *Suite, endpoint string) *awsS3.Client {
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(s3Region),
		config.WithCredentialsProvider(credentials.StaticCredentialsProvider{
			Value: aws.Credentials{AccessKeyID: minioRootUser, SecretAccessKey: minioRootPassword},
		}),
	)
	s.Require().NoError(err)

	return awsS3.NewFromConfig(cfg, func(o *awsS3.Options) {
		o.BaseEndpoint = aws.String(endpoint)
		o.UsePathStyle = true
	})
}

// awsCredentials is the shared credentials file the node reads s3Profile from. It
// holds the default profile too, for a request that names none, and s3WrongProfile.
func awsCredentials() string {
	var file strings.Builder

	for _, profile := range []string{s3Profile, "default"} {
		fmt.Fprintf(&file, "[%s]\naws_access_key_id = %s\naws_secret_access_key = %s\n",
			profile, minioRootUser, minioRootPassword)
	}

	fmt.Fprintf(&file, "[%s]\naws_access_key_id = %s\naws_secret_access_key = %s\n",
		s3WrongProfile, "e2e-wrong-user", "e2e-wrong-password")

	return file.String()
}

// hostLANAddress returns the address this host routes outbound traffic from.
// Dialing UDP sends nothing: it only picks the route.
func hostLANAddress(ctx context.Context) (string, error) {
	conn, err := (&net.Dialer{}).DialContext(ctx, "udp4", "192.0.2.1:9")
	if err != nil {
		return "", fmt.Errorf("find the LAN address: %w", err)
	}
	defer func() { _ = conn.Close() }()

	addr, ok := conn.LocalAddr().(*net.UDPAddr)
	if !ok {
		return "", fmt.Errorf("find the LAN address: unexpected local address %v", conn.LocalAddr())
	}

	return addr.IP.String(), nil
}
