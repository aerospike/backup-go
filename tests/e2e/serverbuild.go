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
	_ "embed"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	as "github.com/aerospike/aerospike-client-go/v8"
	awsS3 "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// The server build the server-side backup suites run. Server-side backup is not in a
// published image yet: these name either an image that has it or a locally built asd.
// When neither is found, the suite is skipped.
const (
	// envServerImage is an image whose asd has server-side backup. Set, the suite
	// starts it in place of the asd binary.
	envServerImage = "BACKUP_GO_E2E_SERVER_IMAGE"
	// envServerBinary is the path of an asd binary built for Linux on the Docker
	// host's architecture. It defaults to defaultServerBinary under the home directory.
	envServerBinary = "BACKUP_GO_E2E_ASD_BINARY"
	// envFeaturesConf is the path of the Enterprise feature key file asd starts with.
	// It defaults to defaultFeaturesConf under the home directory.
	envFeaturesConf = "BACKUP_GO_E2E_FEATURES_CONF"

	// envRequireServer, set to 1, makes a missing server build fail the suite instead of
	// skipping it. CI sets it, so that no guarantee goes unchecked without notice.
	envRequireServer = "BACKUP_GO_E2E_REQUIRE_SERVER"

	defaultServerBinary = "work/aerospike-server/target/Linux-%s/bin/asd"
	defaultFeaturesConf = "work/aerospike-server-enterprise/etc/features.conf"
)

// linuxArch maps the Go architecture to the one the server build names its output after.
var linuxArch = map[string]string{"arm64": "aarch64", "amd64": "x86_64"}

const (
	// serverBuildImage provides the libraries asd links against: the image the
	// server is built in. It exists only where the server is built.
	serverBuildImage = "aerospike-builder:latest"
	// serverStartTimeout bounds how long asd takes to format its devices and serve.
	serverStartTimeout = time.Minute

	// serverNamespace is the namespace backed up and restored, defined in serverConf.
	serverNamespace = "bar"
	// otherNamespace is the second namespace serverConf defines.
	otherNamespace = "baz"

	// serverJobTimeout bounds how long a server backup or restore job may take. A
	// strict backup holds twice for clock skew, 20 s each.
	serverJobTimeout = 3 * time.Minute
	// finishTimeTimeout bounds how long after its end state a job reports its finish
	// time: the server sets it when it tears the job down.
	finishTimeTimeout = 30 * time.Second
	// serverInfoTimeout bounds the info commands. The node can take seconds to answer
	// one that changes SMD, such as a truncate undo right after a backup.
	serverInfoTimeout = 10 * time.Second
	// pollInterval is how often a job's status is read while waiting on it.
	pollInterval = 250 * time.Millisecond
	// failedPollInterval is how often SB-33 reads a failing job's status, to catch the
	// FAILED its node reports for under a second before the job is ABORTED.
	failedPollInterval = 5 * time.Millisecond
	// truncatePollInterval is how often emptyNamespace asks whether a truncate,
	// which takes milliseconds, has ended.
	truncatePollInterval = 20 * time.Millisecond
)

// serverConf is the configuration of the node ServerClusterSuite starts.
//
//go:embed testdata/server_backup_aerospike.conf
var serverConf string

// ServerClusterSuite backs up a cluster running a server build with server-side backup,
// and restores into the same cluster, through a MinIO bucket both the nodes and the
// tests reach. The cluster and MinIO are started once for the suite: one node, unless
// nodeCount says more.
//
// All tests share the cluster, so they must not call T().Parallel().
type ServerClusterSuite struct {
	Suite

	// nodeCount is the number of nodes the cluster starts with; 0 means one.
	nodeCount int

	// s3Endpoint is the MinIO endpoint, reachable from this host and from containers.
	s3Endpoint string
	// s3 is a client of that MinIO, for listing and seeding backups.
	s3 *awsS3.Client
}

// SetupSuite starts the node and MinIO, or skips the suite when the server build is
// not available.
func (s *ServerClusterSuite) SetupSuite() {
	s.skipSuiteOfOtherShards()

	featuresConf := s.serverBuildFile(envFeaturesConf, defaultFeaturesConf)
	image, binds := s.serverNodeImage()

	binds = append(binds, featuresConf+":/etc/aerospike/features.conf:ro")

	if s.nodeCount > 1 {
		s.startServerCluster(image, binds, s.nodeCount)
	} else {
		s.startServerNode(image, binds)
	}

	s.s3Endpoint, s.s3 = s.startMinIO()
}

// SetupTest ends the jobs an earlier test left running and empties both namespaces.
func (s *ServerClusterSuite) SetupTest() {
	s.skipOtherShards()
	s.endRunningJobs()

	for _, ns := range []string{serverNamespace, otherNamespace} {
		s.emptyNamespace(ns)
	}
}

// serverNodeImage returns the image the node starts and the binds it needs: the
// envServerImage image as it is, or else the local asd binary in the image it was
// built in.
func (s *ServerClusterSuite) serverNodeImage() (image string, binds []string) {
	if image = os.Getenv(envServerImage); image != "" {
		return image, nil
	}

	binary := s.serverBuildFile(envServerBinary, strings.Replace(defaultServerBinary, "%s", linuxArch[runtime.GOARCH], 1))

	return serverBuildImage, []string{binary + ":/usr/bin/asd:ro"}
}

// serverBuildFile returns the path in env, or else defaultPath under the home
// directory. It skips the suite when the file does not exist.
func (s *ServerClusterSuite) serverBuildFile(env, defaultPath string) string {
	file := os.Getenv(env)
	if file == "" {
		home, err := os.UserHomeDir()
		s.Require().NoError(err)

		file = filepath.Join(home, defaultPath)
	}

	if _, err := os.Stat(file); err != nil { //nolint:gosec // the developer names the file to run
		msg := fmt.Sprintf("server build file %s not found (set %s to its path): %v", file, env, err)
		if os.Getenv(envRequireServer) == "1" {
			s.T().Fatalf("%s; %s=1 requires the server build", msg, envRequireServer)
		}

		s.T().Skip(msg)
	}

	return file
}

// startServerNode starts a single-node cluster from image with the host files binds
// mounts, and connects to it.
func (s *ServerClusterSuite) startServerNode(image string, binds []string) {
	node := s.runServerNode(image, binds, serverConf)

	policy := as.NewClientPolicy()
	policy.Timeout = serverInfoTimeout
	s.connect(node, policy)
	s.client.DefaultInfoPolicy.Timeout = serverInfoTimeout
}

// runServerNode starts a node of image with binds and the configuration conf, and
// waits until it serves. opts customize the container further.
func (s *ServerClusterSuite) runServerNode(image string, binds []string, conf string,
	opts ...testcontainers.ContainerCustomizer,
) testcontainers.Container {
	ctx := s.T().Context()

	opts = append([]testcontainers.ContainerCustomizer{
		testcontainers.WithExposedPorts("3000/tcp"),
		testcontainers.WithHostConfigModifier(func(hostConfig *container.HostConfig) {
			hostConfig.Binds = append(hostConfig.Binds, binds...)
		}),
		testcontainers.WithFiles(
			testcontainers.ContainerFile{
				Reader:            strings.NewReader(conf),
				ContainerFilePath: "/etc/aerospike/aerospike.conf",
				FileMode:          0o644,
			},
			testcontainers.ContainerFile{
				Reader:            strings.NewReader(awsCredentials()),
				ContainerFilePath: "/root/.aws/credentials",
				FileMode:          0o600,
			},
		),
		testcontainers.WithEntrypoint("sh", "-c",
			"mkdir -p /opt/aerospike/data /opt/aerospike/smd /opt/aerospike/usr/udf/lua && "+
				"exec /usr/bin/asd --config-file /etc/aerospike/aerospike.conf --foreground "+
				"--preview backup-restore"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("service ready").WithStartupTimeout(serverStartTimeout)),
	}, opts...)

	node, err := testcontainers.Run(ctx, image, opts...)
	if node != nil {
		s.terminateOnCleanup(node, "aerospike")
	}

	s.Require().NoError(err)

	return node
}

// endRunningJobs aborts the backup and restore jobs running on the cluster, waits for
// them to end, and opens a namespace a restore left closed. A server job outlives the
// test that started it, so one left running would run into the next test. Every
// command goes to every node, so it reaches the principal too.
//
// It uses raw info commands, not the library under test.
func (s *ServerClusterSuite) endRunningJobs() {
	aborted := make(map[string]bool)

	abortRunning := func(statusCmd string, abortCmd func(job map[string]string) string) (running bool) {
		for _, answer := range s.infoAll(statusCmd) {
			for id, job := range statusRows(answer) {
				if serverJobEnded(job["state"]) {
					continue
				}

				running = true

				if !aborted[statusCmd+id] {
					s.infoAll(abortCmd(job))
					aborted[statusCmd+id] = true
				}
			}
		}

		return running
	}

	ok := s.eventually(serverJobTimeout, pollInterval, func() bool {
		backups := abortRunning("backup-status", func(job map[string]string) string {
			return "backup-abort:job-id=" + job["job-id"]
		})
		restores := abortRunning("restore-status", func(job map[string]string) string {
			return "restore-abort:namespace=" + job["ns"] + ";job-id=" + job["job-id"]
		})

		return !backups && !restores
	})
	s.Require().True(ok, "jobs still running %s after they were aborted", serverJobTimeout)

	for _, ns := range []string{serverNamespace, otherNamespace} {
		s.infoAll("restore-open:namespace=" + ns)
	}
}

// serverJobEnded reports whether state is one a server job ends in. FAILED is not: a
// node reports it until the principal aborts the job on every node, so a failed job is
// aborted here like a running one.
func serverJobEnded(state string) bool {
	return state == "COMPLETE" || state == "ABORTED"
}

// emptyNamespace removes every record and tombstone of ns with a truncate, and then
// the truncate state, for which the server refuses a strict restore into ns. The undo
// waits for the truncate to end: sent earlier, it would cut the truncate short.
func (s *ServerClusterSuite) emptyNamespace(ns string) {
	s.truncate(ns)
	s.Require().Equal("ok", s.info("truncate-namespace-undo:namespace="+ns))
}

// truncate removes every record and tombstone of ns and waits until they are gone. It
// leaves the truncate state in place.
func (s *ServerClusterSuite) truncate(ns string) {
	s.Require().NoError(s.client.Truncate(nil, ns, "", nil))

	ok := s.eventually(serverJobTimeout, truncatePollInterval, func() bool {
		for _, answer := range s.infoAll("namespace/" + ns) {
			stats := ";" + answer + ";"
			if !strings.Contains(stats, ";truncating=false;") ||
				!strings.Contains(stats, ";objects=0;") || !strings.Contains(stats, ";tombstones=0;") {
				return false
			}
		}

		return true
	})
	s.Require().True(ok, "namespace %s is not empty %s after a truncate", ns, serverJobTimeout)
}

// info sends an info command to the node and returns its answer.
func (s *ServerClusterSuite) info(command string) string {
	node, err := s.client.Cluster().GetRandomNode()
	s.Require().NoError(err)

	response, err := node.RequestInfo(s.client.DefaultInfoPolicy, command)
	s.Require().NoError(err)

	return response[command]
}

// statusRows parses a backup-status or restore-status answer, one ';'-separated row
// per job of ':'-separated key=value fields, into the fields of each row by job id.
// Time fields hold ':' of their own, so they come out cut; no caller reads them.
func statusRows(response string) map[string]map[string]string {
	rows := make(map[string]map[string]string)

	for row := range strings.SplitSeq(response, ";") {
		fields := make(map[string]string)

		for field := range strings.SplitSeq(row, ":") {
			if key, value, ok := strings.Cut(field, "="); ok {
				fields[key] = value
			}
		}

		if id, ok := fields["job-id"]; ok {
			rows[id] = fields
		}
	}

	return rows
}
