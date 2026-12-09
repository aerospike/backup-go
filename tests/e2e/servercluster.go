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
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"strconv"
	"strings"

	as "github.com/aerospike/aerospike-client-go/v8"
	"github.com/aerospike/backup-go"
	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	tcnetwork "github.com/testcontainers/testcontainers-go/network"
)

// startServerCluster starts count nodes of image with binds on a Docker network of
// their own, waits until they form one cluster with no migrations left, and connects
// to it.
//
// The nodes find each other by heartbeat over that network. The tests reach each node
// through a host port pinned before it starts, which the node gives clients as its
// alternate access address, since the host cannot reach the containers' own addresses.
func (s *ServerClusterSuite) startServerCluster(image string, binds []string, count int) {
	ctx := s.T().Context()

	nw, err := tcnetwork.New(ctx)
	s.Require().NoError(err)
	// Registered before the nodes', so it runs after they are gone.
	cleanupCtx := s.cleanupContext()
	s.T().Cleanup(func() { _ = nw.Remove(cleanupCtx) })

	aliases := make([]string, count)
	for i := range count {
		aliases[i] = fmt.Sprintf("e2e-node-%d", i+1)
	}

	seedPort := 0

	for i, alias := range aliases {
		hostPort := s.freeHostPort()
		if i == 0 {
			seedPort = hostPort
		}

		s.runServerNode(image, binds, clusterNodeConf(aliases, hostPort),
			tcnetwork.WithNetwork([]string{alias}, nw),
			testcontainers.WithHostConfigModifier(func(hostConfig *container.HostConfig) {
				hostConfig.PortBindings = network.PortMap{
					network.MustParsePort("3000/tcp"): {{
						HostIP:   netip.MustParseAddr("127.0.0.1"),
						HostPort: strconv.Itoa(hostPort),
					}},
				}
			}),
		)
	}

	policy := as.NewClientPolicy()
	policy.Timeout = serverInfoTimeout
	policy.UseServicesAlternate = true

	client, asErr := as.NewClientWithPolicy(policy, "127.0.0.1", seedPort)
	s.Require().NoError(asErr)
	s.T().Cleanup(client.Close)

	client.DefaultInfoPolicy.Timeout = serverInfoTimeout

	backupClient, err := backup.NewClient(client, backup.WithLogger(slog.New(slog.DiscardHandler)))
	s.Require().NoError(err)

	s.client = client
	s.backupClient = backupClient

	stable := fmt.Sprintf("cluster-stable:size=%d;ignore-migrations=false", count)
	formed := s.eventually(serverStartTimeout, pollInterval, func() bool {
		if len(client.GetNodes()) != count {
			return false
		}

		for _, answer := range s.infoAll(stable) {
			if strings.HasPrefix(answer, "ERROR") {
				return false
			}
		}

		return true
	})
	s.Require().True(formed, "the %d nodes did not form a stable cluster in %s", count, serverStartTimeout)
}

// clusterNodeConf returns serverConf for a node of the cluster of aliases that clients
// reach on 127.0.0.1:hostPort.
func clusterNodeConf(aliases []string, hostPort int) string {
	var seeds strings.Builder
	for _, alias := range aliases {
		fmt.Fprintf(&seeds, "\t\tmesh-seed-address-port %s 3002\n", alias)
	}

	conf := strings.Replace(serverConf, "\t\tport 3000\n",
		fmt.Sprintf("\t\tport 3000\n\t\talternate-access-address 127.0.0.1\n\t\talternate-access-port %d\n", hostPort), 1)

	return strings.Replace(conf, "\t\tmode mesh\n", "\t\tmode mesh\n"+seeds.String(), 1)
}

// freeHostPort returns a loopback port that was free a moment ago.
func (s *ServerClusterSuite) freeHostPort() int {
	listener, err := (&net.ListenConfig{}).Listen(s.T().Context(), "tcp4", "127.0.0.1:0")
	s.Require().NoError(err)

	defer func() { _ = listener.Close() }()

	addr, ok := listener.Addr().(*net.TCPAddr)
	s.Require().True(ok)

	return addr.Port
}

// infoAll sends an info command to every node of the cluster and returns their
// answers by node name.
func (s *ServerClusterSuite) infoAll(command string) map[string]string {
	answers := make(map[string]string)

	for _, node := range s.client.GetNodes() {
		response, err := node.RequestInfo(s.client.DefaultInfoPolicy, command)
		s.Require().NoError(err)

		answers[node.GetName()] = response[command]
	}

	return answers
}
