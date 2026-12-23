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

package asinfo

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/aerospike/backup-go/errclass"
	"github.com/aerospike/backup-go/models"
	infomodels "github.com/aerospike/backup-go/pkg/asinfo/models"
)

// versionRange holds the lowest and the highest version among the active nodes of
// a cluster. They differ while the cluster is being upgraded.
type versionRange struct {
	lowest  infomodels.AerospikeVersion
	highest infomodels.AerospikeVersion
}

// supportsBatchWrite reports whether every active node supports batch writes.
func (r versionRange) supportsBatchWrite() bool {
	return r.lowest.IsGreaterOrEqual(infomodels.AerospikeVersionSupportsBatchWrites)
}

// supportsVectorDataType reports whether at least one active node supports vectors.
func (r versionRange) supportsVectorDataType() bool {
	return r.highest.IsGreaterOrEqual(infomodels.AerospikeVersionSupportsVectorDataType)
}

// GetVersion returns the lowest version among the active nodes of the cluster.
func (ic *Client) GetVersion(ctx context.Context) (infomodels.AerospikeVersion, error) {
	versions, err := ic.getVersionRange(ctx)

	return versions.lowest, err
}

func (ic *Client) getVersionRange(ctx context.Context) (versionRange, error) {
	return retryValue(ctx, ic.retryPolicy, func() (versionRange, error) {
		return nodesVersionRange(ic, ic.cluster.GetNodes())
	})
}

// nodesVersionRange reads the version of every active node. It fails if no node
// is active, so a nil error means that the versions were read from the cluster.
func nodesVersionRange[N statusNode](ic *Client, nodes []N) (versionRange, error) {
	var (
		result versionRange
		found  bool
	)

	for _, node := range nodes {
		if !node.IsActive() {
			continue
		}

		version, err := ic.getAerospikeVersion(node)
		if err != nil {
			return versionRange{}, fmt.Errorf("failed to get version from node %s: %w", node.GetName(), err)
		}

		if !found || result.lowest.IsGreater(version) {
			result.lowest = version
		}

		if !found || version.IsGreater(result.highest) {
			result.highest = version
		}

		found = true
	}

	if !found {
		return versionRange{}, errNoNodesAvailable
	}

	return result, nil
}

// GetSIndexInfo returns information about secondary indexes in the given namespace.
func (ic *Client) GetSIndexInfo(ctx context.Context, namespace string) (models.SIndexInfo, error) {
	list, err := ic.getSIndexes(ctx, namespace, true)
	if err != nil {
		return models.SIndexInfo{}, err
	}

	var hasSetSIndex, hasExpressionSIndex bool

	for _, idx := range list {
		if idx.Expression != "" {
			hasExpressionSIndex = true
		}

		if idx.IndexType == models.SetSIndex {
			hasSetSIndex = true
		}
	}

	return models.SIndexInfo{
		HasSet:        hasSetSIndex,
		HasExpression: hasExpressionSIndex,
	}, nil
}

// GetSIndexes returns list of SIndexes for the given namespace.
func (ic *Client) GetSIndexes(ctx context.Context, namespace string) ([]*models.SIndex, error) {
	return ic.getSIndexes(ctx, namespace, false)
}

func (ic *Client) getSIndexes(ctx context.Context, namespace string, noWarn bool) ([]*models.SIndex, error) {
	// The command depends on the version of the node it is sent to, so it is
	// built per request. The namespace is checked here, as retrying cannot fix it.
	if _, err := ic.cmds.sindexList(namespace, false); err != nil {
		return nil, fmt.Errorf("failed to build sindex list command: %w", err)
	}

	return retryValue(ctx, ic.retryPolicy, func() ([]*models.SIndex, error) {
		node, aErr := ic.cluster.GetRandomNode()
		if aErr != nil {
			return nil, fmt.Errorf("%w: %w", errclass.ErrAerospike, aErr)
		}

		return ic.requestSIndexes(node, namespace, noWarn)
	})
}

// GetUDFs returns list of UDFs.
func (ic *Client) GetUDFs(ctx context.Context) ([]*models.UDF, error) {
	return retryValue(ctx, ic.retryPolicy, func() ([]*models.UDF, error) {
		node, aErr := ic.cluster.GetRandomNode()
		if aErr != nil {
			return nil, fmt.Errorf("%w: %w", errclass.ErrAerospike, aErr)
		}

		return ic.getUDFs(node)
	})
}

// SupportsBatchWrite reports whether the cluster version supports batch writes.
func (ic *Client) SupportsBatchWrite(ctx context.Context) (bool, error) {
	versions, err := ic.getVersionRange(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to get aerospike version: %w", err)
	}

	return versions.supportsBatchWrite(), nil
}

// SupportsVectorDataType reports whether at least one active node supports the vector
// data type, so that records read from the cluster may hold vector bins. It does not
// mean that the cluster accepts vector writes: for that every node must support them.
func (ic *Client) SupportsVectorDataType(ctx context.Context) (bool, error) {
	versions, err := ic.getVersionRange(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to get aerospike version: %w", err)
	}

	return versions.supportsVectorDataType(), nil
}

// GetRecordCount counts number of records in given namespace and sets.
func (ic *Client) GetRecordCount(ctx context.Context, namespace string, sets []string) (uint64, error) {
	namespaceCmd, err := ic.cmds.namespaceInfo(namespace)
	if err != nil {
		return 0, fmt.Errorf("failed to build namespace info command: %w", err)
	}

	setsCmd, err := ic.cmds.setsOfNamespace(namespace)
	if err != nil {
		return 0, fmt.Errorf("failed to build sets command: %w", err)
	}

	return retryValue(ctx, ic.retryPolicy, func() (uint64, error) {
		node, aErr := ic.cluster.GetRandomNode()
		if aErr != nil {
			return 0, fmt.Errorf("%w: %w", errclass.ErrAerospike, aErr)
		}

		effectiveReplicationFactor, err := ic.getEffectiveReplicationFactor(node, namespaceCmd)
		if err != nil {
			return 0, err
		}

		// If a database not started yet, it can respond with 0.
		if effectiveReplicationFactor == 0 {
			return 0, ErrReplicationFactorZero
		}

		var recordsNumber uint64

		for _, node := range ic.cluster.GetNodes() {
			if !node.IsActive() {
				continue
			}

			var recordCountForNode uint64

			switch {
			case len(sets) == 0:
				recordCountForNode, err = ic.getRecordCountForNodeNamespace(node, namespaceCmd)
			default:
				recordCountForNode, err = ic.getRecordCountForNode(node, setsCmd, sets)
			}

			if err != nil {
				return 0, err
			}

			recordsNumber += recordCountForNode
		}

		return recordsNumber / uint64(effectiveReplicationFactor), nil
	})
}

// GetPendingMigrations returns the number of pending migrations.
func (ic *Client) GetPendingMigrations(ctx context.Context, namespace string) (uint64, error) {
	cmd, err := ic.cmds.namespaceInfo(namespace)
	if err != nil {
		return 0, fmt.Errorf("failed to build namespace info command: %w", err)
	}

	return retryValue(ctx, ic.retryPolicy, func() (uint64, error) {
		result, err := ic.getClusterTotalMigrations(cmd)
		if err != nil {
			return 0, fmt.Errorf("failed to fetch migration stats: %w", err)
		}

		return result, nil
	})
}

// getClusterTotalMigrations sums up migrations from ALL nodes at once. cmd must
// be the namespace info command of the namespace.
func (ic *Client) getClusterTotalMigrations(cmd string) (uint64, error) {
	nodes := ic.cluster.GetNodes()
	if len(nodes) == 0 {
		return 0, errNoNodesConnected
	}

	var total uint64

	for _, node := range nodes {
		migrations, err := ic.getPendingMigrations(node, cmd)
		if err != nil {
			return 0, err
		}

		total += migrations
	}

	return total, nil
}

func (ic *Client) getPendingMigrations(node infoGetter, cmd string) (uint64, error) {
	response, aErr := ic.requestByNode(node, cmd)
	if aErr != nil {
		return 0, fmt.Errorf("%w: failed to get request info: %w", errclass.ErrAerospike, aErr)
	}

	resultMap, err := parseStdInfoResponse(response)
	if err != nil {
		return 0, fmt.Errorf("failed to parse record info request: %w", err)
	}

	var totalRemaining uint64

	for i := range resultMap {
		result, ok, err := resultMap[i].ParseUint64("migrate_tx_partitions_remaining")
		if err != nil {
			return 0, err
		}

		if ok {
			totalRemaining += result
		}

		result, ok, err = resultMap[i].ParseUint64("migrate_rx_partitions_remaining")
		if err != nil {
			return 0, err
		}

		if ok {
			totalRemaining += result
		}
	}

	return totalRemaining, nil
}

// GetNodesNames return list of active nodes names.
func (ic *Client) GetNodesNames() []string {
	nodes := ic.cluster.GetNodes()
	result := make([]string, 0, len(nodes))

	for _, node := range nodes {
		if node.IsActive() {
			result = append(result, node.GetName())
		}
	}

	return result
}

// GetSetsList returns the list of set names for the given namespace, excluding the MRT monitor set.
func (ic *Client) GetSetsList(ctx context.Context, namespace string) ([]string, error) {
	cmd, err := ic.cmds.setsOfNamespace(namespace)
	if err != nil {
		return nil, fmt.Errorf("failed to build sets command: %w", err)
	}

	result, err := ic.requestRandomNode(ctx, cmd)
	if err != nil {
		return nil, fmt.Errorf("failed to get sets: %w", err)
	}

	resultMap, err := parseStdInfoResponse(result)
	if err != nil {
		return nil, fmt.Errorf("failed to parse sets info: %w", err)
	}

	sets := make([]string, 0, len(resultMap))

	for _, rec := range resultMap {
		val, ok := rec["set"]
		if !ok {
			continue
		}

		if val == models.MonitorRecordsSetName {
			continue
		}

		sets = append(sets, val)
	}

	return sets, nil
}

// GetRackNodes returns list of nodes by rack id.
func (ic *Client) GetRackNodes(ctx context.Context, rackID int) ([]string, error) {
	cmd := cmdRacks

	result, err := ic.requestRandomNode(ctx, cmd)
	if err != nil {
		return nil, fmt.Errorf("failed to get racks info: %w", err)
	}

	resultMap, err := parseStdInfoResponse(result)
	if err != nil {
		return nil, fmt.Errorf("failed to parse racks info: %w", err)
	}

	var nodes []string

	rackKey := fmt.Sprintf("rack_%d", rackID)

	for _, v := range resultMap {
		for n, m := range v {
			if strings.EqualFold(rackKey, n) {
				nodes = strings.Split(m, ",")
			}
		}
	}

	if len(nodes) == 0 {
		return nil, fmt.Errorf("failed to find nodes for rack %d: %w", rackID, ErrNoNode)
	}

	return nodes, nil
}

// GetService returns service name by node name.
func (ic *Client) GetService(ctx context.Context, node string) (string, error) {
	// First request TLS name.
	result, err := retryValue(ctx, ic.retryPolicy, func() (string, error) {
		return ic.requestByNodeName(node, cmdServiceTLSStd)
	})

	// If result is empty, then request plain.
	if result == "" {
		result, err = retryValue(ctx, ic.retryPolicy, func() (string, error) {
			return ic.requestByNodeName(node, cmdServiceClearStd)
		})
	}

	return result, err
}

// GetNamespacesList returns list of namespaces.
func (ic *Client) GetNamespacesList(ctx context.Context) ([]string, error) {
	cmd := cmdNamespaces

	result, err := ic.requestRandomNode(ctx, cmd)
	if err != nil {
		return nil, fmt.Errorf("failed to get namespaces list: %w", err)
	}

	return strings.Split(result, infoObjSep), nil
}

// GetStatus returns cluster status.
func (ic *Client) GetStatus(ctx context.Context) (string, error) {
	cmd := cmdStatus

	result, err := ic.requestRandomNode(ctx, cmd)
	if err != nil {
		return "", fmt.Errorf("failed to get status info: %w", err)
	}

	return result, nil
}

// GetPrimaryPartitions returns a list of primary partitions.
func (ic *Client) GetPrimaryPartitions(ctx context.Context, node, namespace string) ([]int, error) {
	return retryValue(ctx, ic.retryPolicy, func() ([]int, error) {
		return ic.getPrimaryPartitions(node, namespace)
	})
}

func (ic *Client) getPrimaryPartitions(node, namespace string) ([]int, error) {
	cmd := cmdReplicas

	result, err := ic.requestByNodeName(node, cmd)
	if err != nil {
		return nil, fmt.Errorf("failed to get by node command: %s: %w", cmd, err)
	}

	var base64Res string
	// Looks like the "replicas" response didn't look like any known info responses,
	// so we can't use standard parsing func.
	for nsRes := range strings.SplitSeq(result, ";") {
		res := strings.Split(nsRes, ":")
		if len(res) != 2 {
			// Skip potentially broken response.
			continue
		}

		if res[0] == namespace {
			data := strings.Split(res[1], ",")
			// Guard against malformed responses to avoid an index-out-of-range panic.
			if len(data) < minReplicasFields {
				continue
			}

			base64Res = data[2]
		}
	}

	if base64Res == "" {
		return nil, fmt.Errorf("%w: failed to find replicas for node %s", errclass.ErrNotFound, node)
	}

	bitMap, err := base64StringToBitArray(base64Res)
	if err != nil {
		return nil, fmt.Errorf("failed to parse primary partition bitmap: %w", err)
	}

	return bitMapToIntSlice(bitMap), nil
}

func (ic *Client) getUDFs(node infoGetter) ([]*models.UDF, error) {
	cmd := cmdUdfList

	cmdResp, err := ic.requestByNode(node, cmd)
	if err != nil {
		return nil, fmt.Errorf("failed to request udf-list: %w", err)
	}

	udfList, err := parseUDFListResponse(cmdResp)
	if err != nil {
		return nil, fmt.Errorf("failed to parse udf-list info response: %w", err)
	}

	// No UDFs
	if udfList == nil {
		return nil, nil
	}

	udfs := make([]*models.UDF, len(udfList))

	for i, udfMap := range udfList {
		name, ok := udfMap["filename"]
		if !ok {
			return nil, errUDFMissingFilename
		}

		udf, err := ic.getUDF(node, name)
		if err != nil {
			return nil, fmt.Errorf("failed to get UDF: %w", err)
		}

		udfs[i] = udf
	}

	return udfs, nil
}

func (ic *Client) getUDF(node infoGetter, name string) (*models.UDF, error) {
	// The name comes from the udf-list response, so a name the command cannot
	// carry is a server data error. The build error is not wrapped to keep its
	// configuration error class out of the chain.
	cmd, err := ic.cmds.udfGet(name)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid udf name in udf-list response: %s", errclass.ErrAerospike, err.Error())
	}

	cmdResp, err := ic.requestByNode(node, cmd)
	if err != nil {
		return nil, fmt.Errorf("failed to request UDF: %w", err)
	}

	udf, err := parseUDFResponse(cmdResp)
	if err != nil {
		return nil, err
	}

	udf.Name = name

	return udf, nil
}

// getRecordCountForNode counts the records of the given sets on node. cmd must
// be the sets command of the namespace.
func (ic *Client) getRecordCountForNode(node infoGetter, cmd string, sets []string,
) (uint64, error) {
	response, aErr := ic.requestByNode(node, cmd)
	if aErr != nil {
		return 0, fmt.Errorf("%w: failed to get record count: %w", errclass.ErrAerospike, aErr)
	}

	infoResponse, err := parseStdInfoResponse(response)
	if err != nil {
		return 0, fmt.Errorf("failed to parse record info request: %w", err)
	}

	var recordsNumber uint64

	for _, setInfo := range infoResponse {
		setName, ok := setInfo["set"]
		if !ok {
			return 0, fmt.Errorf("%w: set name missing in response %s", errclass.ErrAerospike, response)
		}

		// Skip MRT monitor records.
		if setName == models.MonitorRecordsSetName {
			continue
		}

		if len(sets) == 0 || slices.Contains(sets, setName) {
			objectCount, ok := setInfo["objects"]
			if !ok {
				return 0, fmt.Errorf("%w: objects number missing in response %s", errclass.ErrAerospike, response)
			}

			objects, err := strconv.ParseUint(objectCount, 10, 64)
			if err != nil {
				return 0, err
			}

			recordsNumber += objects
		}
	}

	return recordsNumber, nil
}

// getRecordCountForNodeNamespace counts the records of the namespace on node.
// cmd must be the namespace info command of the namespace.
func (ic *Client) getRecordCountForNodeNamespace(node infoGetter, cmd string,
) (uint64, error) {
	response, aErr := ic.requestByNode(node, cmd)
	if aErr != nil {
		return 0, fmt.Errorf("%w: failed to request info: %w", errclass.ErrAerospike, aErr)
	}

	resultMap, err := parseStdInfoResponse(response)
	if err != nil {
		return 0, fmt.Errorf("failed to parse record info request: %w", err)
	}

	for i := range resultMap {
		result, ok, err := resultMap[i].ParseUint64("objects")
		if err != nil {
			return 0, err
		}

		if ok {
			return result, nil
		}
	}

	return 0, errParseRecordInfo
}

// getEffectiveReplicationFactor reads the replication factor of the namespace
// from node. cmd must be the namespace info command of the namespace.
func (ic *Client) getEffectiveReplicationFactor(node infoGetter, cmd string,
) (int, error) {
	response, aErr := ic.requestByNode(node, cmd)
	if aErr != nil {
		return 0, fmt.Errorf("%w: failed to get namespace info: %w", errclass.ErrAerospike, aErr)
	}

	infoResponse, err := parseStdInfoResponse(response)
	if err != nil {
		return 0, fmt.Errorf("failed to parse record info request: %w", err)
	}

	for _, r := range infoResponse {
		factor, ok := r["effective_replication_factor"]
		if ok {
			return strconv.Atoi(factor)
		}
	}

	return 0, errReplicationFactorNotFound
}

// GetClusterStable checks the stability of a cluster within the specified namespace and retries on transient errors.
// Every node of the cluster is asked and must report the same cluster key. If ignoreMigrations is true,
// migrations in progress do not make the cluster unstable.
// Returns true if the cluster is stable. Otherwise, it returns false and an error, which wraps
// [ErrClusterUnstable] if a node reported another cluster key after the last retry.
func (ic *Client) GetClusterStable(ctx context.Context, namespace string, ignoreMigrations bool) (bool, error) {
	// The cluster size is read on every attempt, so the command is built inside
	// the retry loop. Everything else is checked here, as retrying cannot change it.
	if err := ic.cmds.validateClusterStable(namespace); err != nil {
		return false, fmt.Errorf("failed to build cluster stable command: %w", err)
	}

	return retryValue(ctx, ic.retryPolicy, func() (bool, error) {
		return ic.getClusterStable(namespace, ignoreMigrations)
	})
}

func (ic *Client) getClusterStable(namespace string, ignoreMigrations bool) (bool, error) {
	nodes := ic.cluster.GetNodes()
	nodesNum := len(nodes)

	// No node could confirm the cluster key, so an empty cluster is never stable.
	if nodesNum == 0 {
		return false, errNoNodesAvailable
	}

	stats, err := ic.getStatistics()
	if err != nil {
		return false, fmt.Errorf("failed to get cluster statistics: %w", err)
	}

	clusterKey, ok := searchInInfoResponse(stats, "cluster_key")
	if !ok {
		return false, fmt.Errorf("%w: cluster key not found in statistics", errclass.ErrAerospike)
	}

	cmd, err := ic.cmds.clusterStable(nodesNum, namespace, ignoreMigrations)
	if err != nil {
		return false, fmt.Errorf("failed to build cluster stable command: %w", err)
	}

	return checkClusterStable(ic, nodes, cmd, clusterKey)
}

// checkClusterStable sends cmd to every node and reports the cluster stable only
// if each of them answers with clusterKey. It stops at the first node that fails
// or answers with another key. Unlike the status commands, it does not skip the
// inactive nodes: such a node fails the check, so that it is retried. The
// caller makes sure that nodes is not empty.
func checkClusterStable[N statusNode](ic *Client, nodes []N, cmd, clusterKey string) (bool, error) {
	for _, node := range nodes {
		result, err := ic.requestByNode(node, cmd)
		if err != nil {
			return false, fmt.Errorf("failed to get node %s stable status: %w", node.GetName(), err)
		}

		if result != clusterKey {
			return false, fmt.Errorf("%w: node %s reported cluster key %s instead of %s",
				ErrClusterUnstable, node.GetName(), result, clusterKey)
		}
	}

	return true, nil
}

// getStatistics returns cluster statistics. Every caller runs inside a retried
// operation, so a single info request is made here.
func (ic *Client) getStatistics() ([]infomodels.InfoMap, error) {
	cmd := cmdStatistics

	result, err := ic.requestRandomNodeOnce(cmd)
	if err != nil {
		return nil, fmt.Errorf("failed to get cluster statistics: %w", err)
	}

	infoResponse, err := parseStatisticsResponse(result)
	if err != nil {
		return nil, fmt.Errorf("failed to parse cluster statistics info response: %w", err)
	}

	return infoResponse, nil
}
