// Copyright (c) 2025
//
// This software is released under the MIT License.

package server

import (
	"net/netip"

	"github.com/nttcom/pola/pkg/packet/pcep"
	"go.uber.org/zap"
)

// McastPathComputer computes multicast distribution paths
type McastPathComputer struct {
	topology *TopologyGraph
	logger   *zap.Logger
}

// NewMcastPathComputer creates a new multicast path computer
func NewMcastPathComputer(topology *TopologyGraph, logger *zap.Logger) *McastPathComputer {
	return &McastPathComputer{
		topology: topology,
		logger:   logger.With(zap.String("component", "mcast-path-computer")),
	}
}

// ComputePaths computes multicast distribution paths for a group
// Uses Steiner Tree algorithm to find optimal replication points
// and generates SRv6 SID lists for each destination
func (m *McastPathComputer) ComputePaths(
	sourceAddr netip.Addr,
	clientAddrs []netip.Addr,
	qosRequirements map[string]interface{},
) ([]*pcep.SRv6RPATHObject, error) {

	m.logger.Info("Computing multicast paths",
		zap.String("source", sourceAddr.String()),
		zap.Int("numClients", len(clientAddrs)),
	)

	if len(clientAddrs) == 0 {
		m.logger.Warn("No clients to compute paths for")
		return []*pcep.SRv6RPATHObject{}, nil
	}

	// Build path constraints from QoS requirements
	constraints := m.buildConstraints(qosRequirements)

	// Compute Steiner tree
	tree := ComputeSteinerTree(m.topology, sourceAddr, clientAddrs, constraints, m.logger)
	if tree == nil {
		m.logger.Error("Failed to compute Steiner tree")
		return nil, nil
	}

	// Generate SID lists for each destination
	rpaths := make([]*pcep.SRv6RPATHObject, 0, len(clientAddrs))
	
	for _, clientAddr := range clientAddrs {
		path := findPathInTree(tree, sourceAddr, clientAddr)
		if len(path) == 0 {
			m.logger.Warn("No path found to client",
				zap.String("client", clientAddr.String()))
			continue
		}

		// Build SID list from path
		sids := m.buildSIDList(path, tree.Replicators)
		
		rpath := pcep.NewSRv6RPATHObject(clientAddr, sids, true)
		rpaths = append(rpaths, rpath)

		m.logger.Debug("Created path for client",
			zap.String("client", clientAddr.String()),
			zap.Int("hops", len(path)),
			zap.Int("sidCount", len(sids)),
		)
	}

	m.logger.Info("Computed multicast paths",
		zap.Int("numPaths", len(rpaths)),
		zap.Int("replicators", len(tree.Replicators)),
		zap.Uint64("totalCost", tree.TotalCost),
	)

	return rpaths, nil
}

// buildConstraints converts QoS requirements map to PathConstraints
func (m *McastPathComputer) buildConstraints(qosReq map[string]interface{}) *PathConstraints {
	if qosReq == nil {
		return nil
	}

	constraints := &PathConstraints{}

	if bw, ok := qosReq["bandwidth_kbps"].(uint16); ok {
		constraints.MinBandwidth = uint64(bw) * 1000 // Convert Kbps to bps
	}

	if latency, ok := qosReq["latency_ms"].(uint32); ok {
		constraints.MaxLatency = latency * 1000 // Convert ms to microseconds
	}

	if reliability, ok := qosReq["reliability"].(uint8); ok {
		constraints.MinReliability = reliability
	}

	return constraints
}

// buildSIDList constructs SRv6 SID list from a path
// Includes Adjacency SIDs and End.Replicate SIDs at replication points
func (m *McastPathComputer) buildSIDList(path []netip.Addr, replicators []netip.Addr) []netip.Addr {
	if len(path) < 2 {
		return []netip.Addr{}
	}

	sids := make([]netip.Addr, 0)
	replicatorSet := make(map[string]bool)
	
	for _, rep := range replicators {
		replicatorSet[rep.String()] = true
	}

	// For each hop in the path
	for i := 0; i < len(path)-1; i++ {
		current := path[i]
		next := path[i+1]

		// Get the link
		link := m.topology.GetLink(current, next)
		if link == nil {
			m.logger.Warn("Link not found in topology",
				zap.String("source", current.String()),
				zap.String("destination", next.String()))
			continue
		}

		// Add adjacency SID for the link
		if link.SRv6SID.IsValid() {
			sids = append(sids, link.SRv6SID)
		}

		// If current node is a replicator, add End.Replicate SID
		if replicatorSet[current.String()] {
			node := m.topology.GetNode(current)
			if node != nil && node.SRv6SID.IsValid() {
				sids = append(sids, node.SRv6SID)
			}
		}
	}

	// Add SID for final destination
	finalNode := m.topology.GetNode(path[len(path)-1])
	if finalNode != nil && finalNode.SRv6SID.IsValid() {
		sids = append(sids, finalNode.SRv6SID)
	}

	return sids
}

// ComputeSteinerTree computes the Steiner Tree for multicast distribution
// This is now delegated to the mcast_steiner.go implementation
func (m *McastPathComputer) ComputeSteinerTree(
	sourceAddr netip.Addr,
	destinations []netip.Addr,
) (*SteinerTree, error) {

	m.logger.Info("Computing Steiner Tree",
		zap.String("source", sourceAddr.String()),
		zap.Int("destinations", len(destinations)),
	)

	tree := ComputeSteinerTree(m.topology, sourceAddr, destinations, nil, m.logger)
	
	return tree, nil
}

// OptimizeForQoS optimizes paths based on QoS requirements
// This is integrated into path computation through constraints
func (m *McastPathComputer) OptimizeForQoS(
	paths []*pcep.SRv6RPATHObject,
	bandwidthKbps uint16,
	latencyMs uint32,
	reliability uint8,
) ([]*pcep.SRv6RPATHObject, error) {

	m.logger.Debug("QoS constraints already applied during path computation",
		zap.Uint16("bandwidth", bandwidthKbps),
		zap.Uint32("latency", latencyMs),
		zap.Uint8("reliability", reliability),
	)

	// QoS optimization is now done during Steiner tree computation
	// via PathConstraints in the Dijkstra algorithm
	return paths, nil
}
