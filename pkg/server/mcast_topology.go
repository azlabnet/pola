// Copyright (c) 2025
//
// This software is released under the MIT License.

package server

import (
	"net/netip"
	"sync"

	"go.uber.org/zap"
)

// NetworkNode represents a node in the network topology
type NetworkNode struct {
	Addr         netip.Addr
	RouterID     string
	SRv6SID      netip.Addr
	SRv6Locator  netip.Prefix
	IsReplicator bool
	Capabilities []string
}

// NetworkLink represents a link in the network topology
type NetworkLink struct {
	Source      netip.Addr
	Destination netip.Addr
	Metric      uint32
	Bandwidth   uint64 // bps
	AvailableBW uint64 // bps
	Latency     uint32 // microseconds
	SRv6SID     netip.Addr
	IsUp        bool
}

// TopologyGraph represents the network topology as a graph
type TopologyGraph struct {
	mu    sync.RWMutex
	Nodes map[string]*NetworkNode            // key: node address string
	Links map[string]map[string]*NetworkLink // key: source addr -> dest addr -> link
	logger *zap.Logger
}

// NewTopologyGraph creates a new topology graph
func NewTopologyGraph(logger *zap.Logger) *TopologyGraph {
	return &TopologyGraph{
		Nodes: make(map[string]*NetworkNode),
		Links: make(map[string]map[string]*NetworkLink),
		logger: logger,
	}
}

// AddNode adds a node to the topology
func (tg *TopologyGraph) AddNode(node *NetworkNode) {
	tg.mu.Lock()
	defer tg.mu.Unlock()

	tg.Nodes[node.Addr.String()] = node
	
	// Initialize links map for this node if not exists
	if _, exists := tg.Links[node.Addr.String()]; !exists {
		tg.Links[node.Addr.String()] = make(map[string]*NetworkLink)
	}

	tg.logger.Debug("Added node to topology",
		zap.String("addr", node.Addr.String()),
		zap.String("routerID", node.RouterID),
		zap.Bool("isReplicator", node.IsReplicator))
}

// AddLink adds a link to the topology
func (tg *TopologyGraph) AddLink(link *NetworkLink) {
	tg.mu.Lock()
	defer tg.mu.Unlock()

	srcKey := link.Source.String()
	dstKey := link.Destination.String()

	if _, exists := tg.Links[srcKey]; !exists {
		tg.Links[srcKey] = make(map[string]*NetworkLink)
	}
	tg.Links[srcKey][dstKey] = link

	tg.logger.Debug("Added link to topology",
		zap.String("source", srcKey),
		zap.String("destination", dstKey),
		zap.Uint32("metric", link.Metric))
}

// GetNode returns a node by address
func (tg *TopologyGraph) GetNode(addr netip.Addr) *NetworkNode {
	tg.mu.RLock()
	defer tg.mu.RUnlock()

	return tg.Nodes[addr.String()]
}

// GetLink returns a link between two nodes
func (tg *TopologyGraph) GetLink(source, dest netip.Addr) *NetworkLink {
	tg.mu.RLock()
	defer tg.mu.RUnlock()

	srcKey := source.String()
	dstKey := dest.String()

	if links, exists := tg.Links[srcKey]; exists {
		return links[dstKey]
	}
	return nil
}

// GetNeighbors returns all neighbors of a node
func (tg *TopologyGraph) GetNeighbors(addr netip.Addr) []netip.Addr {
	tg.mu.RLock()
	defer tg.mu.RUnlock()

	neighbors := make([]netip.Addr, 0)
	if links, exists := tg.Links[addr.String()]; exists {
		for dstKey := range links {
			if dstAddr, err := netip.ParseAddr(dstKey); err == nil {
				neighbors = append(neighbors, dstAddr)
			}
		}
	}
	return neighbors
}

// NodeCount returns the number of nodes in the topology
func (tg *TopologyGraph) NodeCount() int {
	tg.mu.RLock()
	defer tg.mu.RUnlock()

	return len(tg.Nodes)
}

// LinkCount returns the number of links in the topology
func (tg *TopologyGraph) LinkCount() int {
	tg.mu.RLock()
	defer tg.mu.RUnlock()

	count := 0
	for _, links := range tg.Links {
		count += len(links)
	}
	return count
}

// RemoveLink removes a link from the topology
func (tg *TopologyGraph) RemoveLink(source, dest netip.Addr) {
	tg.mu.Lock()
	defer tg.mu.Unlock()

	srcKey := source.String()
	dstKey := dest.String()

	if links, exists := tg.Links[srcKey]; exists {
		delete(links, dstKey)
		tg.logger.Debug("Removed link from topology",
			zap.String("source", srcKey),
			zap.String("destination", dstKey))
	}
}

// PathConstraints represents QoS constraints for path computation
type PathConstraints struct {
	MinBandwidth uint64 // bps
	MaxLatency   uint32 // microseconds
	MinReliability uint8 // percentage
}

// ValidateLink checks if a link satisfies the path constraints
func (pc *PathConstraints) ValidateLink(link *NetworkLink) bool {
	if pc == nil {
		return true
	}

	if pc.MinBandwidth > 0 && link.AvailableBW < pc.MinBandwidth {
		return false
	}

	if pc.MaxLatency > 0 && link.Latency > pc.MaxLatency {
		return false
	}

	return true
}
