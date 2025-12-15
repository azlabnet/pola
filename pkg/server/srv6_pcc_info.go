// Copyright (c) 2025
//
// srv6_pcc_info.go - SRv6 PCC capability information

package server

import (
	"net/netip"
	"time"

	"github.com/nttcom/pola/internal/pkg/gobgp"
	"github.com/nttcom/pola/internal/pkg/table"
	"github.com/nttcom/pola/pkg/packet/pcep"
	"go.uber.org/zap"
)

const (
	// SRv6 Capability TLV Type (experimental)
	TLV_SRV6_CAPABILITY = 65535

	// SRv6 Node Roles
	SRV6_ROLE_UNKNOWN = 0
	SRV6_ROLE_HEAD    = 1
	SRV6_ROLE_MID     = 2
	SRV6_ROLE_LEAF    = 3

	// SRv6 Capability Flags
	SRV6_CAP_END_REPLICATE = 0x01
	SRV6_CAP_END_X         = 0x02
	SRV6_CAP_END_DX6       = 0x04
)

// SRv6PccInfo represents SRv6 capability information from PCC
type SRv6PccInfo struct {
	HostSID      netip.Addr
	Locator      netip.Prefix
	Role         string
	RoleValue    uint8
	IsReplicator bool
	Capabilities uint8
}

// parseSRv6CapabilityTLV parses SRv6 Capability TLV from PCEP OPEN capabilities
func parseSRv6CapabilityTLV(caps []pcep.CapabilityInterface, logger *zap.Logger) *SRv6PccInfo {
	for _, cap := range caps {
		// Try to get the raw TLV data by checking type
		if cap.Type() == TLV_SRV6_CAPABILITY {
			// Get raw bytes from the capability
			data := cap.Serialize()
			if len(data) > 4 { // Skip TLV header (Type + Length)
				return decodeSRv6Capability(data[4:], logger)
			}
		}
	}
	return nil
}

// decodeSRv6Capability decodes SRv6 capability TLV value
func decodeSRv6Capability(data []byte, logger *zap.Logger) *SRv6PccInfo {
	// Expected format:
	// - Host SID (16 bytes)
	// - Locator (16 bytes)
	// - Locator Length (1 byte)
	// - Node Role (1 byte)
	// - Capability Flags (1 byte)
	// - Reserved (1 byte)
	// Total: 36 bytes

	if len(data) < 36 {
		logger.Warn("SRv6 Capability TLV too short", zap.Int("length", len(data)))
		return nil
	}

	info := &SRv6PccInfo{}

	// Parse Host SID (16 bytes)
	hostSIDBytes := [16]byte{}
	copy(hostSIDBytes[:], data[0:16])
	info.HostSID = netip.AddrFrom16(hostSIDBytes)

	// Parse Locator (16 bytes)
	locatorBytes := [16]byte{}
	copy(locatorBytes[:], data[16:32])
	locatorAddr := netip.AddrFrom16(locatorBytes)

	// Parse Locator Length (1 byte)
	locatorLen := data[32]
	info.Locator = netip.PrefixFrom(locatorAddr, int(locatorLen))

	// Parse Node Role (1 byte)
	info.RoleValue = data[33]
	switch info.RoleValue {
	case SRV6_ROLE_HEAD:
		info.Role = "HEAD"
		info.IsReplicator = true
	case SRV6_ROLE_MID:
		info.Role = "MID"
		info.IsReplicator = true
	case SRV6_ROLE_LEAF:
		info.Role = "LEAF"
		info.IsReplicator = false
	default:
		info.Role = "UNKNOWN"
		info.IsReplicator = false
	}

	// Parse Capability Flags (1 byte)
	info.Capabilities = data[34]

	logger.Debug("Decoded SRv6 Capability TLV",
		zap.String("hostSID", info.HostSID.String()),
		zap.String("locator", info.Locator.String()),
		zap.String("role", info.Role),
		zap.Uint8("capabilities", info.Capabilities))

	return info
}

// HasEndReplicateCapability checks if PCC supports End.Replicate function
func (info *SRv6PccInfo) HasEndReplicateCapability() bool {
	return (info.Capabilities & SRV6_CAP_END_REPLICATE) != 0
}

// HasEndXCapability checks if PCC supports End.X function
func (info *SRv6PccInfo) HasEndXCapability() bool {
	return (info.Capabilities & SRV6_CAP_END_X) != 0
}

// updateTopologyWithPccSRv6Info updates topology graph with PCC's SRv6 information
func (s *Server) updateTopologyWithPccSRv6Info(session *Session) {
	if session.srv6Info == nil {
		return
	}

	info := session.srv6Info

	// Find or create node in topology
	s.topology.mu.Lock()
	defer s.topology.mu.Unlock()

	// Use PCC peer address as node address
	nodeKey := session.peerAddr.String()

	node, exists := s.topology.Nodes[nodeKey]
	if !exists {
		// Create new node
		node = &NetworkNode{
			Addr:     session.peerAddr,
			RouterID: session.peerAddr.String(),
		}
		s.topology.Nodes[nodeKey] = node
	}

	// Update SRv6 information
	node.SRv6SID = info.HostSID
	node.SRv6Locator = info.Locator
	node.IsReplicator = info.IsReplicator
	node.Capabilities = []string{}

	if info.HasEndReplicateCapability() {
		node.Capabilities = append(node.Capabilities, "End.Replicate")
	}
	if info.HasEndXCapability() {
		node.Capabilities = append(node.Capabilities, "End.X")
	}

	s.logger.Info("Updated topology with PCC SRv6 information",
		zap.String("peerAddr", session.peerAddr.String()),
		zap.String("hostSID", info.HostSID.String()),
		zap.String("role", info.Role),
		zap.Bool("isReplicator", info.IsReplicator),
		zap.Strings("capabilities", node.Capabilities))

	// Update TED as well if enabled
	s.updateTedWithPccInfo(session.peerAddr, info)

	// Inject into BGP-LS if GoBGP client is configured
	go s.injectPccInfoToBGPLS(session.peerAddr, info)
	
	// Discover and inject link information (delayed to allow other nodes to register)
	// This ensures all nodes are registered before creating links
	go func() {
		// Wait 5 seconds for other nodes to register
		time.Sleep(5 * time.Second)
		s.discoverAndInjectLinks(session.peerAddr)
	}()
}

// injectPccInfoToBGPLS injects PCC SRv6 information into BGP-LS via GoBGP
func (s *Server) injectPccInfoToBGPLS(peerAddr netip.Addr, info *SRv6PccInfo) {
	// Check if BGP-LS injection is enabled
	if s.gobgpClient == nil {
		s.logger.Warn("BGP-LS injection disabled (no GoBGP client)",
			zap.String("peerAddr", peerAddr.String()))
		return
	}

	s.logger.Info("Starting BGP-LS injection",
		zap.String("peerAddr", peerAddr.String()),
		zap.String("srv6SID", info.HostSID.String()))

	// Use peer address directly as router ID (BGP-LS supports both IPv4 and IPv6)
	routerID := peerAddr

	// Derive ASN from locator or use a default
	// In a real deployment, this should come from configuration
	asn := uint32(65000) // Default ASN

	// Inject node into BGP-LS
	err := gobgp.InjectNodeInfo(s.gobgpClient, routerID, asn, info.HostSID)
	if err != nil {
		s.logger.Error("Failed to inject PCC node into BGP-LS",
			zap.Error(err),
			zap.String("peerAddr", peerAddr.String()),
			zap.String("routerID", routerID.String()),
			zap.Uint32("asn", asn),
			zap.String("srv6SID", info.HostSID.String()))
		return
	}

	s.logger.Info("Injected PCC node into BGP-LS",
		zap.String("peerAddr", peerAddr.String()),
		zap.String("routerID", routerID.String()),
		zap.Uint32("asn", asn),
		zap.String("srv6SID", info.HostSID.String()),
		zap.String("role", info.Role))
}

// updateTedWithPccInfo updates TED with PCC SRv6 information
func (s *Server) updateTedWithPccInfo(peerAddr netip.Addr, info *SRv6PccInfo) {
	if s.ted == nil {
		s.logger.Debug("TED is disabled, skipping TED update")
		return
	}

	// Use ASN 65000 as default (should match BGP-LS injection)
	asn := uint32(65000)
	routerID := peerAddr.String()

	// Find or create node in TED
	if s.ted.Nodes[asn] == nil {
		s.ted.Nodes[asn] = make(map[string]*table.LsNode)
	}

	node, exists := s.ted.Nodes[asn][routerID]
	if !exists {
		node = &table.LsNode{
			Asn:      asn,
			RouterID: routerID,
			Links:    make([]*table.LsLink, 0),
			Prefixes: make([]*table.LsPrefixV4, 0),
		}
		s.ted.Nodes[asn][routerID] = node
	}

	// Update node hostname with SRv6 SID
	node.Hostname = info.HostSID.String()

	// Add a simple prefix entry for loopback address resolution
	// This allows path computation to work by treating the peer address as loopback
	if len(node.Prefixes) == 0 {
		// Create a prefix from the peer address
		prefix := &table.LsPrefixV4{
			LocalNode: node,
			Prefix:    netip.PrefixFrom(peerAddr, peerAddr.BitLen()),
			SidIndex:  1, // Non-zero to indicate it's a loopback prefix
		}
		node.Prefixes = append(node.Prefixes, prefix)
	}

	s.logger.Info("Updated TED with PCC information",
		zap.String("peerAddr", peerAddr.String()),
		zap.String("routerID", routerID),
		zap.Uint32("asn", asn),
		zap.String("srv6SID", info.HostSID.String()),
		zap.String("role", info.Role),
		zap.Int("totalNodes", len(s.ted.Nodes[asn])),
		zap.Int("prefixes", len(node.Prefixes)))
}

// discoverAndInjectLinks discovers links from this node to other nodes in topology
func (s *Server) discoverAndInjectLinks(nodeAddr netip.Addr) {
	if s.gobgpClient == nil {
		return
	}

	// Wait a bit to ensure other nodes are registered
	// In a production system, this should use a more sophisticated
	// neighbor discovery mechanism (e.g., LLDP, BGP-LS from routers)
	// For now, we create links between all known nodes in the same locator
	
	s.topology.mu.RLock()
	allNodes := make([]netip.Addr, 0, len(s.topology.Nodes))
	for _, node := range s.topology.Nodes {
		allNodes = append(allNodes, node.Addr)
	}
	s.topology.mu.RUnlock()

	// Get source node info
	sourceNode := s.topology.GetNode(nodeAddr)
	if sourceNode == nil {
		s.logger.Warn("Source node not found in topology for link injection",
			zap.String("nodeAddr", nodeAddr.String()))
		return
	}

	// Create links to all other nodes in the same /48 locator
	// This is a simplified topology discovery - in production, use actual neighbor info
	asn := uint32(65000) // Default ASN
	
	for _, remoteAddr := range allNodes {
		if remoteAddr.Compare(nodeAddr) == 0 {
			continue // Skip self
		}

		remoteNode := s.topology.GetNode(remoteAddr)
		if remoteNode == nil {
			continue
		}

		// Check if nodes are in the same locator (simplified check)
		if !s.areNodesInSameNetwork(sourceNode, remoteNode) {
			continue
		}

		// Inject bidirectional links
		// Link from nodeAddr to remoteAddr
		err := gobgp.InjectLinkInfo(s.gobgpClient,
			nodeAddr, remoteAddr,
			asn, asn,
			10) // Default metric
		if err != nil {
			s.logger.Error("Failed to inject link into BGP-LS",
				zap.Error(err),
				zap.String("source", nodeAddr.String()),
				zap.String("destination", remoteAddr.String()))
			continue
		}

		// Add link to topology graph
		link := &NetworkLink{
			Source:      nodeAddr,
			Destination: remoteAddr,
			Metric:      10,
			IsUp:        true,
		}
		s.topology.AddLink(link)

		// Add link to TED if enabled
		if s.ted != nil {
			s.addLinkToTed(nodeAddr, remoteAddr, asn, 10)
		}

		s.logger.Info("Injected link into BGP-LS, topology, and TED",
			zap.String("source", nodeAddr.String()),
			zap.String("destination", remoteAddr.String()),
			zap.Uint32("metric", 10))
	}
}

// areNodesInSameNetwork checks if two nodes are in the same network
// Simplified version - checks if SRv6 locators overlap
func (s *Server) areNodesInSameNetwork(node1, node2 *NetworkNode) bool {
	// If both nodes have SRv6 locators, check if they're in the same /48
	if !node1.SRv6Locator.IsValid() || !node2.SRv6Locator.IsValid() {
		// Fallback: assume all nodes are connected if no locator info
		return true
	}

	// Check if locators share the same /48 prefix
	locator1Bytes := node1.SRv6Locator.Addr().As16()
	locator2Bytes := node2.SRv6Locator.Addr().As16()

	// Compare first 6 bytes (48 bits)
	for i := 0; i < 6; i++ {
		if locator1Bytes[i] != locator2Bytes[i] {
			return false
		}
	}

	return true
}

// addLinkToTed adds a link to the TED
func (s *Server) addLinkToTed(localAddr, remoteAddr netip.Addr, asn uint32, metric uint32) {
	if s.ted == nil {
		return
	}

	localRouterID := localAddr.String()
	remoteRouterID := remoteAddr.String()

	// Ensure both nodes exist in TED
	if s.ted.Nodes[asn] == nil {
		s.ted.Nodes[asn] = make(map[string]*table.LsNode)
	}

	localNode, localExists := s.ted.Nodes[asn][localRouterID]
	if !localExists {
		localNode = &table.LsNode{
			Asn:      asn,
			RouterID: localRouterID,
			Links:    make([]*table.LsLink, 0),
			Prefixes: make([]*table.LsPrefixV4, 0),
		}
		s.ted.Nodes[asn][localRouterID] = localNode
	}

	remoteNode, remoteExists := s.ted.Nodes[asn][remoteRouterID]
	if !remoteExists {
		remoteNode = &table.LsNode{
			Asn:      asn,
			RouterID: remoteRouterID,
			Links:    make([]*table.LsLink, 0),
			Prefixes: make([]*table.LsPrefixV4, 0),
		}
		s.ted.Nodes[asn][remoteRouterID] = remoteNode
	}

	// Create link
	link := &table.LsLink{
		LocalNode:  localNode,
		RemoteNode: remoteNode,
		Metrics: []*table.Metric{
			table.NewMetric(table.IGP_METRIC, metric),
		},
	}

	// Add link to local node's link list
	localNode.Links = append(localNode.Links, link)

	s.logger.Debug("Added link to TED",
		zap.String("localNode", localRouterID),
		zap.String("remoteNode", remoteRouterID),
		zap.Uint32("metric", metric),
		zap.Int("localNodeLinks", len(localNode.Links)))
}
