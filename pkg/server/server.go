// Copyright (c) 2022 NTT Communications Corporation
//
// This software is released under the MIT License.
// see https://github.com/nttcom/pola/blob/main/LICENSE

package server

import (
	"errors"
	"fmt"
	"math"
	"net"
	"net/netip"
	"strconv"

	api "github.com/osrg/gobgp/v3/api"
	"go.uber.org/zap"
	grpc "google.golang.org/grpc"

	"github.com/nttcom/pola/internal/pkg/table"
)

type Server struct {
	sessionList []*Session
	ted         *table.LsTed
	topology    *TopologyGraph // Multicast topology graph
	logger      *zap.Logger
	gobgpClient api.GobgpApiClient // GoBGP client for BGP-LS injection
}

type PceOptions struct {
	PcepAddr  string
	PcepPort  string
	GrpcAddr  string
	GrpcPort  string
	TedEnable bool
	USidMode  bool
	GobgpAddr string // GoBGP gRPC address for BGP-LS injection
	GobgpPort string // GoBGP gRPC port
}

func NewPce(o *PceOptions, logger *zap.Logger, tedElemsChan chan []table.TedElem) ServerError {
	s := &Server{
		logger:   logger,
		topology: NewTopologyGraph(logger),
	}

	// Initialize GoBGP client for BGP-LS injection if configured
	if o.GobgpAddr != "" && o.GobgpPort != "" {
		gobgpAddress := o.GobgpAddr + ":" + o.GobgpPort
		conn, err := grpc.Dial(
			gobgpAddress,
			grpc.WithInsecure(),
			grpc.WithBlock(),
		)
		if err != nil {
			logger.Warn("Failed to connect to GoBGP for BGP-LS injection",
				zap.Error(err),
				zap.String("address", gobgpAddress))
		} else {
			s.gobgpClient = api.NewGobgpApiClient(conn)
			logger.Info("Connected to GoBGP for BGP-LS injection",
				zap.String("address", gobgpAddress))
		}
	}

	if o.TedEnable {
		s.ted = &table.LsTed{
			ID:    1,
			Nodes: map[uint32]map[string]*table.LsNode{},
		}

		// Update TED and Topology
		go func() {
			for {
				tedElems := <-tedElemsChan
				ted := &table.LsTed{
					ID:    s.ted.ID,
					Nodes: map[uint32]map[string]*table.LsNode{},
				}
				ted.Update(tedElems)
				s.ted = ted

				// Update topology graph from TED
				s.updateTopologyFromTED()

				// Trigger path recomputation for all active multicast groups
				s.recomputeAllMcastPaths()

				logger.Debug("Update TED and Topology")
			}
		}()
	}

	errChan := make(chan ServerError)
	go func() {
		if err := s.Serve(o.PcepAddr, o.PcepPort, o.USidMode); err != nil {
			errChan <- ServerError{
				Server: "pcep",
				Error:  err,
			}
		}
	}()

	go func() {
		grpcServer := grpc.NewServer()
		apiServer := NewAPIServer(s, grpcServer, o.USidMode, logger)
		if err := apiServer.Serve(o.GrpcAddr, o.GrpcPort); err != nil {
			errChan <- ServerError{
				Server: "grpc",
				Error:  err,
			}
		}
	}()

	serverError := <-errChan
	logger.Error("Server encountered an error", zap.String("server", serverError.Server), zap.Error(serverError.Error))
	return serverError
}

func (s *Server) Serve(address string, port string, usidMode bool) error {
	a, err := netip.ParseAddr(address)
	if err != nil {
		return fmt.Errorf("failed to parse address %s: %w", address, err)
	}
	p, err := strconv.Atoi(port)
	if err != nil {
		return fmt.Errorf("failed to convert port %s: %w", port, err)
	}
	if p > math.MaxUint16 {
		return errors.New("invalid PCEP listen port")
	}
	localAddr := netip.AddrPortFrom(a, uint16(p))

	s.logger.Info("start listening on PCEP port", zap.String("address", localAddr.String()))
	l, err := net.ListenTCP("tcp", net.TCPAddrFromAddrPort(localAddr))
	if err != nil {
		return fmt.Errorf("failed to listen on PCEP port %s: %w", localAddr.String(), err)
	}
	defer func() {
		if err := l.Close(); err != nil {
			s.logger.Warn("failed to close PCEP listener", zap.Error(err))
		}
	}()

	sessionID := uint8(1)
	for {
		tcpConn, err := l.AcceptTCP()
		if err != nil {
			return fmt.Errorf("failed to accept TCP connection: %w", err)
		}
		peerAddrPort, err := netip.ParseAddrPort(tcpConn.RemoteAddr().String())
		if err != nil {
			return fmt.Errorf("failed to parse remote address %s: %w", tcpConn.RemoteAddr().String(), err)
		}
		ss := NewSession(sessionID, peerAddrPort.Addr(), tcpConn, s.topology, s.logger)
		ss.logger.Info("start PCEP session")

		// Set callback to update topology after OPEN exchange
		ss.onOpenComplete = func(session *Session) {
			if session.srv6Info != nil {
				s.logger.Info("Calling updateTopologyWithPccSRv6Info",
					zap.String("peerAddr", session.peerAddr.String()),
					zap.String("srv6SID", session.srv6Info.HostSID.String()))
				s.updateTopologyWithPccSRv6Info(session)
			} else {
				s.logger.Debug("No SRv6 info to update topology")
			}
		}

		s.sessionList = append(s.sessionList, ss)
		go func() {
			ss.Established()

			s.closeSession(ss)
			ss.logger.Info("close PCEP session")
		}()
		sessionID++
	}
}

func (s *Server) closeSession(session *Session) {
	if err := session.tcpConn.Close(); err != nil {
		s.logger.Warn("failed to close TCP connection", zap.Error(err))
	}

	// Remove Session List
	for i, v := range s.sessionList {
		if v.sessionID == session.sessionID {
			s.sessionList[i] = s.sessionList[len(s.sessionList)-1]
			s.sessionList = s.sessionList[:len(s.sessionList)-1]
			break
		}
	}
}

// SearchSession returns a struct pointer of (Synced) session.
// If not exist, return nil
func (s *Server) SearchSession(peerAddr netip.Addr, onlySynced bool) *Session {
	for _, pcepSession := range s.sessionList {
		if pcepSession.peerAddr == peerAddr {
			if !onlySynced || pcepSession.isSynced {
				return pcepSession
			}
		}
	}
	return nil
}

// SRPolicies returns a map of registered SR Policy with key sessionAddr
func (s *Server) SRPolicies() map[netip.Addr][]*table.SRPolicy {
	srPolicies := make(map[netip.Addr][]*table.SRPolicy)
	for _, ss := range s.sessionList {
		if ss.isSynced {
			srPolicies[ss.peerAddr] = ss.srPolicies
		}
	}
	return srPolicies
}

// updateTopologyFromTED updates the topology graph from BGP-LS TED
func (s *Server) updateTopologyFromTED() {
	if s.ted == nil {
		s.logger.Debug("TED is nil, skipping topology update")
		return
	}

	s.logger.Debug("Starting topology update from TED",
		zap.Int("tedInstanceCount", len(s.ted.Nodes)))

	// Create new topology graph
	newTopology := NewTopologyGraph(s.logger)

	// Read local SRv6 kernel module information
	var localSRv6Info *SRv6LocalInfo
	if IsSRv6ModuleLoaded() {
		if info, err := ReadLocalSRv6Info(s.logger); err == nil {
			localSRv6Info = info
			s.logger.Info("Loaded local SRv6 kernel module info",
				zap.String("hostSID", info.HostSID.String()),
				zap.Bool("isReplicator", info.IsReplicator),
				zap.String("role", info.Role))
		} else {
			s.logger.Warn("Failed to read local SRv6 info", zap.Error(err))
		}
	}

	// Iterate through TED nodes
	nodeCount := 0
	for _, instanceNodes := range s.ted.Nodes {
		for _, node := range instanceNodes {
			nodeCount++
			// Create network node
			netNode := &NetworkNode{
				RouterID: node.RouterID,
			}

			// Parse node address from Router ID
			if addr, err := netip.ParseAddr(node.RouterID); err == nil {
				netNode.Addr = addr
			} else {
				// Try to get from loopback address
				if loAddr, err := node.LoopbackAddr(); err == nil {
					netNode.Addr = loAddr
				}
			}

			// Check if this is the local node (by comparing with local SRv6 info)
			isLocalNode := false
			if localSRv6Info != nil && localSRv6Info.HostSID.IsValid() {
				// Compare with host SID or derived locator
				if localSRv6Info.Locator.IsValid() {
					// Check if node address is within local SRv6 locator
					if localSRv6Info.Locator.Contains(netNode.Addr) {
						isLocalNode = true
					}
				}
				// Direct comparison with host SID
				if netNode.Addr == localSRv6Info.HostSID {
					isLocalNode = true
				}
			}

			// Set SRv6 capabilities
			if isLocalNode && localSRv6Info != nil {
				// Use local kernel module information
				netNode.SRv6SID = localSRv6Info.HostSID
				netNode.SRv6Locator = localSRv6Info.Locator
				netNode.IsReplicator = localSRv6Info.IsReplicator
				netNode.Capabilities = []string{
					"End.Replicate", // RFC 9524
					"End.X",         // Adjacency SID
				}
				s.logger.Info("Updated local node with kernel module info",
					zap.String("addr", netNode.Addr.String()),
					zap.String("sid", netNode.SRv6SID.String()),
					zap.Bool("isReplicator", netNode.IsReplicator),
					zap.String("role", localSRv6Info.Role))
			} else {
				// Use BGP-LS TED information (for remote nodes)
				// Check for SRv6 capabilities via BGP-LS attributes
				// For now, assume nodes with SR capabilities can replicate
				if node.SrgbBegin > 0 && node.SrgbEnd > 0 {
					// This is SR-MPLS, but we assume SRv6 capability as well
					netNode.IsReplicator = true
					netNode.Capabilities = []string{"SR-MPLS"}

					// Try to derive SRv6 SID from loopback if available
					if loAddr, err := node.LoopbackAddr(); err == nil {
						netNode.SRv6SID = loAddr
					}
				}
			}

			newTopology.AddNode(netNode)

			// Add links from this node
			for _, link := range node.Links {
				netLink := &NetworkLink{
					IsUp: true, // Assume link is up if present in TED
				}

				// Parse source and destination addresses
				netLink.Source = link.LocalIP
				netLink.Destination = link.RemoteIP

				// Get metric
				for _, metric := range link.Metrics {
					if metric.Type.String() == "IGP" || metric.Type.String() == "TE-DEFAULT" {
						netLink.Metric = metric.Value
						break
					}
				}

				// Determine SRv6 Adjacency SID
				if isLocalNode && localSRv6Info != nil && localSRv6Info.Locator.IsValid() {
					// For local node, derive End.X SID from locator
					// Format: locator + interface-specific portion
					// Simple approach: use last octet of remote IP
					locatorAddr := localSRv6Info.Locator.Addr()
					locatorBytes := locatorAddr.As16()

					// Use remote IP's last 2 bytes as function identifier
					if link.RemoteIP.Is6() {
						remoteBytes := link.RemoteIP.As16()
						locatorBytes[14] = remoteBytes[14]
						locatorBytes[15] = remoteBytes[15]
						netLink.SRv6SID = netip.AddrFrom16(locatorBytes)
					}
				} else if link.AdjSid > 0 {
					// For remote nodes, use BGP-LS Adj-SID
					// Convert MPLS label to a placeholder IPv6 address
					// In production, this should be the actual SRv6 Adj SID from BGP-LS
					sidStr := fmt.Sprintf("fc00::%x", link.AdjSid)
					if sid, err := netip.ParseAddr(sidStr); err == nil {
						netLink.SRv6SID = sid
					}
				}

				// Set default bandwidth if not available
				netLink.Bandwidth = 1000000000   // 1 Gbps default
				netLink.AvailableBW = 1000000000 // 1 Gbps default

				newTopology.AddLink(netLink)
			}
		}
	}

	s.logger.Debug("Processed TED nodes", zap.Int("nodeCount", nodeCount))

	// Replace topology
	s.topology = newTopology

	// Re-apply PCC SRv6 information from active sessions
	for _, session := range s.sessionList {
		if session.srv6Info != nil {
			s.updateTopologyWithPccSRv6Info(session)
		}
	}

	s.logger.Info("Topology updated from TED",
		zap.Int("nodes", newTopology.NodeCount()),
		zap.Int("links", newTopology.LinkCount()))
}

// recomputeAllMcastPaths recomputes paths for all active multicast groups
// This should be called when topology changes
func (s *Server) recomputeAllMcastPaths() {
	for _, session := range s.sessionList {
		if !session.isSynced {
			continue
		}

		// Get all active groups for this session
		groups := session.mcastState.GetAllGroups()

		for _, group := range groups {
			if len(group.Clients) == 0 {
				continue
			}

			// Get all client addresses
			clientAddrs := make([]netip.Addr, 0, len(group.Clients))
			qosRequirements := make(map[string]interface{})

			for _, c := range group.Clients {
				clientAddrs = append(clientAddrs, c.ClientAddr)

				// Use highest QoS requirements
				if c.BandwidthKbps > 0 {
					if bw, ok := qosRequirements["bandwidth_kbps"].(uint16); !ok || c.BandwidthKbps > bw {
						qosRequirements["bandwidth_kbps"] = c.BandwidthKbps
					}
				}
				if c.LatencyMs > 0 {
					if lat, ok := qosRequirements["latency_ms"].(uint32); !ok || c.LatencyMs < lat {
						qosRequirements["latency_ms"] = c.LatencyMs
					}
				}
				if c.Reliability > 0 {
					if rel, ok := qosRequirements["reliability"].(uint8); !ok || c.Reliability > rel {
						qosRequirements["reliability"] = c.Reliability
					}
				}
			}

			// Compute updated paths
			sourceAddr := group.SourceAddr
			if !sourceAddr.IsValid() {
				sourceAddr = session.peerAddr
			}

			rpaths, err := session.mcastPath.ComputePaths(sourceAddr, clientAddrs, qosRequirements)
			if err != nil {
				s.logger.Error("Failed to recompute paths after topology change",
					zap.Uint16("groupID", group.GroupID),
					zap.Error(err))
				continue
			}

			// Send MCAST_UPDATE
			if err := session.SendMcastUpdate(group.GroupID, group.GroupAddr, rpaths); err != nil {
				s.logger.Error("Failed to send MCAST_UPDATE after topology change",
					zap.Uint16("groupID", group.GroupID),
					zap.Error(err))
			} else {
				s.logger.Info("Sent updated paths due to topology change",
					zap.Uint16("groupID", group.GroupID),
					zap.Int("clients", len(clientAddrs)),
					zap.Int("paths", len(rpaths)))
			}
		}
	}
}
