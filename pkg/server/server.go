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

	"go.uber.org/zap"
	grpc "google.golang.org/grpc"

	"github.com/nttcom/pola/internal/pkg/table"
)

type Server struct {
	sessionList []*Session
	ted         *table.LsTed
	topology    *TopologyGraph // Multicast topology graph
	logger      *zap.Logger
}

type PceOptions struct {
	PcepAddr  string
	PcepPort  string
	GrpcAddr  string
	GrpcPort  string
	TedEnable bool
	USidMode  bool
}

func NewPce(o *PceOptions, logger *zap.Logger, tedElemsChan chan []table.TedElem) ServerError {
	s := &Server{
		logger:   logger,
		topology: NewTopologyGraph(logger),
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
		return
	}

	// Create new topology graph
	newTopology := NewTopologyGraph(s.logger)

	// Iterate through TED nodes
	for _, instanceNodes := range s.ted.Nodes {
		for _, node := range instanceNodes {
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

			// Check if node supports SRv6 (via prefixes or SRv6 capabilities)
			// For now, assume all nodes can replicate if they have SRGB
			if node.SrgbBegin > 0 && node.SrgbEnd > 0 {
				netNode.IsReplicator = true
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

				// Use Adj-SID as SRv6 SID (for SR-MPLS, but similar concept)
				// In real SRv6 implementation, this should be the SRv6 Adjacency SID
				if link.AdjSid > 0 {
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

	// Replace topology
	s.topology = newTopology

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


