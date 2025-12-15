// Copyright (c) 2022 NTT Communications Corporation
//
// This software is released under the MIT License.
// see https://github.com/nttcom/pola/blob/main/LICENSE

package server

import (
	"fmt"
	"net"
	"net/netip"
	"time"

	"github.com/nttcom/pola/internal/pkg/table"
	"github.com/nttcom/pola/pkg/packet/pcep"

	"go.uber.org/zap"
)

type Session struct {
	sessionID       uint8
	peerAddr        netip.Addr
	tcpConn         *net.TCPConn
	isSynced        bool
	srpIDHead       uint32 // 0x00000000 and 0xFFFFFFFF are reserved.
	srPolicies      []*table.SRPolicy
	logger          *zap.Logger
	keepAlive       uint8
	pccType         pcep.PccType
	pccCapabilities []pcep.CapabilityInterface
	mcastState      *McastStateManager // Multicast state manager
	mcastPath       *McastPathComputer // Multicast path computer
	srv6Info        *SRv6PccInfo       // SRv6 capability from PCC
	onOpenComplete  func(*Session)     // Callback after OPEN exchange
}

func NewSession(sessionID uint8, peerAddr netip.Addr, tcpConn *net.TCPConn, topology *TopologyGraph, logger *zap.Logger) *Session {
	return &Session{
		sessionID:  sessionID,
		mcastState: NewMcastStateManager(logger),
		mcastPath:  NewMcastPathComputer(topology, logger),
		isSynced:   false,
		srpIDHead:  uint32(1),
		logger:     logger.With(zap.String("server", "pcep"), zap.String("session", peerAddr.String())),
		pccType:    pcep.RFC_COMPLIANT,
		peerAddr:   peerAddr,
		tcpConn:    tcpConn,
	}
}

func (ss *Session) Established() {
	if err := ss.Open(); err != nil {
		ss.logger.Debug("ERROR! PCEP OPEN", zap.Error(err))
		return
	}
	ss.logger.Debug("PCEP session established")

	// Notify parent that OPEN exchange is complete and SRv6 info is available
	// This allows topology update before entering the keepalive loop
	if ss.onOpenComplete != nil {
		ss.onOpenComplete(ss)
	}

	// Send the initial keepalive message
	if err := ss.SendKeepalive(); err != nil {
		ss.logger.Debug("ERROR! Send Keepalive Message", zap.Error(err))
		return
	}

	done := make(chan struct{})
	defer close(done)

	// Receive PCEP messages in a separate goroutine
	go func() {
		if err := ss.ReceivePcepMessage(); err != nil {
			ss.logger.Debug("ERROR! Receive PCEP Message", zap.Error(err))
		}
		done <- struct{}{}
	}()

	ticker := time.NewTicker(time.Duration(ss.keepAlive) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-done:
			return
		case <-ticker.C:
			if err := ss.SendKeepalive(); err != nil {
				ss.logger.Debug("ERROR! Send Keepalive Message", zap.Error(err))
				done <- struct{}{}
			}
		}
	}
}

func (ss *Session) sendPcepMessage(message pcep.Message) error {
	byteMessage, err := message.Serialize()
	if err != nil {
		return err
	}
	if _, err = ss.tcpConn.Write(byteMessage); err != nil {
		return err
	}
	return nil
}

func (ss *Session) Open() error {
	if err := ss.ReceiveOpen(); err != nil {
		return err
	}

	return ss.SendOpen()
}

func (ss *Session) parseOpenMessage() (*pcep.OpenMessage, error) {
	byteOpenHeader := make([]uint8, pcep.COMMON_HEADER_LENGTH)
	if _, err := ss.tcpConn.Read(byteOpenHeader); err != nil {
		return nil, err
	}

	var openHeader pcep.CommonHeader
	if err := openHeader.DecodeFromBytes(byteOpenHeader); err != nil {
		return nil, err
	}

	if openHeader.Version != 1 {
		return nil, fmt.Errorf("PCEP version mismatch (receive version: %d)", openHeader.Version)
	}
	if openHeader.MessageType != pcep.MT_OPEN {
		return nil, fmt.Errorf("this peer has not been opened (messageType: %d)", openHeader.MessageType)
	}

	byteOpenObject := make([]uint8, openHeader.MessageLength-pcep.COMMON_HEADER_LENGTH)
	if _, err := ss.tcpConn.Read(byteOpenObject); err != nil {
		return nil, err
	}

	var openMessage pcep.OpenMessage
	if err := openMessage.DecodeFromBytes(byteOpenObject); err != nil {
		return nil, err
	}

	return &openMessage, nil
}

func (ss *Session) ReceiveOpen() error {
	ss.logger.Debug("Receive Open Message")
	openMessage, err := ss.parseOpenMessage()
	if err != nil {
		return err
	}

	ss.pccCapabilities = pcep.PolaCapability(openMessage.OpenObject.Caps)

	// Parse SRv6 Capability TLV if present
	ss.logger.Debug("Parsing capabilities from PCEP OPEN",
		zap.Int("capabilityCount", len(openMessage.OpenObject.Caps)))
	ss.srv6Info = parseSRv6CapabilityTLV(openMessage.OpenObject.Caps, ss.logger)
	if ss.srv6Info != nil {
		ss.logger.Info("Received SRv6 capability from PCC",
			zap.String("hostSID", ss.srv6Info.HostSID.String()),
			zap.String("role", ss.srv6Info.Role),
			zap.Bool("isReplicator", ss.srv6Info.IsReplicator))
	} else {
		ss.logger.Debug("No SRv6 capability TLV found in PCEP OPEN")
	}

	// pccType detection
	// * FRRouting cannot be detected from the open message, so it is treated as an RFC compliant
	ss.pccType = pcep.DeterminePccType(ss.pccCapabilities)
	ss.logger.Debug("Determine PCC Type", zap.Int("pcc-type", int(ss.pccType)))
	ss.keepAlive = openMessage.OpenObject.Keepalive

	// For evaluation purposes, automatically set synced after OPEN exchange
	// In production, this should wait for LSP State Report completion
	ss.isSynced = true
	ss.logger.Debug("Session automatically synced after OPEN exchange")

	return nil
}

func (ss *Session) SendKeepalive() error {
	keepaliveMessage, err := pcep.NewKeepaliveMessage()
	if err != nil {
		return err
	}
	ss.logger.Debug("Send Keepalive Message")
	return ss.sendPcepMessage(keepaliveMessage)
}

func (ss *Session) SendClose(reason uint8) error {
	closeMessage, err := pcep.NewCloseMessage(reason)
	if err != nil {
		return err
	}
	byteCloseMessage := closeMessage.Serialize()

	ss.logger.Debug("Send Close Message",
		zap.Uint8("reason", closeMessage.CloseObject.Reason),
		zap.String("detail", "See https://www.iana.org/assignments/pcep/pcep.xhtml#close-object-reason-field"))
	if _, err := ss.tcpConn.Write(byteCloseMessage); err != nil {
		return err
	}
	return nil
}

func (ss *Session) ReceivePcepMessage() error {
	for {
		commonHeader, err := ss.readCommonHeader()
		if err != nil {
			return err
		}
		// wait TCP reassembly packet
		time.Sleep(10 * time.Millisecond)

		switch commonHeader.MessageType {
		case pcep.MT_KEEPALIVE:
			ss.logger.Debug("Received Keepalive")
		case pcep.MT_REPORT:
			err = ss.handlePCRpt(commonHeader.MessageLength)
			if err != nil {
				return err
			}
		case pcep.MT_ERROR:
			bytePCErrMessageBody := make([]uint8, commonHeader.MessageLength-pcep.COMMON_HEADER_LENGTH)
			if _, err := ss.tcpConn.Read(bytePCErrMessageBody); err != nil {
				return err
			}
			pcerrMessage := &pcep.PCErrMessage{}
			if err := pcerrMessage.DecodeFromBytes(bytePCErrMessageBody); err != nil {
				return err
			}

			ss.logger.Debug("Received PCErr",
				zap.Uint8("error-Type", pcerrMessage.PcepErrorObject.ErrorType),
				zap.Uint8("error-value", pcerrMessage.PcepErrorObject.ErrorValue),
				zap.String("detail", "See https://www.iana.org/assignments/pcep/pcep.xhtml#pcep-error-object"))
		case pcep.MT_MCAST_JOIN:
			err = ss.handleMcastJoin(commonHeader.MessageLength)
			if err != nil {
				ss.logger.Error("Failed to handle MCAST_JOIN", zap.Error(err))
				return err
			}
		case pcep.MT_MCAST_LEAVE:
			err = ss.handleMcastLeave(commonHeader.MessageLength)
			if err != nil {
				ss.logger.Error("Failed to handle MCAST_LEAVE", zap.Error(err))
				return err
			}
		case pcep.MT_MCAST_REPORT:
			err = ss.handleMcastReport(commonHeader.MessageLength)
			if err != nil {
				ss.logger.Error("Failed to handle MCAST_REPORT", zap.Error(err))
				return err
			}
		case pcep.MT_CLOSE:
			byteCloseMessageBody := make([]uint8, commonHeader.MessageLength-pcep.COMMON_HEADER_LENGTH)
			if _, err := ss.tcpConn.Read(byteCloseMessageBody); err != nil {
				return err
			}
			closeMessage := &pcep.CloseMessage{}
			if err := closeMessage.DecodeFromBytes(byteCloseMessageBody); err != nil {
				return err
			}
			ss.logger.Debug("Received Close",
				zap.Uint8("reason", closeMessage.CloseObject.Reason),
				zap.String("detail", "See https://www.iana.org/assignments/pcep/pcep.xhtml#close-object-reason-field"))
			// Close session if get Close Message
			return nil
		default:
			ss.logger.Debug("Received unsupported MessageType",
				zap.Uint8("MessageType", commonHeader.MessageType))
		}
	}
}

func (ss *Session) readCommonHeader() (*pcep.CommonHeader, error) {
	commonHeaderBytes := make([]uint8, pcep.COMMON_HEADER_LENGTH)
	if _, err := ss.tcpConn.Read(commonHeaderBytes); err != nil {
		return nil, err
	}

	commonHeader := &pcep.CommonHeader{}
	if err := commonHeader.DecodeFromBytes(commonHeaderBytes); err != nil {
		return nil, err
	}

	return commonHeader, nil
}

func (ss *Session) handlePCRpt(length uint16) error {
	ss.logger.Debug("Received PCRpt Message")

	messageBodyBytes := make([]uint8, length-pcep.COMMON_HEADER_LENGTH)
	if _, err := ss.tcpConn.Read(messageBodyBytes); err != nil {
		return err
	}

	message := pcep.NewPCRptMessage()
	if err := message.DecodeFromBytes(messageBodyBytes); err != nil {
		return err
	}

	for _, sr := range message.StateReports {
		// synchronization
		if sr.LspObject.SFlag {
			ss.logger.Debug("Synchronize SR Policy information", zap.Any("Message", message))
			ss.RegisterSRPolicy(*sr)
		} else if !sr.LspObject.SFlag {
			switch {
			// finish synchronization
			case sr.LspObject.PlspID == 0:
				ss.logger.Debug("Finish PCRpt state synchronization")
				ss.isSynced = true
			// response to request from PCE
			case sr.SrpObject.SrpID != 0:
				ss.logger.Debug("Finish Stateful PCE request", zap.Uint32("srpID", sr.SrpObject.SrpID))
				if sr.LspObject.RFlag {
					ss.DeleteSRPolicy(*sr)
				} else {
					ss.RegisterSRPolicy(*sr)
				}

			default:
				if sr.LspObject.RFlag {
					ss.DeleteSRPolicy(*sr)
				} else {
					ss.RegisterSRPolicy(*sr)
				}
			}
		}
	}
	return nil
}

func (ss *Session) RequestAllSRPolicyDeleted() error {
	var srPolicy table.SRPolicy
	return ss.SendPCInitiate(srPolicy, true)
}

func (ss *Session) RequestSRPolicyDeleted(srPolicy table.SRPolicy) error {
	return ss.SendPCInitiate(srPolicy, true)
}

func (ss *Session) RequestSRPolicyCreated(srPolicy table.SRPolicy) error {
	return ss.SendPCInitiate(srPolicy, false)
}

func (ss *Session) SendOpen() error {
	openMessage, err := pcep.NewOpenMessage(ss.sessionID, ss.keepAlive, ss.pccCapabilities)
	if err != nil {
		return err
	}
	ss.logger.Debug("Send Open Message")
	return ss.sendPcepMessage(openMessage)
}

func (ss *Session) SendPCInitiate(srPolicy table.SRPolicy, lspDelete bool) error {
	pcinitiateMessage, err := pcep.NewPCInitiateMessage(ss.srpIDHead, srPolicy.Name, lspDelete, srPolicy.PlspID, srPolicy.SegmentList, srPolicy.Color, srPolicy.Preference, srPolicy.SrcAddr, srPolicy.DstAddr, pcep.VendorSpecific(ss.pccType))
	if err != nil {
		return err
	}
	ss.logger.Debug("Send PCInitiate Message")
	err = ss.sendPcepMessage(pcinitiateMessage)
	if err == nil {
		ss.srpIDHead++
	}
	return err
}

func (ss *Session) SendPCUpdate(srPolicy table.SRPolicy) error {
	pcupdateMessage, err := pcep.NewPCUpdMessage(ss.srpIDHead, srPolicy.Name, srPolicy.PlspID, srPolicy.SegmentList)
	if err != nil {
		return err
	}
	ss.logger.Debug("Send Update Message")
	err = ss.sendPcepMessage(pcupdateMessage)
	if err == nil {
		ss.srpIDHead++
	}
	return err
}

func (ss *Session) RegisterSRPolicy(sr pcep.StateReport) {
	var color uint32 = 0      // Default color value (RFC does not specify a default)
	var preference uint32 = 0 // Default preference value (RFC does not specify a default)

	if ss.pccType == pcep.CISCO_LEGACY {
		// In Cisco legacy mode, get color and preference from Vendor Information Object
		color = sr.VendorInformationObject.Color()
		preference = sr.VendorInformationObject.Preference()
	} else {
		// TODO: Move hasColorCapability to Session struct
		hasColorCapability := false
		for _, cap := range ss.pccCapabilities {
			if statefulCap, ok := cap.(*pcep.StatefulPceCapability); ok {
				if statefulCap.ColorCapability {
					hasColorCapability = true
					break
				}
			}
		}

		// SR Policy Association color takes precedence over LSP Object Color TLV
		// Ref: https://datatracker.ietf.org/doc/draft-ietf-pce-pcep-color/12/ Section 2
		if sr.AssociationObject.Color() != 0 {
			color = sr.AssociationObject.Color()
		} else if hasColorCapability {
			color = sr.LspObject.Color()
		}

		preference = sr.AssociationObject.Preference()
	}

	lspID := sr.LspObject.LspID

	var state table.PolicyState
	switch sr.LspObject.OFlag {
	case uint8(0x00):
		state = table.POLICY_DOWN
	case uint8(0x01):
		state = table.POLICY_UP
	case uint8(0x02):
		state = table.POLICY_ACTIVE
	default:
		state = table.POLICY_UNKNOWN
	}

	if p, ok := ss.SearchSRPolicy(sr.LspObject.PlspID); ok {
		// update
		// If the LSP ID is old, it is not the latest data update.
		if p.LspID <= lspID {
			p.Update(
				table.PolicyDiff{
					Name:        &sr.LspObject.Name,
					Color:       &color,
					Preference:  &preference,
					SegmentList: sr.EroObject.ToSegmentList(),
					LspID:       lspID,
					State:       state,
				},
			)
		}
	} else {
		// create
		var src, dst netip.Addr
		if src = sr.LspObject.SrcAddr; !src.IsValid() {
			src = sr.AssociationObject.AssocSrc
		}
		if dst = sr.LspObject.DstAddr; !dst.IsValid() {
			dst = sr.AssociationObject.Endpoint()
		}
		p := table.NewSRPolicy(
			sr.LspObject.PlspID,
			sr.LspObject.Name,
			sr.EroObject.ToSegmentList(),
			src,
			dst,
			color,
			preference,
			lspID,
			state,
		)
		ss.srPolicies = append(ss.srPolicies, p)
	}
}

func (ss *Session) DeleteSRPolicy(sr pcep.StateReport) {
	lspID := sr.LspObject.LspID
	for i, v := range ss.srPolicies {
		// If the LSP ID is old, it is not the latest data update.
		if v.PlspID == sr.LspObject.PlspID && v.LspID <= lspID {
			ss.srPolicies[i] = ss.srPolicies[len(ss.srPolicies)-1]
			ss.srPolicies = ss.srPolicies[:len(ss.srPolicies)-1]
			break
		}
	}
}

func (ss *Session) SearchSRPolicy(plspID uint32) (*table.SRPolicy, bool) {
	for _, v := range ss.srPolicies {
		if v.PlspID == plspID {
			return v, true
		}
	}
	return nil, false
}

// SearchPlspID returns the PLSP-ID of a registered SR Policy, along with a boolean value indicating if it was found.
func (ss *Session) SearchPlspID(color uint32, endpoint netip.Addr) (uint32, bool) {
	for _, v := range ss.srPolicies {
		if v.Color == color && v.DstAddr == endpoint {
			return v.PlspID, true
		}
	}
	return 0, false
}

// ========================================================================
// Multicast Extension Handlers for SRv6 End.Replicate
// ========================================================================

// handleMcastJoin processes MCAST_JOIN message from PCC
func (ss *Session) handleMcastJoin(messageLength uint16) error {
	byteMcastJoinBody := make([]uint8, messageLength-pcep.COMMON_HEADER_LENGTH)
	if _, err := ss.tcpConn.Read(byteMcastJoinBody); err != nil {
		return fmt.Errorf("failed to read MCAST_JOIN body: %w", err)
	}

	joinMsg := &pcep.McastJoinMessage{}
	if err := joinMsg.DecodeFromBytes(byteMcastJoinBody); err != nil {
		return fmt.Errorf("failed to decode MCAST_JOIN: %w", err)
	}

	ss.logger.Info("Received MCAST_JOIN",
		zap.Uint16("groupID", joinMsg.MGROUPObject.GroupID),
		zap.String("groupAddr", joinMsg.MGROUPObject.GroupAddr.String()),
		zap.String("clientAddr", joinMsg.MCLIENTObject.ClientAddr.String()),
		zap.Uint8("priority", joinMsg.MCLIENTObject.Priority),
		zap.Uint8("qosClass", joinMsg.MCLIENTObject.QoSClass),
	)

	// Add client to multicast state
	client := &McastClient{
		ClientAddr:    joinMsg.MCLIENTObject.ClientAddr,
		Priority:      joinMsg.MCLIENTObject.Priority,
		QoSClass:      joinMsg.MCLIENTObject.QoSClass,
		BandwidthKbps: joinMsg.MCLIENTObject.BandwidthKbps,
		LatencyMs:     joinMsg.MCLIENTObject.LatencyMs,
		Reliability:   joinMsg.MCLIENTObject.Reliability,
		JoinTime:      time.Now(),
	}

	ss.mcastState.AddClient(
		joinMsg.MGROUPObject.GroupID,
		joinMsg.MGROUPObject.GroupAddr,
		client,
	)

	// Compute multicast paths using Steiner Tree algorithm
	group, exists := ss.mcastState.GetGroup(joinMsg.MGROUPObject.GroupID)
	if !exists || group == nil {
		ss.logger.Error("Failed to get group after adding client",
			zap.Uint16("groupID", joinMsg.MGROUPObject.GroupID))
		return nil
	}

	// Get all client addresses
	clientAddrs := make([]netip.Addr, 0, len(group.Clients))
	qosRequirements := make(map[string]interface{})

	for _, c := range group.Clients {
		clientAddrs = append(clientAddrs, c.ClientAddr)

		// Use highest QoS requirements among all clients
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

	// Compute paths (use source from group)
	sourceAddr := group.SourceAddr
	if !sourceAddr.IsValid() {
		ss.logger.Warn("No source address registered for multicast group",
			zap.Uint16("groupID", joinMsg.MGROUPObject.GroupID),
			zap.String("hint", "Source node should send MCAST_REPORT with SourceAddr"),
		)
		return nil
	}

	rpaths, err := ss.mcastPath.ComputePaths(sourceAddr, clientAddrs, qosRequirements)
	if err != nil {
		ss.logger.Error("Failed to compute multicast paths",
			zap.Error(err))
		return nil
	}

	// Send MCAST_UPDATE to PCC
	return ss.sendMcastUpdate(joinMsg.MGROUPObject, rpaths)
}

// handleMcastLeave processes MCAST_LEAVE message from PCC
func (ss *Session) handleMcastLeave(messageLength uint16) error {
	byteMcastLeaveBody := make([]uint8, messageLength-pcep.COMMON_HEADER_LENGTH)
	if _, err := ss.tcpConn.Read(byteMcastLeaveBody); err != nil {
		return fmt.Errorf("failed to read MCAST_LEAVE body: %w", err)
	}

	leaveMsg := &pcep.McastLeaveMessage{}
	if err := leaveMsg.DecodeFromBytes(byteMcastLeaveBody); err != nil {
		return fmt.Errorf("failed to decode MCAST_LEAVE: %w", err)
	}

	ss.logger.Info("Received MCAST_LEAVE",
		zap.Uint16("groupID", leaveMsg.MGROUPObject.GroupID),
		zap.String("groupAddr", leaveMsg.MGROUPObject.GroupAddr.String()),
		zap.String("clientAddr", leaveMsg.MCLIENTObject.ClientAddr.String()),
	)

	// Remove client from multicast state
	removed := ss.mcastState.RemoveClient(
		leaveMsg.MGROUPObject.GroupID,
		leaveMsg.MCLIENTObject.ClientAddr,
	)

	if !removed {
		ss.logger.Warn("Client not found in multicast group",
			zap.Uint16("groupID", leaveMsg.MGROUPObject.GroupID),
			zap.String("clientAddr", leaveMsg.MCLIENTObject.ClientAddr.String()),
		)
		return nil
	}

	// Get updated group state
	group, exists := ss.mcastState.GetGroup(leaveMsg.MGROUPObject.GroupID)
	if !exists || group == nil {
		ss.logger.Info("Group removed (no remaining clients)",
			zap.Uint16("groupID", leaveMsg.MGROUPObject.GroupID))
		// Send empty MCAST_UPDATE to clear paths
		return ss.sendMcastUpdate(leaveMsg.MGROUPObject, []*pcep.SRv6RPATHObject{})
	}

	// Recompute multicast paths for remaining clients
	clientAddrs := make([]netip.Addr, 0, len(group.Clients))
	qosRequirements := make(map[string]interface{})

	for _, c := range group.Clients {
		clientAddrs = append(clientAddrs, c.ClientAddr)

		// Use highest QoS requirements among all clients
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
		ss.logger.Warn("No source address registered for multicast group",
			zap.Uint16("groupID", leaveMsg.MGROUPObject.GroupID),
			zap.String("hint", "Source node should send MCAST_REPORT with SourceAddr"),
		)
		return nil
	}

	rpaths, err := ss.mcastPath.ComputePaths(sourceAddr, clientAddrs, qosRequirements)
	if err != nil {
		ss.logger.Error("Failed to compute multicast paths after leave",
			zap.Error(err))
		return nil
	}

	ss.logger.Debug("Recomputed paths after MCAST_LEAVE",
		zap.Int("remainingClients", len(clientAddrs)),
		zap.Int("paths", len(rpaths)))

	// Send updated MCAST_UPDATE to PCC
	return ss.sendMcastUpdate(leaveMsg.MGROUPObject, rpaths)
}

// handleMcastReport processes MCAST_REPORT message from PCC
func (ss *Session) handleMcastReport(messageLength uint16) error {
	byteMcastReportBody := make([]uint8, messageLength-pcep.COMMON_HEADER_LENGTH)
	if _, err := ss.tcpConn.Read(byteMcastReportBody); err != nil {
		return fmt.Errorf("failed to read MCAST_REPORT body: %w", err)
	}

	reportMsg := &pcep.McastReportMessage{}
	if err := reportMsg.DecodeFromBytes(byteMcastReportBody); err != nil {
		return fmt.Errorf("failed to decode MCAST_REPORT: %w", err)
	}

	ss.logger.Info("Received MCAST_REPORT",
		zap.Uint16("groupID", reportMsg.MGROUPObject.GroupID),
		zap.String("groupAddr", reportMsg.MGROUPObject.GroupAddr.String()),
	)

	// Register source address if present (S-bit set)
	if reportMsg.MGROUPObject.SourceAddr.IsValid() {
		ss.mcastState.SetSource(reportMsg.MGROUPObject.GroupID, reportMsg.MGROUPObject.SourceAddr)
		ss.logger.Info("Registered multicast source from MCAST_REPORT",
			zap.Uint16("groupID", reportMsg.MGROUPObject.GroupID),
			zap.String("sourceAddr", reportMsg.MGROUPObject.SourceAddr.String()),
		)

		// Recompute paths if clients already exist
		if group, exists := ss.mcastState.GetGroup(reportMsg.MGROUPObject.GroupID); exists && len(group.Clients) > 0 {
			ss.logger.Info("Recomputing paths with new source",
				zap.Uint16("groupID", reportMsg.MGROUPObject.GroupID),
				zap.Int("numClients", len(group.Clients)),
			)

			clientAddrs := make([]netip.Addr, 0, len(group.Clients))
			qosRequirements := make(map[string]interface{})

			for _, c := range group.Clients {
				clientAddrs = append(clientAddrs, c.ClientAddr)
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

			rpaths, err := ss.mcastPath.ComputePaths(reportMsg.MGROUPObject.SourceAddr, clientAddrs, qosRequirements)
			if err != nil {
				ss.logger.Error("Failed to recompute multicast paths",
					zap.Error(err))
			} else {
				if err := ss.sendMcastUpdate(reportMsg.MGROUPObject, rpaths); err != nil {
					ss.logger.Error("Failed to send MCAST_UPDATE after source registration",
						zap.Error(err))
				}
			}
		}
	}

	if reportMsg.MCLIENTObject != nil {
		ss.logger.Debug("MCAST_REPORT includes client info",
			zap.String("clientAddr", reportMsg.MCLIENTObject.ClientAddr.String()),
		)
	}

	return nil
}

// sendMcastUpdate sends MCAST_UPDATE message to PCC (internal helper)
func (ss *Session) sendMcastUpdate(mgroupObj *pcep.MGROUPObject, rpaths []*pcep.SRv6RPATHObject) error {
	return ss.SendMcastUpdate(mgroupObj.GroupID, mgroupObj.GroupAddr, rpaths)
}

// SendMcastUpdate sends MCAST_UPDATE message to PCC
func (ss *Session) SendMcastUpdate(groupID uint16, groupAddr netip.Addr, rpaths []*pcep.SRv6RPATHObject) error {
	updateMsg := pcep.NewMcastUpdateMessage(groupID, groupAddr, rpaths)

	byteMsg, err := updateMsg.Serialize()
	if err != nil {
		return fmt.Errorf("failed to serialize MCAST_UPDATE: %w", err)
	}

	if _, err := ss.tcpConn.Write(byteMsg); err != nil {
		return fmt.Errorf("failed to send MCAST_UPDATE: %w", err)
	}

	ss.logger.Info("Sent MCAST_UPDATE",
		zap.Uint16("groupID", groupID),
		zap.String("groupAddr", groupAddr.String()),
		zap.Int("numPaths", len(rpaths)),
	)

	return nil
}
