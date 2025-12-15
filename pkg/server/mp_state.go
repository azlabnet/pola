// Copyright (c) 2025
//
// This software is released under the MIT License.

package server

import (
	"net/netip"
	"sync"
	"time"

	"go.uber.org/zap"
)

// McastClient represents a multicast client
type McastClient struct {
	ClientAddr    netip.Addr
	Priority      uint8
	QoSClass      uint8
	BandwidthKbps uint16
	LatencyMs     uint32
	Reliability   uint8
	JoinTime      time.Time
}

// McastGroup represents a multicast group
type McastGroup struct {
	GroupID       uint16
	GroupAddr     netip.Addr
	Clients       map[string]*McastClient // key: ClientAddr.String()
	SourceAddr    netip.Addr              // Multicast source
	RepPoints     map[string][]netip.Addr // key: destination, value: SID list
	LastUpdate    time.Time
}

// McastStateManager manages multicast groups and clients
type McastStateManager struct {
	groups map[uint16]*McastGroup // key: GroupID
	mu     sync.RWMutex
	logger *zap.Logger
}

// NewMcastStateManager creates a new multicast state manager
func NewMcastStateManager(logger *zap.Logger) *McastStateManager {
	return &McastStateManager{
		groups: make(map[uint16]*McastGroup),
		logger: logger.With(zap.String("component", "mcast-state")),
	}
}

// AddClient adds a client to a multicast group
func (m *McastStateManager) AddClient(groupID uint16, groupAddr netip.Addr, client *McastClient) {
	m.mu.Lock()
	defer m.mu.Unlock()

	group, exists := m.groups[groupID]
	if !exists {
		group = &McastGroup{
			GroupID:    groupID,
			GroupAddr:  groupAddr,
			Clients:    make(map[string]*McastClient),
			RepPoints:  make(map[string][]netip.Addr),
			LastUpdate: time.Now(),
		}
		m.groups[groupID] = group
		m.logger.Info("Created new multicast group",
			zap.Uint16("groupID", groupID),
			zap.String("groupAddr", groupAddr.String()),
		)
	}

	clientKey := client.ClientAddr.String()
	group.Clients[clientKey] = client
	group.LastUpdate = time.Now()

	m.logger.Info("Added client to multicast group",
		zap.Uint16("groupID", groupID),
		zap.String("clientAddr", clientKey),
		zap.Int("totalClients", len(group.Clients)),
	)
}

// RemoveClient removes a client from a multicast group
func (m *McastStateManager) RemoveClient(groupID uint16, clientAddr netip.Addr) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	group, exists := m.groups[groupID]
	if !exists {
		return false
	}

	clientKey := clientAddr.String()
	if _, exists := group.Clients[clientKey]; !exists {
		return false
	}

	delete(group.Clients, clientKey)
	group.LastUpdate = time.Now()

	m.logger.Info("Removed client from multicast group",
		zap.Uint16("groupID", groupID),
		zap.String("clientAddr", clientKey),
		zap.Int("remainingClients", len(group.Clients)),
	)

	// If no clients left, remove the group
	if len(group.Clients) == 0 {
		delete(m.groups, groupID)
		m.logger.Info("Removed empty multicast group",
			zap.Uint16("groupID", groupID),
		)
	}

	return true
}

// GetGroup returns a multicast group by ID
func (m *McastStateManager) GetGroup(groupID uint16) (*McastGroup, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	group, exists := m.groups[groupID]
	return group, exists
}

// GetAllGroups returns all multicast groups
func (m *McastStateManager) GetAllGroups() []*McastGroup {
	m.mu.RLock()
	defer m.mu.RUnlock()

	groups := make([]*McastGroup, 0, len(m.groups))
	for _, group := range m.groups {
		groups = append(groups, group)
	}
	return groups
}

// UpdateReplicationPoints updates the replication points for a group
func (m *McastStateManager) UpdateReplicationPoints(groupID uint16, repPoints map[string][]netip.Addr) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	group, exists := m.groups[groupID]
	if !exists {
		return false
	}

	group.RepPoints = repPoints
	group.LastUpdate = time.Now()

	m.logger.Info("Updated replication points",
		zap.Uint16("groupID", groupID),
		zap.Int("numPaths", len(repPoints)),
	)

	return true
}

// SetSource sets the source address for a multicast group
func (m *McastStateManager) SetSource(groupID uint16, sourceAddr netip.Addr) bool {
	m.mu.Lock()
	defer m.mu.Unlock()

	group, exists := m.groups[groupID]
	if !exists {
		return false
	}

	group.SourceAddr = sourceAddr
	group.LastUpdate = time.Now()

	m.logger.Info("Set multicast source",
		zap.Uint16("groupID", groupID),
		zap.String("sourceAddr", sourceAddr.String()),
	)

	return true
}

// GetClientAddresses returns all client addresses for a group
func (m *McastStateManager) GetClientAddresses(groupID uint16) []netip.Addr {
	m.mu.RLock()
	defer m.mu.RUnlock()

	group, exists := m.groups[groupID]
	if !exists {
		return nil
	}

	addrs := make([]netip.Addr, 0, len(group.Clients))
	for _, client := range group.Clients {
		addrs = append(addrs, client.ClientAddr)
	}
	return addrs
}

// GetStats returns statistics about multicast state
func (m *McastStateManager) GetStats() map[string]interface{} {
	m.mu.RLock()
	defer m.mu.RUnlock()

	totalClients := 0
	totalPaths := 0
	for _, group := range m.groups {
		totalClients += len(group.Clients)
		totalPaths += len(group.RepPoints)
	}

	return map[string]interface{}{
		"total_groups":   len(m.groups),
		"total_clients":  totalClients,
		"total_paths":    totalPaths,
	}
}
