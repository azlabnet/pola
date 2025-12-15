// Copyright (c) 2025
//
// srv6_local.go - Read local SRv6 kernel module information

package server

import (
	"bufio"
	"fmt"
	"net/netip"
	"os"
	"strings"

	"go.uber.org/zap"
)

const (
	srv6SysfsBase = "/sys/kernel/srv6_replicate"
)

// SRv6LocalInfo represents local SRv6 kernel module configuration
type SRv6LocalInfo struct {
	HostSID      netip.Addr
	Locator      netip.Prefix
	IsReplicator bool
	Role         string // HEAD, MID, LEAF
	Destinations []SRv6Destination
}

// SRv6Destination represents a replication destination
type SRv6Destination struct {
	DestAddr netip.Addr
	SIDs     []netip.Addr
}

// ReadLocalSRv6Info reads SRv6 configuration from kernel module sysfs
func ReadLocalSRv6Info(logger *zap.Logger) (*SRv6LocalInfo, error) {
	info := &SRv6LocalInfo{
		Destinations: make([]SRv6Destination, 0),
	}

	// Read host SID
	hostSIDPath := fmt.Sprintf("%s/host_sid", srv6SysfsBase)
	if data, err := os.ReadFile(hostSIDPath); err == nil {
		sidStr := strings.TrimSpace(string(data))
		if sid, err := netip.ParseAddr(sidStr); err == nil {
			info.HostSID = sid
			logger.Debug("Read local host SID", zap.String("sid", sidStr))

			// Try to derive locator from host SID (assume /64)
			if sid.Is6() {
				// Convert to /64 prefix
				addrBytes := sid.As16()
				// Keep first 8 bytes, zero out last 8 bytes
				for i := 8; i < 16; i++ {
					addrBytes[i] = 0
				}
				locatorAddr := netip.AddrFrom16(addrBytes)
				info.Locator = netip.PrefixFrom(locatorAddr, 64)
				logger.Debug("Derived SRv6 locator", zap.String("locator", info.Locator.String()))
			}
		} else {
			logger.Warn("Failed to parse host SID", zap.String("sid", sidStr), zap.Error(err))
		}
	} else if !os.IsNotExist(err) {
		logger.Warn("Failed to read host SID", zap.Error(err))
	}

	// Read replication detail to get role
	detailPath := fmt.Sprintf("%s/replication_detail", srv6SysfsBase)
	if data, err := os.ReadFile(detailPath); err == nil {
		// Parse format: "Session ID: X, Group ID: Y, Flags: 0xZ, Role: HEAD/MID/LEAF, ..."
		lines := strings.Split(string(data), "\n")
		for _, line := range lines {
			if strings.Contains(line, "Role:") {
				parts := strings.Split(line, "Role:")
				if len(parts) >= 2 {
					role := strings.TrimSpace(strings.Fields(parts[1])[0])
					info.Role = role

					// Determine if this node can replicate
					if role == "HEAD" || role == "MID" {
						info.IsReplicator = true
					}
					logger.Debug("Read node role", zap.String("role", role), zap.Bool("isReplicator", info.IsReplicator))
					break
				}
			}
		}
	} else if !os.IsNotExist(err) {
		logger.Warn("Failed to read replication detail", zap.Error(err))
	}

	// Read destinations
	destListPath := fmt.Sprintf("%s/list_destinations", srv6SysfsBase)
	if file, err := os.Open(destListPath); err == nil {
		defer file.Close()
		scanner := bufio.NewScanner(file)

		for scanner.Scan() {
			line := strings.TrimSpace(scanner.Text())
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}

			// Parse format: "Dest: fc00::2, SIDs: fc00::10"
			// or "Destination fc00::2, SID list: fc00::10,fc00::20"
			dest := SRv6Destination{}

			// Extract destination address
			if strings.Contains(line, "Dest:") || strings.Contains(line, "Destination") {
				parts := strings.FieldsFunc(line, func(r rune) bool {
					return r == ':' || r == ','
				})

				for _, part := range parts {
					part = strings.TrimSpace(part)

					// Try to parse as IPv6 address
					if addr, err := netip.ParseAddr(part); err == nil && addr.Is6() {
						if !dest.DestAddr.IsValid() {
							dest.DestAddr = addr
						} else {
							dest.SIDs = append(dest.SIDs, addr)
						}
					}
				}

				if dest.DestAddr.IsValid() && len(dest.SIDs) > 0 {
					info.Destinations = append(info.Destinations, dest)
					logger.Debug("Read destination",
						zap.String("dest", dest.DestAddr.String()),
						zap.Int("sids", len(dest.SIDs)))
				}
			}
		}

		if err := scanner.Err(); err != nil {
			logger.Warn("Error reading destinations", zap.Error(err))
		}
	} else if !os.IsNotExist(err) {
		logger.Warn("Failed to read destinations", zap.Error(err))
	}

	logger.Info("Read local SRv6 information",
		zap.String("hostSID", info.HostSID.String()),
		zap.String("role", info.Role),
		zap.Bool("isReplicator", info.IsReplicator),
		zap.Int("destinations", len(info.Destinations)))

	return info, nil
}

// IsSRv6ModuleLoaded checks if SRv6 kernel module is loaded
func IsSRv6ModuleLoaded() bool {
	_, err := os.Stat(srv6SysfsBase)
	return !os.IsNotExist(err)
}
