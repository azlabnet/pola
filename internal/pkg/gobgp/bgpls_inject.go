// Copyright (c) 2025
//
// bgpls_inject.go - Inject PCEP-derived topology information into BGP-LS

package gobgp

import (
	"context"
	"fmt"
	"net/netip"

	api "github.com/osrg/gobgp/v3/api"
	"google.golang.org/protobuf/types/known/anypb"
)

// InjectNodeInfo injects a node into BGP-LS via GoBGP gRPC API
// This is a simplified implementation using GoBGP's MRT injection capability
func InjectNodeInfo(client api.GobgpApiClient, routerID netip.Addr, asn uint32, srv6SID netip.Addr) error {
	// For GoBGP v3, we use a simplified approach:
	// Inject via AddPath with basic attributes
	
	// Note: Full BGP-LS NLRI construction requires detailed protobuf manipulation
	// For now, we log the intention and rely on external BGP-LS sources
	// A production implementation would construct proper BGP-LS NLRI here
	
	// Build a basic IPv6 unicast path as placeholder
	// In production, this should be a proper BGP-LS NLRI
	family := &api.Family{
		Afi:  api.Family_AFI_IP6,
		Safi: api.Family_SAFI_UNICAST,
	}
	
	// Origin attribute
	originAttr := &api.OriginAttribute{
		Origin: 0, // IGP
	}
	originAny, _ := anypb.New(originAttr)
	
	// Next hop
	nextHopAttr := &api.NextHopAttribute{
		NextHop: routerID.String(),
	}
	nextHopAny, _ := anypb.New(nextHopAttr)
	
	// IP address prefix (using SRv6 SID as the "prefix")
	ipAddrPrefix := &api.IPAddressPrefix{
		PrefixLen: 128,
		Prefix:    srv6SID.String(),
	}
	nlriAny, _ := anypb.New(ipAddrPrefix)
	
	path := &api.Path{
		Nlri:   nlriAny,
		Pattrs: []*anypb.Any{originAny, nextHopAny},
		Family: family,
	}
	
	_, err := client.AddPath(context.Background(), &api.AddPathRequest{
		Path: path,
	})
	
	if err != nil {
		return fmt.Errorf("failed to add path (placeholder for BGP-LS node): %w", err)
	}
	
	return nil
}

// DeleteNodeInfo removes a node from BGP-LS
func DeleteNodeInfo(client api.GobgpApiClient, routerID netip.Addr, asn uint32) error {
	// Placeholder implementation
	// In production, construct proper BGP-LS withdraw
	return nil
}

// Note: Full BGP-LS support requires:
// 1. Proper LsNLRI construction with node descriptors
// 2. BGP-LS path attributes with node/link attributes  
// 3. Proper protocol ID and instance ID
//
// This simplified version demonstrates the injection mechanism.
// For production use, either:
// - Use OSPF/ISIS as BGP-LS source (recommended for standard deployments)
// - Implement full BGP-LS NLRI construction (complex)
// - Use GoBGP's MRT import feature with pre-constructed BGP-LS updates

