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
// Constructs proper BGP-LS Node NLRI with node descriptors and attributes
func InjectNodeInfo(client api.GobgpApiClient, routerID netip.Addr, asn uint32, srv6SID netip.Addr) error {
	// Convert router ID to bytes for IGP Router ID
	// For IPv6, use the full 16-byte representation
	// For IPv4, use 4-byte representation
	var igpRouterIDBytes []byte
	if routerID.Is4() {
		igpRouterIDBytes = routerID.AsSlice()
	} else {
		igpRouterIDBytes = routerID.AsSlice()
	}

	// Build BGP-LS Node Descriptor
	nodeDescriptor := &api.LsNodeDescriptor{
		Asn:         asn,
		BgpLsId:     0, // BGP-LS Identifier (can be 0 for PCEP-derived topology)
		IgpRouterId: string(igpRouterIDBytes),
		BgpRouterId: routerID.String(),
		Pseudonode:  false,
	}

	// Build BGP-LS Node NLRI
	nodeNLRI := &api.LsNodeNLRI{
		LocalNode: nodeDescriptor,
	}

	// Pack into Any
	nodeNLRIAny, err := anypb.New(nodeNLRI)
	if err != nil {
		return fmt.Errorf("failed to pack LsNodeNLRI: %w", err)
	}

	// Build LsAddrPrefix (the actual NLRI for BGP-LS)
	lsAddrPrefix := &api.LsAddrPrefix{
		Type:       api.LsNLRIType_LS_NLRI_NODE,
		Nlri:       nodeNLRIAny,
		ProtocolId: api.LsProtocolID_LS_PROTOCOL_STATIC, // PCEP-derived = static
		Identifier: 0,                                   // Instance identifier
	}

	lsAddrPrefixAny, err := anypb.New(lsAddrPrefix)
	if err != nil {
		return fmt.Errorf("failed to pack LsAddrPrefix: %w", err)
	}

	// Build BGP-LS path attributes

	// 1. Origin attribute (IGP)
	originAttr := &api.OriginAttribute{
		Origin: 0, // IGP
	}
	originAny, _ := anypb.New(originAttr)

	// 2. Next Hop (required for BGP-LS, use 0.0.0.0 for local injection)
	nextHopAttr := &api.NextHopAttribute{
		NextHop: "0.0.0.0",
	}
	nextHopAny, _ := anypb.New(nextHopAttr)

	// 3. AS Path (empty for iBGP)
	asPathAttr := &api.AsPathAttribute{
		Segments: []*api.AsSegment{},
	}
	asPathAny, _ := anypb.New(asPathAttr)

	// 4. Local Pref (for iBGP)
	localPrefAttr := &api.LocalPrefAttribute{
		LocalPref: 100,
	}
	localPrefAny, _ := anypb.New(localPrefAttr)

	// 5. BGP-LS Attribute (minimal, avoid SR Capability TLV parsing issues)
	// Omit complex attributes to prevent TED conversion errors
	// The node will be identified by IgpRouterId and BgpRouterId only
	lsAttribute := &api.LsAttribute{
		Node: &api.LsAttributeNode{
			// Keep it minimal - no SR Capabilities to avoid TED parsing errors
		},
	}
	lsAttributeAny, _ := anypb.New(lsAttribute)

	// Build the complete path
	family := &api.Family{
		Afi:  api.Family_AFI_LS,
		Safi: api.Family_SAFI_LS,
	}

	path := &api.Path{
		Nlri:   lsAddrPrefixAny,
		Pattrs: []*anypb.Any{originAny, nextHopAny, asPathAny, localPrefAny, lsAttributeAny},
		Family: family,
	}

	// Inject the path into GoBGP
	_, err = client.AddPath(context.Background(), &api.AddPathRequest{
		Path: path,
	})

	if err != nil {
		return fmt.Errorf("failed to inject BGP-LS node (Router ID: %s, ASN: %d): %w",
			routerID.String(), asn, err)
	}

	return nil
}

// DeleteNodeInfo removes a node from BGP-LS
func DeleteNodeInfo(client api.GobgpApiClient, routerID netip.Addr, asn uint32) error {
	// Convert router ID to bytes
	var igpRouterIDBytes []byte
	if routerID.Is4() {
		igpRouterIDBytes = routerID.AsSlice()
	} else {
		igpRouterIDBytes = routerID.AsSlice()
	}

	// Build the same NLRI for withdrawal
	nodeDescriptor := &api.LsNodeDescriptor{
		Asn:         asn,
		BgpLsId:     0,
		IgpRouterId: string(igpRouterIDBytes),
		BgpRouterId: routerID.String(),
		Pseudonode:  false,
	}

	nodeNLRI := &api.LsNodeNLRI{
		LocalNode: nodeDescriptor,
	}

	nodeNLRIAny, err := anypb.New(nodeNLRI)
	if err != nil {
		return fmt.Errorf("failed to pack LsNodeNLRI for deletion: %w", err)
	}

	lsAddrPrefix := &api.LsAddrPrefix{
		Type:       api.LsNLRIType_LS_NLRI_NODE,
		Nlri:       nodeNLRIAny,
		ProtocolId: api.LsProtocolID_LS_PROTOCOL_STATIC,
		Identifier: 0,
	}

	lsAddrPrefixAny, err := anypb.New(lsAddrPrefix)
	if err != nil {
		return fmt.Errorf("failed to pack LsAddrPrefix for deletion: %w", err)
	}

	family := &api.Family{
		Afi:  api.Family_AFI_LS,
		Safi: api.Family_SAFI_LS,
	}

	path := &api.Path{
		Nlri:   lsAddrPrefixAny,
		Family: family,
	}

	_, err = client.DeletePath(context.Background(), &api.DeletePathRequest{
		Path: path,
	})

	if err != nil {
		return fmt.Errorf("failed to delete BGP-LS node (Router ID: %s): %w",
			routerID.String(), err)
	}

	return nil
}

// InjectLinkInfo injects a link into BGP-LS (for future use)
func InjectLinkInfo(client api.GobgpApiClient,
	localRouterID, remoteRouterID netip.Addr,
	localASN, remoteASN uint32,
	metric uint32) error {

	// Build local and remote node descriptors
	localNode := &api.LsNodeDescriptor{
		Asn:         localASN,
		IgpRouterId: localRouterID.String(),
		BgpRouterId: localRouterID.String(),
	}

	remoteNode := &api.LsNodeDescriptor{
		Asn:         remoteASN,
		IgpRouterId: remoteRouterID.String(),
		BgpRouterId: remoteRouterID.String(),
	}

	// Build link descriptor
	linkDescriptor := &api.LsLinkDescriptor{
		InterfaceAddrIpv4: localRouterID.String(),
		NeighborAddrIpv4:  remoteRouterID.String(),
	}

	// Build BGP-LS Link NLRI
	linkNLRI := &api.LsLinkNLRI{
		LocalNode:      localNode,
		RemoteNode:     remoteNode,
		LinkDescriptor: linkDescriptor,
	}

	linkNLRIAny, err := anypb.New(linkNLRI)
	if err != nil {
		return fmt.Errorf("failed to pack LsLinkNLRI: %w", err)
	}

	lsAddrPrefix := &api.LsAddrPrefix{
		Type:       api.LsNLRIType_LS_NLRI_LINK,
		Nlri:       linkNLRIAny,
		ProtocolId: api.LsProtocolID_LS_PROTOCOL_STATIC,
		Identifier: 0,
	}

	lsAddrPrefixAny, err := anypb.New(lsAddrPrefix)
	if err != nil {
		return fmt.Errorf("failed to pack LsAddrPrefix: %w", err)
	}

	// Build attributes
	originAttr := &api.OriginAttribute{Origin: 0}
	originAny, _ := anypb.New(originAttr)

	nextHopAttr := &api.NextHopAttribute{NextHop: "0.0.0.0"}
	nextHopAny, _ := anypb.New(nextHopAttr)

	asPathAttr := &api.AsPathAttribute{Segments: []*api.AsSegment{}}
	asPathAny, _ := anypb.New(asPathAttr)

	localPrefAttr := &api.LocalPrefAttribute{LocalPref: 100}
	localPrefAny, _ := anypb.New(localPrefAttr)

	// Link attributes (metric)
	lsAttribute := &api.LsAttribute{
		Link: &api.LsAttributeLink{
			IgpMetric: metric,
		},
	}
	lsAttributeAny, _ := anypb.New(lsAttribute)

	family := &api.Family{
		Afi:  api.Family_AFI_LS,
		Safi: api.Family_SAFI_LS,
	}

	path := &api.Path{
		Nlri:   lsAddrPrefixAny,
		Pattrs: []*anypb.Any{originAny, nextHopAny, asPathAny, localPrefAny, lsAttributeAny},
		Family: family,
	}

	_, err = client.AddPath(context.Background(), &api.AddPathRequest{
		Path: path,
	})

	if err != nil {
		return fmt.Errorf("failed to inject BGP-LS link: %w", err)
	}

	return nil
}
