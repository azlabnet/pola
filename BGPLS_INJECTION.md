# BGP-LS Injection Feature

## Overview

This feature enables PCE (pola) to inject PCEP-derived topology information into BGP-LS, making PCC node information available to the BGP-LS Route Reflector without requiring OSPF/ISIS.

## Architecture

```
┌─────────────────────────────────────────────────────┐
│  PCC Node (Openpcc)                                 │
│                                                     │
│  PCEP Session → PCE                                 │
│  (SRv6 Capability TLV)                              │
│    - Router ID: 192.168.122.11                      │
│    - SRv6 SID: fd77::1                              │
│    - ASN: 65000                                     │
└─────────────────────────────────────────────────────┘
                        │
                        │ PCEP (port 4189)
                        ▼
┌─────────────────────────────────────────────────────┐
│  PCE (pola)                                         │
│                                                     │
│  1. Receive SRv6 Capability via PCEP                │
│  2. Extract: Router ID, SRv6 SID, ASN               │
│  3. Construct BGP-LS Node NLRI                      │
│  4. Inject via GoBGP gRPC API                       │
└─────────────────────────────────────────────────────┘
                        │
                        │ gRPC (port 50051)
                        ▼
┌─────────────────────────────────────────────────────┐
│  BGP-LS Route Reflector (GoBGP)                     │
│                                                     │
│  BGP-LS RIB:                                        │
│  - Node: 192.168.122.11 (ASN 65000)                 │
│    Attributes: Name=PCC-192.168.122.11              │
│                                                     │
│  Distributed to all BGP-LS clients                  │
└─────────────────────────────────────────────────────┘
```

## Implementation Details

### BGP-LS Node NLRI Construction

The implementation constructs proper BGP-LS Node NLRI according to RFC 7752:

```go
// Node Descriptor
nodeDescriptor := &api.LsNodeDescriptor{
    Asn:          asn,                    // AS Number from PCEP
    BgpLsId:      0,                      // BGP-LS Identifier
    IgpRouterId:  routerID.String(),      // IGP Router ID
    BgpRouterId:  routerID.String(),      // BGP Router ID
    Pseudonode:   false,
}

// Node NLRI
nodeNLRI := &api.LsNodeNLRI{
    LocalNode: nodeDescriptor,
}

// LsAddrPrefix (AFI=16388, SAFI=71)
lsAddrPrefix := &api.LsAddrPrefix{
    Type:       api.LsNLRIType_LS_NLRI_NODE,
    Nlri:       nodeNLRIAny,
    ProtocolId: api.LsProtocolID_LS_PROTOCOL_STATIC,  // PCEP-derived
    Identifier: 0,
}
```

### BGP Path Attributes

The implementation adds proper BGP-LS path attributes:

1. **Origin**: IGP (0)
2. **AS Path**: Empty for iBGP
3. **Local Pref**: 100
4. **BGP-LS Attribute**: Node attributes
   - Name: `PCC-<RouterID>`
   - Local Router ID
   - (Future: SR Capabilities, SRv6 SID)

### API Functions

#### InjectNodeInfo

```go
func InjectNodeInfo(client api.GobgpApiClient, 
                   routerID netip.Addr, 
                   asn uint32, 
                   srv6SID netip.Addr) error
```

Injects a BGP-LS Node NLRI into the BGP-LS RIB.

**Parameters:**
- `routerID`: Router ID of the PCC node
- `asn`: AS Number
- `srv6SID`: SRv6 SID for the node

**Returns:** Error if injection fails

#### DeleteNodeInfo

```go
func DeleteNodeInfo(client api.GobgpApiClient, 
                   routerID netip.Addr, 
                   asn uint32) error
```

Withdraws a BGP-LS Node NLRI from the BGP-LS RIB.

#### InjectLinkInfo (Future)

```go
func InjectLinkInfo(client api.GobgpApiClient, 
                   localRouterID, remoteRouterID netip.Addr, 
                   localASN, remoteASN uint32,
                   metric uint32) error
```

Injects a BGP-LS Link NLRI into the BGP-LS RIB.

## Configuration

### PCE Configuration (pola-mcast.yaml)

```yaml
gobgp:
  grpc-client:
    address: "192.168.122.15"  # BGP-LS RR address
    port: 50051
```

### BGP-LS Route Reflector Configuration

Ensure the BGP-LS Route Reflector (GoBGP) is configured to accept gRPC API connections:

```toml
[global.config]
  as = 65000
  router-id = "192.168.122.15"

[grpc-config]
  address = "0.0.0.0:50051"
```

## Usage Flow

1. **PCC Connects**: PCC (Openpcc) establishes PCEP session with PCE
2. **Capability Exchange**: PCC sends SRv6 Capability TLV with:
   - Router ID
   - SRv6 SID  
   - Role (HEAD/MID/LEAF)
3. **PCE Processing**: PCE extracts node information from PCEP
4. **BGP-LS Injection**: PCE calls `InjectNodeInfo()` via GoBGP gRPC API
5. **Distribution**: BGP-LS RR distributes node information to all BGP-LS clients
6. **Topology Update**: PCE's TED (Traffic Engineering Database) is populated

## Verification

### Check BGP-LS RIB

```bash
# On BGP-LS Route Reflector
gobgp global rib -a ls

# Expected output:
#    Network                Next Hop             AS_PATH              Age        Attrs
# *> [type:node][protocol-id:static][id:0][local-node...] 0.0.0.0                                   00:00:10   [{Origin: i} {LocalPref: 100} {LsAttribute: {Node: ...}}]
```

### Check PCE Logs

```bash
tail -f /path/to/pola-mcast.log | grep "Injected PCC node"

# Expected:
# {"level":"info","ts":1234567890.123,"msg":"Injected PCC node into BGP-LS","peerAddr":"192.168.122.11","routerID":"192.168.122.11","asn":65000,"srv6SID":"fd77::1","role":"HEAD"}
```

### Use Evaluation Tool

```bash
python3 control_plane_evaluation.py --config evaluation_config.json --full
```

The evaluation tool will:
- Check PCC sessions (from PCE logs)
- Query BGP-LS RIB (via gobgp CLI)
- Verify topology nodes are present

## Advantages

### vs. OSPF/ISIS Approach

✅ **No IGP Required**: No need to run OSPF or ISIS on each node
✅ **Centralized Control**: PCE directly controls what appears in BGP-LS
✅ **SRv6-Native**: Information comes directly from PCEP SRv6 Capability
✅ **Simplified Deployment**: Fewer protocols to configure and manage

❌ **Manual Topology**: Links must be manually injected (future work)
❌ **No Auto-Discovery**: Cannot auto-discover new nodes

### Use Cases

- **SRv6 Overlay Networks**: Where underlay IGP is separate
- **SDN Environments**: Centralized control plane
- **Testing/Lab**: Simplified topology setup

## Future Enhancements

1. **Link Injection**: Auto-discover links between PCCs
2. **SRv6 SID Advertisement**: Include SRv6 SID in BGP-LS attributes
3. **Dynamic Updates**: Remove nodes when PCEP session closes
4. **SR Capabilities**: Advertise SR/SRv6 capabilities via BGP-LS

## References

- RFC 7752: BGP Link-State Distribution
- RFC 8402: Segment Routing Architecture
- draft-ietf-spring-srv6-network-programming: SRv6 Network Programming
- GoBGP v3 API Documentation

## Troubleshooting

### Nodes not appearing in BGP-LS RIB

1. Check GoBGP gRPC API is accessible:
   ```bash
   telnet 192.168.122.15 50051
   ```

2. Check PCE logs for injection errors:
   ```bash
   grep "failed to inject" pola-mcast.log
   ```

3. Verify GoBGP accepts static BGP-LS routes

### "validate error, invalid input" from PCE

- Ensure all required fields are set: `pcepSessionAddr`, `srcAddr`, `dstAddr`
- Verify IP addresses are valid

### TED is empty

- BGP-LS injection is working, but PCE TED population may be separate
- Check if PCE is configured to consume BGP-LS updates
