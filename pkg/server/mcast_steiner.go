// Copyright (c) 2025
//
// This software is released under the MIT License.

package server

import (
	"net/netip"

	"go.uber.org/zap"
)

// SteinerTree represents a multicast tree
type SteinerTree struct {
	Root         netip.Addr
	Destinations []netip.Addr
	Edges        map[string][]netip.Addr // parent -> children
	TotalCost    uint64
	Replicators  []netip.Addr // Nodes that perform replication
}

// TreeEdge represents an edge in the Steiner tree
type TreeEdge struct {
	Parent netip.Addr
	Child  netip.Addr
}

// ComputeSteinerTree computes a Steiner tree using KMB heuristic
// KMB (Kou, Markowsky, Berman) is a common heuristic for the Steiner tree problem:
// 1. Compute shortest paths between all terminal pairs
// 2. Construct a complete graph of terminals with shortest path distances
// 3. Find MST of the complete graph
// 4. Replace edges with actual shortest paths
// 5. Remove redundant edges
func ComputeSteinerTree(
	tg *TopologyGraph,
	source netip.Addr,
	destinations []netip.Addr,
	constraints *PathConstraints,
	logger *zap.Logger,
) *SteinerTree {
	terminals := append([]netip.Addr{source}, destinations...)
	
	logger.Debug("Computing Steiner tree",
		zap.String("source", source.String()),
		zap.Int("destinations", len(destinations)))

	// Step 1: Compute shortest paths between all terminal pairs
	terminalPaths := make(map[string]map[string][]netip.Addr)
	terminalDists := make(map[string]map[string]uint64)

	for _, src := range terminals {
		srcKey := src.String()
		terminalPaths[srcKey] = make(map[string][]netip.Addr)
		terminalDists[srcKey] = make(map[string]uint64)

		result := RunDijkstra(tg, src, constraints, logger)

		for _, dst := range terminals {
			dstKey := dst.String()
			if srcKey == dstKey {
				continue
			}

			if result.Reachable[dstKey] {
				terminalPaths[srcKey][dstKey] = result.Path[dstKey]
				terminalDists[srcKey][dstKey] = result.Distance[dstKey]
			}
		}
	}

	// Step 2 & 3: Build MST using Prim's algorithm on terminal graph
	mstEdges := buildMSTForTerminals(terminals, terminalDists, logger)

	// Step 4: Replace MST edges with actual paths
	tree := &SteinerTree{
		Root:         source,
		Destinations: destinations,
		Edges:        make(map[string][]netip.Addr),
		TotalCost:    0,
		Replicators:  make([]netip.Addr, 0),
	}

	usedEdges := make(map[string]bool)
	nodeChildren := make(map[string][]netip.Addr)

	for _, edge := range mstEdges {
		srcKey := edge.Parent.String()
		dstKey := edge.Child.String()

		path := terminalPaths[srcKey][dstKey]
		if len(path) < 2 {
			continue
		}

		// Add each hop in the path
		for i := 0; i < len(path)-1; i++ {
			parent := path[i]
			child := path[i+1]
			parentKey := parent.String()
			childKey := child.String()

			edgeKey := parentKey + "->" + childKey
			if usedEdges[edgeKey] {
				continue
			}
			usedEdges[edgeKey] = true

			// Add to tree
			if _, exists := nodeChildren[parentKey]; !exists {
				nodeChildren[parentKey] = make([]netip.Addr, 0)
			}
			nodeChildren[parentKey] = append(nodeChildren[parentKey], child)

			// Get link cost
			link := tg.GetLink(parent, child)
			if link != nil {
				tree.TotalCost += uint64(link.Metric)
			}
		}
	}

	// Identify replication points (nodes with multiple children)
	for parentKey, children := range nodeChildren {
		if len(children) > 1 {
			if addr, err := netip.ParseAddr(parentKey); err == nil {
				tree.Replicators = append(tree.Replicators, addr)
			}
		}
		tree.Edges[parentKey] = children
	}

	logger.Info("Steiner tree computed",
		zap.String("root", source.String()),
		zap.Int("destinations", len(destinations)),
		zap.Int("replicators", len(tree.Replicators)),
		zap.Uint64("totalCost", tree.TotalCost))

	return tree
}

// buildMSTForTerminals builds MST on the terminal graph using Prim's algorithm
func buildMSTForTerminals(
	terminals []netip.Addr,
	distances map[string]map[string]uint64,
	logger *zap.Logger,
) []TreeEdge {
	if len(terminals) == 0 {
		return nil
	}

	mstEdges := make([]TreeEdge, 0)
	inMST := make(map[string]bool)
	
	// Start from the first terminal (should be source)
	root := terminals[0]
	inMST[root.String()] = true

	for len(inMST) < len(terminals) {
		minDist := uint64(1<<63 - 1)
		var minEdge TreeEdge

		// Find minimum edge connecting MST to a non-MST terminal
		for _, u := range terminals {
			uKey := u.String()
			if !inMST[uKey] {
				continue
			}

			for _, v := range terminals {
				vKey := v.String()
				if inMST[vKey] {
					continue
				}

				if dists, exists := distances[uKey]; exists {
					if dist, exists := dists[vKey]; exists && dist < minDist {
						minDist = dist
						minEdge = TreeEdge{Parent: u, Child: v}
					}
				}
			}
		}

		if minDist == uint64(1<<63-1) {
			logger.Warn("Cannot connect all terminals in MST")
			break
		}

		mstEdges = append(mstEdges, minEdge)
		inMST[minEdge.Child.String()] = true
	}

	logger.Debug("MST built for terminals",
		zap.Int("terminals", len(terminals)),
		zap.Int("edges", len(mstEdges)))

	return mstEdges
}

// GetPathsFromTree extracts individual paths from tree for each destination
func GetPathsFromTree(tree *SteinerTree) map[netip.Addr][]netip.Addr {
	paths := make(map[netip.Addr][]netip.Addr)

	for _, dest := range tree.Destinations {
		path := findPathInTree(tree, tree.Root, dest)
		if len(path) > 0 {
			paths[dest] = path
		}
	}

	return paths
}

// findPathInTree finds the path from source to destination in the tree using DFS
func findPathInTree(tree *SteinerTree, current, target netip.Addr) []netip.Addr {
	if current == target {
		return []netip.Addr{current}
	}

	currentKey := current.String()
	children, exists := tree.Edges[currentKey]
	if !exists {
		return nil
	}

	for _, child := range children {
		path := findPathInTree(tree, child, target)
		if len(path) > 0 {
			return append([]netip.Addr{current}, path...)
		}
	}

	return nil
}
