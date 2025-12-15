// Copyright (c) 2025
//
// This software is released under the MIT License.

package server

import (
	"container/heap"
	"math"
	"net/netip"

	"go.uber.org/zap"
)

// DijkstraResult represents the result of Dijkstra's algorithm
type DijkstraResult struct {
	Distance  map[string]uint64         // Distance from source to each node
	Previous  map[string]netip.Addr     // Previous node in shortest path
	Path      map[string][]netip.Addr   // Complete path from source to each node
	Reachable map[string]bool           // Whether each node is reachable
}

// PriorityQueueItem represents an item in the priority queue
type PriorityQueueItem struct {
	Addr     netip.Addr
	Distance uint64
	Index    int
}

// PriorityQueue implements a min-heap for Dijkstra's algorithm
type PriorityQueue []*PriorityQueueItem

func (pq PriorityQueue) Len() int { return len(pq) }

func (pq PriorityQueue) Less(i, j int) bool {
	return pq[i].Distance < pq[j].Distance
}

func (pq PriorityQueue) Swap(i, j int) {
	pq[i], pq[j] = pq[j], pq[i]
	pq[i].Index = i
	pq[j].Index = j
}

func (pq *PriorityQueue) Push(x interface{}) {
	n := len(*pq)
	item := x.(*PriorityQueueItem)
	item.Index = n
	*pq = append(*pq, item)
}

func (pq *PriorityQueue) Pop() interface{} {
	old := *pq
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	item.Index = -1
	*pq = old[0 : n-1]
	return item
}

// RunDijkstra computes shortest paths from source to all nodes
func RunDijkstra(
	tg *TopologyGraph,
	source netip.Addr,
	constraints *PathConstraints,
	logger *zap.Logger,
) *DijkstraResult {
	tg.mu.RLock()
	defer tg.mu.RUnlock()

	result := &DijkstraResult{
		Distance:  make(map[string]uint64),
		Previous:  make(map[string]netip.Addr),
		Path:      make(map[string][]netip.Addr),
		Reachable: make(map[string]bool),
	}

	// Initialize distances
	for addrStr := range tg.Nodes {
		result.Distance[addrStr] = math.MaxUint64
		result.Reachable[addrStr] = false
	}

	sourceKey := source.String()
	result.Distance[sourceKey] = 0
	result.Reachable[sourceKey] = true

	// Priority queue
	pq := &PriorityQueue{}
	heap.Init(pq)
	heap.Push(pq, &PriorityQueueItem{
		Addr:     source,
		Distance: 0,
	})

	visited := make(map[string]bool)

	for pq.Len() > 0 {
		item := heap.Pop(pq).(*PriorityQueueItem)
		currentAddr := item.Addr
		currentKey := currentAddr.String()

		if visited[currentKey] {
			continue
		}
		visited[currentKey] = true

		// Get neighbors
		if links, exists := tg.Links[currentKey]; exists {
			for dstKey, link := range links {
				if !link.IsUp {
					continue
				}

				// Check QoS constraints
				if constraints != nil && !constraints.ValidateLink(link) {
					logger.Debug("Link does not satisfy constraints",
						zap.String("source", currentKey),
						zap.String("destination", dstKey))
					continue
				}

				// Calculate new distance
				newDist := result.Distance[currentKey] + uint64(link.Metric)

				if newDist < result.Distance[dstKey] {
					result.Distance[dstKey] = newDist
					result.Previous[dstKey] = currentAddr
					result.Reachable[dstKey] = true

					destAddr, err := netip.ParseAddr(dstKey)
					if err != nil {
						logger.Error("Failed to parse destination address",
							zap.String("addr", dstKey),
							zap.Error(err))
						continue
					}

					heap.Push(pq, &PriorityQueueItem{
						Addr:     destAddr,
						Distance: newDist,
					})
				}
			}
		}
	}

	// Reconstruct paths
	for destKey := range result.Reachable {
		if !result.Reachable[destKey] || destKey == sourceKey {
			continue
		}

		path := make([]netip.Addr, 0)
		current := destKey

		for current != sourceKey {
			addr, err := netip.ParseAddr(current)
			if err != nil {
				break
			}
			path = append([]netip.Addr{addr}, path...)
			
			prev, exists := result.Previous[current]
			if !exists {
				break
			}
			current = prev.String()
		}

		// Add source to the beginning
		path = append([]netip.Addr{source}, path...)
		result.Path[destKey] = path
	}

	logger.Debug("Dijkstra completed",
		zap.String("source", sourceKey),
		zap.Int("reachable_nodes", len(result.Reachable)))

	return result
}

// ComputeShortestPath computes the shortest path between source and destination
func ComputeShortestPath(
	tg *TopologyGraph,
	source, dest netip.Addr,
	constraints *PathConstraints,
	logger *zap.Logger,
) ([]netip.Addr, uint64) {
	result := RunDijkstra(tg, source, constraints, logger)

	destKey := dest.String()
	if !result.Reachable[destKey] {
		logger.Warn("Destination not reachable",
			zap.String("source", source.String()),
			zap.String("destination", destKey))
		return nil, 0
	}

	return result.Path[destKey], result.Distance[destKey]
}
