# PCEP Multicast Path Computation Implementation

## 概要

RFC 9524 SRv6 End.ReplicateをベースとしたマルチキャストのためのPCEPパス計算アルゴリズムを実装しました。

## マルチキャストソースの判別

### ソース登録の仕組み

マルチポイントSRv6において、IPマルチキャストを受信してSRv6ヘッダを付与するソースノードを判別するため、以下の仕組みを実装：

1. **MGROUP Objectの拡張**
   - `SourceAddr`フィールドを追加（オプショナル、16バイト）
   - `S-bit`フラグ（0x80）でSourceAddrの有無を示す
   
2. **MCAST_REPORTによるソース登録**
   - ソースノードがPCEに`MCAST_REPORT`を送信
   - MGROUPオブジェクトに`SourceAddr`を含める（S-bit=1）
   - PCEがソース情報を保存し、パス計算に使用
   
3. **パス計算のトリガー**
   - クライアントが`MCAST_JOIN`を送信
   - PCEは登録済みのソースアドレスを使用してSteiner Treeを計算
   - ソース未登録の場合は警告を出力し、パス計算をスキップ

### メッセージシーケンス

```
ソースノード              PCE                クライアントノード
    |                     |                        |
    |-- PCEP Session ---->|<---- PCEP Session ----|
    |                     |                        |
    |-- MCAST_REPORT ---->|                        |
    |   (SourceAddr set)  |                        |
    |                     |<---- MCAST_JOIN -------|
    |                     |  (clientAddr, QoS)     |
    |                     |                        |
    |                     |-- Compute Steiner Tree-|
    |                     |   (source -> clients)  |
    |                     |                        |
    |                     |---- MCAST_UPDATE ----->|
    |                     |   (SID lists, rpaths)  |
```

## 実装したコンポーネント

### 1. トポロジ管理 (`mcast_topology.go`)
- **TopologyGraph**: BGP-LSから学習したネットワークトポロジをグラフ構造で管理
- **NetworkNode**: ノード情報（アドレス、SRv6 SID、レプリケーション機能）
- **NetworkLink**: リンク情報（メトリック、帯域幅、レイテンシ、SRv6 SID）
- **PathConstraints**: QoS制約（帯域幅、レイテンシ、信頼性）

### 2. Dijkstra最短パスアルゴリズム (`mcast_dijkstra.go`)
- **RunDijkstra**: 始点から全ノードへの最短パス計算
- **PriorityQueue**: 優先度キュー（min-heap）による効率的な実装
- **PathConstraints対応**: QoS制約を満たすリンクのみを使用
- **DijkstraResult**: 距離、経路、到達可能性を含む計算結果

### 3. Steiner Treeアルゴリズム (`mcast_steiner.go`)
- **ComputeSteinerTree**: KMBヒューリスティックによるSteiner Tree構築
  1. 全ターミナル間の最短パス計算
  2. ターミナルの完全グラフ構築
  3. Primアルゴリズムによる最小全域木（MST）構築
  4. MSTエッジを実際のパスに置き換え
- **SteinerTree**: マルチキャストツリー構造
- **Replicators**: レプリケーションポイントの自動検出
- **GetPathsFromTree**: ツリーから個別パスを抽出

### 4. パス計算 (`mcast_path.go`)
- **McastPathComputer**: マルチキャストパス計算エンジン
- **ComputePaths**: Steiner Treeを用いた最適パス計算
  - QoS要件の統合（全クライアントの最高要件を使用）
  - SIDリスト生成
  - Adjacency SID + End.Replicate SIDの組み合わせ
- **buildSIDList**: パスからSRv6 SIDリストを構築
  - レプリケーションポイントでEnd.Replicate SIDを挿入
  - 各ホップのAdjacency SIDを含める

### 5. セッション処理更新 (`session.go`)
- **handleMcastJoin**: MCAST_JOIN処理
  - クライアント追加
  - パス計算実行
  - MCAST_UPDATE送信
- **handleMcastLeave**: MCAST_LEAVE処理
  - クライアント削除
  - 残りクライアントのためのパス再計算
  - MCAST_UPDATE送信
- **sendMcastUpdate**: MCAST_UPDATE送信ヘルパー

### 6. サーバー処理更新 (`server.go`)
- **TopologyGraph統合**: サーバーレベルでトポロジ管理
- **updateTopologyFromTED**: BGP-LS TEDからトポロジグラフを更新
  - ノード情報の変換
  - リンク情報の変換
  - SR-MPLS Adj-SIDのSRv6 SIDへのマッピング
- **recomputeAllMcastPaths**: トポロジ変更時の自動パス再計算
  - 全アクティブグループのパス再計算
  - MCAST_UPDATE自動送信

## アルゴリズム詳細

### Steiner Tree (KMB Heuristic)

Steiner Tree問題はNP困難ですが、KMB (Kou, Markowsky, Berman) ヒューリスティックにより近似解を効率的に計算します：

1. **全ターミナル間最短パス計算**
   ```
   For each terminal pair (u, v):
     Run Dijkstra(u) to find shortest path to v
   ```

2. **ターミナル完全グラフ構築**
   ```
   Create graph G' with only terminals as nodes
   Edge weight = shortest path distance in original graph
   ```

3. **MST構築（Primアルゴリズム）**
   ```
   MST = Prim(G')
   ```

4. **実際のパスへの置き換え**
   ```
   For each edge (u, v) in MST:
     Replace with actual shortest path from u to v
   ```

5. **レプリケーションポイント検出**
   ```
   For each node n in tree:
     If n has >1 child: add to replicators
   ```

### QoS制約付きDijkstra

標準のDijkstraアルゴリズムに制約チェックを追加：

```go
For each neighbor v of current node u:
  link := GetLink(u, v)
  if !link.IsUp:
    continue
  if link.AvailableBW < MinBandwidth:
    continue
  if link.Latency > MaxLatency:
    continue
  // 通常のDijkstra処理
```

### SIDリスト生成

```
For each hop (current, next) in path:
  1. Add Adjacency SID for link (current -> next)
  2. If current is replicator:
       Add End.Replicate SID for current
Add final destination SID
```

## 使用例

### パス計算の実行

```go
// トポロジグラフ作成
topology := NewTopologyGraph(logger)

// パス計算エンジン作成
computer := NewMcastPathComputer(topology, logger)

// QoS要件
qosReq := map[string]interface{}{
    "bandwidth_kbps": uint16(10000),  // 10 Mbps
    "latency_ms":     uint32(50),     // 50 ms
    "reliability":    uint8(99),      // 99%
}

// パス計算
rpaths, err := computer.ComputePaths(
    sourceAddr,
    clientAddrs,
    qosReq,
)
```

### トポロジ変更時の自動更新

BGP-LS経由でトポロジが更新されると：

1. `updateTopologyFromTED()` が自動実行
2. 新しいトポロジグラフを構築
3. `recomputeAllMcastPaths()` で全グループのパスを再計算
4. 各PCCにMCAST_UPDATEを自動送信

## パフォーマンス

### 時間計算量

- **Dijkstra**: O((V + E) log V) - Vはノード数、Eはリンク数
- **Steiner Tree (KMB)**: O(T² × (V + E) log V) - Tはターミナル数
  - 実際のマルチキャストではT << Vなので効率的
- **全体**: O(T² × (V + E) log V)

### 空間計算量

- **トポロジグラフ**: O(V + E)
- **Dijkstra**: O(V)
- **Steiner Tree**: O(T × V) - パス保存のため

### 最適化の可能性

1. **インクリメンタル更新**: トポロジ変更時に影響を受けるパスのみ再計算
2. **キャッシング**: 頻繁に使われるパスをキャッシュ
3. **並列処理**: 複数グループのパス計算を並列化
4. **ヒューリスティック改善**: より高度なSteiner Treeアルゴリズム

## 制約事項

1. **SR-MPLSとSRv6のマッピング**: 現在はAdj-SIDをプレースホルダーIPv6アドレスに変換
   - 本番環境では実際のSRv6 Adj-SIDをBGP-LSから取得する必要あり

2. **帯域幅・レイテンシ情報**: BGP-LSから取得できない場合はデフォルト値を使用
   - 実際の運用ではBGP-LS拡張またはGNMI等で動的に取得

3. **レプリケーション機能の検出**: 現在はSRGBの有無で判定
   - SRv6 End.Replicate機能の明示的なシグナリングが理想的

## 今後の拡張

1. **マルチパス**: 冗長性のための複数ツリー
2. **動的QoS調整**: トラフィック状況に応じたパス変更
3. **予測的再計算**: トポロジ変更を予測してプリエンプティブに計算
4. **詳細統計**: パス品質、切り替え頻度、最適性メトリクス
5. **Graceful移行**: パス変更時のヒットレス移行

## テスト

ビルド確認：
```bash
cd pola
go build ./pkg/server/
go build ./...
```

## 参考文献

1. RFC 9524 - SRv6 End.Replicate
2. RFC 5440 - PCEP
3. RFC 8231 - Stateful PCE
4. RFC 7752 - BGP-LS
5. Kou, Markowsky, Berman - "A fast algorithm for Steiner trees" (1981)
