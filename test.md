# High Availability and Sharding Strategy Report
## ATS Task Scheduler - Railway Signaling Data Processing System

**Date:** October 14, 2025  
**System:** ClickHouse Cluster for 41.9M+ Record Processing  
**Infrastructure:** 3-Host High Availability Setup  
**Current Performance:** 85 seconds for 41.9M records with chunked processing  

---

## Executive Summary

This document outlines a comprehensive high availability and sharding strategy for the ATS Task Scheduler system processing railway signaling data. The proposed architecture leverages a 3-node ClickHouse cluster with intelligent data distribution, automatic failover, and optimized performance for the existing chunked processing pipeline.

---

## Current System Analysis

### Existing Performance Baseline
- **Dataset Size:** 41.9M records (ARS: 10M, ATR: 11.9M, LIDI: 20M)
- **Processing Time:** 85 seconds end-to-end
- **Memory Usage:** <13.8GB (chunked approach)
- **Throughput:** ~492,000 records/second average
- **Critical Operations:** Union creation (9.18s), Islands & Gaps (13.83s), Circuit mapping (39.91s)

### Current Architecture Limitations
- **Single Point of Failure:** One ClickHouse instance
- **No Load Distribution:** All processing on single node
- **Limited Scalability:** Cannot leverage multiple hosts
- **No Fault Tolerance:** System failure stops all processing

---

## Proposed High Availability Architecture

### 3-Node ClickHouse Cluster Configuration

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│     HOST-1      │    │     HOST-2      │    │     HOST-3      │
│   Primary Node  │    │  Secondary Node │    │  Tertiary Node  │
├─────────────────┤    ├─────────────────┤    ├─────────────────┤
│ ClickHouse      │    │ ClickHouse      │    │ ClickHouse      │
│ ZooKeeper       │    │ ZooKeeper       │    │ ZooKeeper       │
│ Python App      │    │ Python App      │    │ Python App      │
│ Load Balancer   │    │ Monitoring      │    │ Backup Services │
└─────────────────┘    └─────────────────┘    └─────────────────┘
         │                       │                       │
         └───────────────────────┼───────────────────────┘
                                 │
                    ┌─────────────────────┐
                    │  Shared Network     │
                    │  Storage (Optional) │
                    └─────────────────────┘
```

### Host Role Distribution

| Host | Primary Role | Secondary Role | Services |
|------|-------------|----------------|----------|
| **HOST-1** | Primary Processing | Load Balancer | ClickHouse, ZooKeeper, HAProxy, Python App |
| **HOST-2** | Secondary Processing | Monitoring | ClickHouse, ZooKeeper, Grafana, Python App |
| **HOST-3** | Backup Processing | Storage Management | ClickHouse, ZooKeeper, NFS/Backup, Python App |

---

## Data Sharding Strategy

### Sharding Approach: Time-Based + Data Source Hybrid

#### 1. Raw Data Sharding (Source Tables)

**ARS Data Sharding:**
```sql
-- Shard by hour of day for balanced distribution
CREATE TABLE ars_dummy_local ON CLUSTER cluster_3nodes
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/ars_dummy', '{replica}')
ORDER BY (Datetime, `Unique train ID`)
PARTITION BY toYYYYMM(toDate(Datetime));

CREATE TABLE ars_dummy AS ars_dummy_local
ENGINE = Distributed(cluster_3nodes, default, ars_dummy_local, cityHash64(`Unique train ID`));
```

**ATR Data Sharding:**
```sql
-- Shard by TrainElementID for co-location with ARS
CREATE TABLE atr_dummy_local ON CLUSTER cluster_3nodes  
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/atr_dummy', '{replica}')
ORDER BY (Datetime, UniqueTrainID)
PARTITION BY toYYYYMM(toDate(Datetime));

CREATE TABLE atr_dummy AS atr_dummy_local
ENGINE = Distributed(cluster_3nodes, default, atr_dummy_local, cityHash64(UniqueTrainID));
```

**LIDI Data Sharding:**
```sql
-- Shard by time window for parallel processing
CREATE TABLE lidi_dummy_local ON CLUSTER cluster_3nodes
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/lidi_dummy', '{replica}')
ORDER BY (parseDateTimeBestEffort(datetime), TrainNumber)
PARTITION BY toYYYYMM(toDate(parseDateTimeBestEffort(datetime)));

CREATE TABLE lidi_dummy AS lidi_dummy_local
ENGINE = Distributed(cluster_3nodes, default, lidi_dummy_local, cityHash64(TrainNumber));
```

#### 2. Intermediate Tables Sharding

**Fresh Union Table:**
```sql
-- Distributed processing with TrainKey-based sharding
CREATE TABLE ats_all_fresh_dummy_local ON CLUSTER cluster_3nodes
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/ats_all_fresh_dummy', '{replica}')
ORDER BY (Datetime, TrainKey)
PARTITION BY toYYYYMM(Date);

CREATE TABLE ats_all_fresh_dummy AS ats_all_fresh_dummy_local
ENGINE = Distributed(cluster_3nodes, default, ats_all_fresh_dummy_local, TrainKey % 3);
```

**Chunked Processing Table:**
```sql
-- Islands & Gaps results with same sharding key
CREATE TABLE ats_all_chunked_dummy_local ON CLUSTER cluster_3nodes
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/ats_all_chunked_dummy', '{replica}')
ORDER BY (Datetime, TrainKey)
PARTITION BY toYYYYMM(Date);

CREATE TABLE ats_all_chunked_dummy AS ats_all_chunked_dummy_local  
ENGINE = Distributed(cluster_3nodes, default, ats_all_chunked_dummy_local, TrainKey % 3);
```

#### 3. Reference Data (Replicated on All Nodes)

**Circuit Mapping Tables:**
```sql
-- Fully replicated for fast lookups
CREATE TABLE circuit_mapping_local ON CLUSTER cluster_3nodes
ENGINE = ReplicatedReplacingMergeTree('/clickhouse/tables/circuit_mapping', '{replica}')
ORDER BY track_circuit_name;
```

### Sharding Distribution Logic

| Shard | Host | Data Distribution | Expected Load |
|-------|------|------------------|---------------|
| **Shard 1** | HOST-1 | TrainKey % 3 = 0 | ~33% of trains |
| **Shard 2** | HOST-2 | TrainKey % 3 = 1 | ~33% of trains |
| **Shard 3** | HOST-3 | TrainKey % 3 = 2 | ~34% of trains |

---

## Chunked Processing Adaptation

### Modified Chunked Algorithm for Distributed Processing

#### 1. Distributed Union Creation
```python
def create_distributed_fresh_union(self, chunk_hours=2):
    """Create union across distributed cluster"""
    
    # Process each time chunk across all shards simultaneously
    for i in range(num_chunks):
        chunk_query = f"""
        INSERT INTO ats_all_fresh_dummy
        SELECT * FROM (
            -- ARS-ATR from all shards
            SELECT * FROM ars_atr_fresh_dummy 
            WHERE Datetime >= '{min_time}' + INTERVAL {start_offset} HOUR 
              AND Datetime < '{min_time}' + INTERVAL {end_offset} HOUR
            UNION ALL
            -- LIDI from all shards  
            SELECT * FROM lidi_processed_fresh_dummy
            WHERE Datetime >= '{min_time}' + INTERVAL {start_offset} HOUR 
              AND Datetime < '{min_time}' + INTERVAL {end_offset} HOUR
        ) SETTINGS distributed_group_by_no_merge=1
        """
        
        # Execute on cluster coordinator
        self.client.command(chunk_query)
```

#### 2. Parallel Islands & Gaps Processing
```python
def process_distributed_islands_gaps(self, chunk_hours=5):
    """Process I&G across shards in parallel"""
    
    for i in range(num_chunks):
        # Each shard processes its portion independently
        chunk_query = f"""
        INSERT INTO ats_all_chunked_dummy
        SELECT * FROM (
            WITH merged_data AS (
                SELECT * FROM ats_all_fresh_dummy_local  -- Local shard only
                WHERE Datetime >= '{min_time}' + INTERVAL {start_offset} HOUR 
                  AND Datetime < '{min_time}' + INTERVAL {end_offset} HOUR
                ORDER BY Datetime, TrainKey
            ),
            -- Standard Islands & Gaps logic per shard
            forward_filled AS (...)
            SELECT * FROM forward_filled
        ) SETTINGS prefer_localhost_replica=1
        """
        
        # Execute on each shard in parallel
        self.execute_on_all_shards(chunk_query)
```

---

## Performance Optimization Strategy

### Query Distribution Patterns

| Operation Type | Distribution Strategy | Expected Speedup |
|----------------|----------------------|------------------|
| **Raw Data Ingestion** | Parallel across all 3 nodes | 3x throughput |
| **Union Creation** | Time-based chunks distributed | 2-3x faster |
| **Islands & Gaps** | Shard-local processing | 2.5x faster |
| **Circuit Mapping** | Replicated lookups | No degradation |
| **CSV Export** | Parallel then merge | 2x faster |

### Projected Performance Improvements

| Metric | Current (Single Node) | Projected (3-Node Cluster) | Improvement |
|--------|----------------------|---------------------------|-------------|
| **Total Processing Time** | 85 seconds | 30-40 seconds | 2-3x faster |
| **Union Creation** | 9.18 seconds | 3-4 seconds | 2.5x faster |
| **Islands & Gaps** | 13.83 seconds | 5-6 seconds | 2.5x faster |
| **Circuit Mapping** | 39.91 seconds | 15-20 seconds | 2x faster |
| **Throughput** | 492K records/sec | 1.2-1.5M records/sec | 2.5-3x |
| **Concurrent Datasets** | 1 | 3 | 3x capacity |

---

## High Availability Implementation

### 1. ZooKeeper Cluster Configuration

```xml
<!-- zoo.cfg on all 3 hosts -->
tickTime=2000
dataDir=/var/lib/zookeeper
clientPort=2181
initLimit=5
syncLimit=2
server.1=host-1:2888:3888
server.2=host-2:2888:3888  
server.3=host-3:2888:3888
```

### 2. ClickHouse Cluster Configuration

```xml
<!-- config.xml on all hosts -->
<clickhouse>
    <remote_servers>
        <cluster_3nodes>
            <shard>
                <replica>
                    <host>host-1</host>
                    <port>9000</port>
                </replica>
                <replica>
                    <host>host-2</host>
                    <port>9000</port>
                </replica>
            </shard>
            <shard>
                <replica>
                    <host>host-2</host>
                    <port>9000</port>
                </replica>
                <replica>
                    <host>host-3</host>
                    <port>9000</port>
                </replica>
            </shard>
            <shard>
                <replica>
                    <host>host-3</host>
                    <port>9000</port>
                </replica>
                <replica>
                    <host>host-1</host>
                    <port>9000</port>
                </replica>
            </shard>
        </cluster_3nodes>
    </remote_servers>
    
    <zookeeper>
        <node index="1">
            <host>host-1</host>
            <port>2181</port>
        </node>
        <node index="2">
            <host>host-2</host>
            <port>2181</port>
        </node>
        <node index="3">
            <host>host-3</host>
            <port>2181</port>
        </node>
    </zookeeper>
</clickhouse>
```

### 3. Application-Level Failover

```python
class HAClickHouseProcessor:
    def __init__(self):
        # Multiple connection endpoints
        self.hosts = [
            {'host': 'host-1', 'port': 8123},
            {'host': 'host-2', 'port': 8123}, 
            {'host': 'host-3', 'port': 8123}
        ]
        self.current_client = None
        self.connect_with_failover()
    
    def connect_with_failover(self):
        """Try hosts in order until connection succeeds"""
        for host_config in self.hosts:
            try:
                self.current_client = get_client(**host_config)
                logger.info(f"Connected to {host_config['host']}")
                return True
            except Exception as e:
                logger.warning(f"Failed to connect to {host_config['host']}: {e}")
        
        raise Exception("All ClickHouse nodes unavailable")
    
    def execute_with_retry(self, query, max_retries=3):
        """Execute query with automatic failover"""
        for attempt in range(max_retries):
            try:
                return self.current_client.command(query)
            except Exception as e:
                logger.warning(f"Query failed on attempt {attempt + 1}: {e}")
                if attempt < max_retries - 1:
                    self.connect_with_failover()
        
        raise Exception(f"Query failed after {max_retries} attempts")
```

---

## Failure Scenarios and Recovery

### Scenario 1: Single Host Failure

**Impact:**
- 33% of data temporarily unavailable
- Processing continues on remaining 2 hosts
- Automatic query rerouting

**Recovery:**
- Automatic replica promotion
- Data resynchronization on host restoration
- No data loss (replicated storage)

**Recovery Time:** 30-60 seconds

### Scenario 2: Two Host Failure (Worst Case)

**Impact:**  
- 66% capacity lost
- ZooKeeper quorum lost (requires intervention)
- Read-only mode on remaining host

**Recovery:**
- Manual ZooKeeper quorum restoration
- Data recovery from surviving replicas  
- Gradual service restoration

**Recovery Time:** 5-15 minutes

### Scenario 3: Network Partition

**Impact:**
- Split-brain prevention via ZooKeeper
- Majority partition continues operation
- Minority partition becomes read-only

**Recovery:**
- Automatic when network heals
- Data synchronization resumes
- No manual intervention required

**Recovery Time:** Automatic (network dependent)

---

## Load Balancing Strategy

### 1. HAProxy Configuration

```
# /etc/haproxy/haproxy.cfg
global
    daemon
    
defaults
    mode tcp
    timeout connect 5000ms
    timeout client 50000ms
    timeout server 50000ms

frontend clickhouse_frontend
    bind *:9000
    default_backend clickhouse_backend

backend clickhouse_backend
    balance roundrobin
    option tcp-check
    tcp-check send "SELECT 1\n"
    tcp-check expect string "1"
    
    server host1 host-1:9000 check
    server host2 host-2:9000 check  
    server host3 host-3:9000 check
```

### 2. Application Load Distribution

```python
class LoadBalancedProcessor:
    def distribute_chunks(self, chunk_list):
        """Distribute chunks across available hosts"""
        available_hosts = self.get_healthy_hosts()
        
        # Round-robin distribution
        for i, chunk in enumerate(chunk_list):
            host_index = i % len(available_hosts)
            self.assign_chunk_to_host(chunk, available_hosts[host_index])
    
    def parallel_chunk_processing(self, chunks):
        """Process multiple chunks simultaneously"""
        with ThreadPoolExecutor(max_workers=3) as executor:
            futures = []
            
            for chunk in chunks:
                future = executor.submit(self.process_chunk, chunk)
                futures.append(future)
            
            # Wait for all chunks to complete
            results = [future.result() for future in futures]
            return results
```

---

## Monitoring and Alerting

### Key Metrics to Monitor

| Category | Metric | Warning Threshold | Critical Threshold |
|----------|--------|------------------|-------------------|
| **System Health** | Node Availability | 1 node down | 2 nodes down |
| **Performance** | Query Response Time | >5 seconds | >10 seconds |
| **Data Processing** | Chunk Processing Rate | <50% normal | <25% normal |
| **Storage** | Disk Usage | >80% | >90% |
| **Memory** | RAM Usage | >12GB | >13.5GB |
| **Network** | Replication Lag | >10 seconds | >30 seconds |

### Grafana Dashboard Components

1. **Cluster Health Overview**
2. **Query Performance Trends** 
3. **Data Processing Rates**
4. **Resource Utilization**
5. **Replication Status**
6. **Error Rate Tracking**

---

## Implementation Roadmap

### Phase 1: Infrastructure Setup (Week 1-2)
- [ ] Provision 3 hosts with ClickHouse
- [ ] Configure ZooKeeper cluster
- [ ] Set up basic networking and security
- [ ] Install monitoring stack

### Phase 2: Basic Clustering (Week 3-4)
- [ ] Configure ClickHouse cluster
- [ ] Create replicated table structures
- [ ] Test basic replication
- [ ] Validate failover scenarios

### Phase 3: Data Migration (Week 5-6)
- [ ] Migrate existing data to sharded tables
- [ ] Validate data integrity
- [ ] Performance testing with current workload
- [ ] Parallel processing validation

### Phase 4: Application Adaptation (Week 7-8)
- [ ] Modify Python applications for clustering
- [ ] Implement failover logic
- [ ] Update chunked processing for distribution
- [ ] End-to-end testing

### Phase 5: Production Deployment (Week 9-10)
- [ ] Blue-green deployment strategy
- [ ] Production data migration
- [ ] Performance monitoring
- [ ] Documentation and training

---

## Cost-Benefit Analysis

### Infrastructure Costs
- **Additional Hardware:** 2 additional servers (~$10,000)
- **Network Infrastructure:** High-speed interconnects (~$2,000)
- **Storage:** Shared storage solution (~$5,000)
- **Software Licensing:** Open source (ClickHouse/ZooKeeper) - $0
- **Implementation Time:** 10 weeks development effort

### Benefits
- **Availability:** 99.9% uptime vs 95% single node
- **Performance:** 2-3x processing speed improvement  
- **Scalability:** Handle 100M+ records with same approach
- **Risk Reduction:** No single point of failure
- **Future Growth:** Architecture supports 10x data growth

### ROI Calculation
- **Downtime Prevention:** ~$50,000/year (estimated business impact)
- **Performance Improvement:** ~30 hours/month saved processing time
- **Scalability Value:** Supports 5-year business growth without rearchitecture

**Payback Period:** 6-8 months

---

## Security Considerations

### Network Security
- **Inter-node Communication:** TLS encryption for ClickHouse
- **ZooKeeper Security:** SASL authentication
- **Firewall Rules:** Restrict ports to cluster communication only
- **VPN/Private Network:** Isolated network for cluster traffic

### Access Control  
- **Role-Based Access:** Separate credentials for applications vs admin
- **Query Restrictions:** Limit resource-intensive operations
- **Audit Logging:** Track all data access and modifications
- **Backup Encryption:** Encrypted backups with key rotation

### Data Protection
- **Encryption at Rest:** File system level encryption
- **Replication Security:** Secure channels for data sync
- **Network Isolation:** Separate data and management networks
- **Access Logging:** Comprehensive audit trails

---

## Testing Strategy

### Performance Testing Scenarios

1. **Baseline Comparison**
   - Single node vs cluster performance
   - 41.9M record processing comparison
   - Chunked processing validation

2. **Failure Testing** 
   - Single host failure simulation
   - Network partition scenarios
   - ZooKeeper quorum loss recovery

3. **Load Testing**
   - Concurrent processing scenarios
   - Peak load simulation (multiple datasets)
   - Resource exhaustion testing

4. **Data Integrity Testing**
   - Cross-shard data validation
   - Replication consistency checks
   - Islands & Gaps algorithm verification

### Test Environment Setup
- **Staging Cluster:** 3-node replica of production
- **Test Data:** Full 41.9M record dummy dataset
- **Automation:** Scripted test scenarios
- **Monitoring:** Performance metrics collection

---

## Conclusion

The proposed 3-node ClickHouse cluster with intelligent sharding provides a robust, scalable, and high-availability solution for railway signaling data processing. Key advantages include:

1. **Fault Tolerance:** Survives single host failures with automatic recovery
2. **Performance:** 2-3x processing speed improvement through parallel execution
3. **Scalability:** Handles current 41.9M records and scales to 100M+ without rearchitecture  
4. **Maintainability:** Leverages existing chunked processing logic with minimal changes
5. **Cost Effectiveness:** Reasonable infrastructure investment with strong ROI

The chunked processing strategy that successfully resolved the 13.8GB memory limitation translates perfectly to distributed processing, where each chunk can be processed in parallel across the cluster while maintaining the same memory efficiency benefits.

**Recommendation:** Proceed with Phase 1 implementation to begin realizing availability and performance benefits while maintaining full compatibility with the existing successful processing pipeline.
