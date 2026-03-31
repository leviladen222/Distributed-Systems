import time
from ..containers import ClusterConductor
from ..hw4_api import KvsFixture 
from ..testcase import TestCase
from ..util import log
import threading

def test_shard_add_resharding(conductor: ClusterConductor, fx: KvsFixture):
    """Test adding a new shard and verify data resharding."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")

    log("\n> TEST: Shard Addition and Resharding")

    # Start with 2 shards
    initial_view = {
        "Shard1": [nodes[0], nodes[1]],
        "Shard2": [nodes[2], nodes[3]],
    }
    client.broadcast_view(initial_view)
    time.sleep(2)

    # Add initial data
    initial_keys = [f"initial_key_{i:02d}" for i in range(10)]
    for key in initial_keys:
        assert client.put(nodes[0], key, f"value_{key}")["ok"]
    time.sleep(2)

    # Record initial distribution
    shard1_before = client.get_all(nodes[0])["values"]
    shard2_before = client.get_all(nodes[2])["values"]
    log(f"Before resharding - Shard1: {len(shard1_before)}, Shard2: {len(shard2_before)}")

    # Add a third shard
    new_view = {
        "Shard1": [nodes[0], nodes[1]],
        "Shard2": [nodes[2], nodes[3]],
        "Shard3": [nodes[4], nodes[5]],
    }
    client.broadcast_view(new_view)
    time.sleep(5)

    # Verify all data is still accessible
    for key in initial_keys:
        r = client.get(nodes[0], key)
        assert r["ok"], f"GET failed for {key} after resharding"
        assert r["value"] == f"value_{key}", f"Wrong value for {key}"

    # Check new distribution
    shard1_after = client.get_all(nodes[0])["values"]
    shard2_after = client.get_all(nodes[2])["values"]
    shard3_after = client.get_all(nodes[4])["values"]
    log(f"After resharding - Shard1: {len(shard1_after)}, Shard2: {len(shard2_after)}, Shard3: {len(shard3_after)}")

    # Verify no key overlap or loss
    all_after = set(shard1_after.keys()) | set(shard2_after.keys()) | set(shard3_after.keys())
    assert all_after == set(initial_keys), "Some keys were lost or duplicated"

    return True, "OK"


def test_shard_removal_resharding(conductor: ClusterConductor, fx: KvsFixture):
    """Test removing a shard and verify data migration."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")

    log("\n> TEST: Shard Removal and Resharding")

    # Start with 3 shards
    initial_view = {
        "Alpha": [nodes[0], nodes[1]],
        "Beta":  [nodes[2], nodes[3]],
        "Gamma": [nodes[4], nodes[5]],
    }
    client.broadcast_view(initial_view)
    time.sleep(2)

    # Add data across all shards
    test_keys = [f"removal_key_{i:02d}" for i in range(15)]
    for key in test_keys:
        assert client.put(nodes[0], key, f"value_{key}")["ok"]
    time.sleep(2)

    # Record distribution before removal
    alpha_before = client.get_all(nodes[0])["values"]
    beta_before  = client.get_all(nodes[2])["values"]
    gamma_before = client.get_all(nodes[4])["values"]
    log(f"Before removal - Alpha: {len(alpha_before)}, Beta: {len(beta_before)}, Gamma: {len(gamma_before)}")

    # Remove Beta shard
    new_view = {
        "Alpha": [nodes[0], nodes[1]],
        "Gamma": [nodes[4], nodes[5]],
    }
    client.broadcast_view(new_view)
    time.sleep(5)

    # Verify all data is still accessible
    for key in test_keys:
        r = client.get(nodes[0], key)
        if not r["ok"]:
            r = client.get(nodes[4], key)
        assert r["ok"], f"Key {key} inaccessible after removal"

    # Check final distribution
    alpha_after = client.get_all(nodes[0])["values"]
    gamma_after = client.get_all(nodes[4])["values"]
    log(f"After removal - Alpha: {len(alpha_after)}, Gamma: {len(gamma_after)}")

    # Verify no key loss
    all_after = set(alpha_after.keys()) | set(gamma_after.keys())
    assert all_after == set(test_keys), "Keys lost during shard removal"

    return True, "OK"


def test_minimal_data_movement(conductor: ClusterConductor, fx: KvsFixture):
    """Test that resharding moves minimal amount of data."""
    nodes = conductor.spawn_cluster(node_count=8)
    client = fx.create_client(name="client1")

    log("\n> TEST: Minimal Data Movement During Resharding")

    # Start with 2 shards and many keys
    initial_view = {
        "Shard1": [nodes[0], nodes[1]],
        "Shard2": [nodes[2], nodes[3]],
    }
    client.broadcast_view(initial_view)
    time.sleep(2)

    num_keys = 50
    keys = [f"minimal_key_{i:03d}" for i in range(num_keys)]
    for k in keys:
        assert client.put(nodes[0], k, f"value_{k}")["ok"]
    time.sleep(2)

    # Record initial distribution
    s1_init = set(client.get_all(nodes[0])["values"])
    s2_init = set(client.get_all(nodes[2])["values"])
    log(f"Initial: Shard1={len(s1_init)}, Shard2={len(s2_init)}")

    # Add two more shards
    new_view = {
        "Shard1": [nodes[0], nodes[1]],
        "Shard2": [nodes[2], nodes[3]],
        "Shard3": [nodes[4], nodes[5]],
        "Shard4": [nodes[6], nodes[7]],
    }
    client.broadcast_view(new_view)
    time.sleep(5)

    # Final distribution
    s1_fin = set(client.get_all(nodes[0])["values"])
    s2_fin = set(client.get_all(nodes[2])["values"])
    s3_fin = set(client.get_all(nodes[4])["values"])
    s4_fin = set(client.get_all(nodes[6])["values"])
    log(f"Final: {len(s1_fin)}, {len(s2_fin)}, {len(s3_fin)}, {len(s4_fin)}")

    # Compute movement
    moved = (len(s1_init - s1_fin) + len(s2_init - s2_fin))
    pct = moved / num_keys * 100
    log(f"Moved {moved}/{num_keys} keys ({pct:.1f}%)")
    assert pct <= 70, f"Too much movement: {pct:.1f}%"

    # Verify all keys present
    all_fin = s1_fin | s2_fin | s3_fin | s4_fin
    assert all_fin == set(keys), "Keys lost during resharding"

    return True, "OK"


def test_resharding_preserves_causality(conductor: ClusterConductor, fx: KvsFixture):
    """Test that causal relationships are preserved during resharding."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")

    log("\n> TEST: Resharding Preserves Causality")

    # Start with 2 shards
    initial_view = {
        "Left":  [nodes[0], nodes[1]],
        "Right": [nodes[2], nodes[3]],
    }
    client.broadcast_view(initial_view)
    time.sleep(2)

    # Build causal chain
    client.put(nodes[0], "cause1", "initial")
    assert client.get(nodes[1], "cause1")["ok"]
    client.put(nodes[1], "effect1", "on_cause1")
    assert client.get(nodes[0], "effect1")["ok"]
    client.put(nodes[0], "cause2", "second")
    assert client.get(nodes[1], "cause2")["ok"]
    client.put(nodes[1], "effect2", "on_cause2")
    time.sleep(1)

    # Add third shard
    new_view = {
        "Left":   [nodes[0], nodes[1]],
        "Right":  [nodes[2], nodes[3]],
        "Center": [nodes[4], nodes[5]],
    }
    client.broadcast_view(new_view)
    time.sleep(5)

    # Verify causal chain post-reshard
    r1 = client.get(nodes[4], "cause1");  assert r1["ok"] and r1["value"] == "initial"
    r2 = client.get(nodes[5], "effect1"); assert r2["ok"] and r2["value"] == "on_cause1"
    r3 = client.get(nodes[0], "cause2");  assert r3["ok"] and r3["value"] == "second"
    r4 = client.get(nodes[2], "effect2"); assert r4["ok"] and r4["value"] == "on_cause2"

    return True, "OK"

def test_key_assignment_consistency(conductor: ClusterConductor, fx: KvsFixture):
    """Same key always maps to same shard across all nodes."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")
    log("\n> TEST: Key Assignment Consistency")

    # Create 3-shard setup
    view = {
        "ConsistentA": [nodes[0], nodes[1]],
        "ConsistentB": [nodes[2], nodes[3]],
        "ConsistentC": [nodes[4], nodes[5]],
    }
    client.broadcast_view(view)
    time.sleep(2)

    # Test key assignment consistency
    test_keys = [f"consistency_key_{i:03d}" for i in range(30)]

    # Put keys and record which shard each ends up in
    shard_assignments = {}
    for key in test_keys:
        assert client.put(nodes[0], key, f"value_{key}")["ok"]
    time.sleep(2)

    # Check each key's assignment from each shard's perspective
    for key in test_keys:
        found_shards = []
        for idx, shard_name in zip([0, 2, 4], ["ConsistentA", "ConsistentB", "ConsistentC"]):
            result = client.get_all(nodes[idx])
            assert result["ok"]
            if key in result["values"]:
                found_shards.append(shard_name)
        assert len(found_shards) == 1, f"Key {key} found in {found_shards}"
        shard_assignments[key] = found_shards[0]

    # Verify assignment is deterministic by checking from different nodes
    for key in test_keys[:5]:
        for n in nodes:
            r = client.get(n, key)
            assert r["ok"], f"Key {key} not accessible from node {n.index}"

    return True, "OK"


def test_deep_cross_shard_causal_chains(conductor: ClusterConductor, fx: KvsFixture):
    """Long causal chains across multiple shards."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")
    log("\n> TEST: Deep Cross-Shard Causal Chains")

    view = {
        "ChainA": [nodes[0], nodes[1]],
        "ChainB": [nodes[2], nodes[3]],
        "ChainC": [nodes[4], nodes[5]],
    }
    client.broadcast_view(view)
    time.sleep(2)

    # Build a long causal chain: A1→B1→C1→A2→B2→C2→A3
    chain_ops = [
        ("chain_a1", "value_a1", 0),
        ("chain_b1", "value_b1", 2),
        ("chain_c1", "value_c1", 4),
        ("chain_a2", "value_a2", 1),
        ("chain_b2", "value_b2", 3),
        ("chain_c2", "value_c2", 5),
        ("chain_a3", "value_a3", 0),
    ]
    for i, (key, val, idx) in enumerate(chain_ops):
        if i > 0:
            prev = chain_ops[i - 1][0]
            gr = client.get(nodes[idx], prev)
            assert gr["ok"], f"Could not read {prev}"
        pr = client.put(nodes[idx], key, val)
        assert pr["ok"], f"Could not write {key}"
        time.sleep(0.1)

    # Verify visibility
    for key, exp, _ in chain_ops:
        for test_idx in [1, 3, 5]:
            gr = client.get(nodes[test_idx], key)
            assert gr["ok"], f"{key} missing on node {test_idx}"
            assert gr["value"] == exp, f"Wrong value for {key}"

    return True, "OK"


def test_partial_shard_recovery(conductor: ClusterConductor, fx: KvsFixture):
    """Some nodes in a shard recover, others don't."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")
    log("\n> TEST: Partial Shard Recovery")

    view = {
        "RecoverA": [nodes[0], nodes[1]],
        "RecoverB": [nodes[2], nodes[3]],
        "RecoverC": [nodes[4], nodes[5]],
    }
    client.broadcast_view(view)
    time.sleep(2)

    # Add initial data
    initial_keys = [f"recovery_key_{i:02d}" for i in range(12)]
    for key in initial_keys:
        assert client.put(nodes[0], key, f"value_{key}")["ok"]
    time.sleep(2)

    # Fail all nodes in RecoverB
    conductor.simulate_kill_node(nodes[2], conductor.base_net)
    conductor.simulate_kill_node(nodes[3], conductor.base_net)
    time.sleep(1)

    # RecoverB keys should be unavailable
    for key in initial_keys:
        gr = client.get(nodes[0], key)
        if not gr["ok"]:
            assert gr["status_code"] == 503, f"Expected 503 for {key}"

    # Revive one node in RecoverB
    conductor.simulate_revive_node(nodes[2], conductor.base_net)
    time.sleep(2)

    # Some keys must recover
    recovered = sum(1 for key in initial_keys if client.get(nodes[0], key)["ok"])
    assert recovered > 0, "No keys recovered after partial recovery"

    # Revive second node
    conductor.simulate_revive_node(nodes[3], conductor.base_net)
    time.sleep(3)
    for key in initial_keys:
        assert client.get(nodes[0], key)["ok"], f"{key} missing after full recovery"

    return True, "OK"


def test_cross_shard_concurrent_write_conflicts(conductor: ClusterConductor, fx: KvsFixture):
    """Concurrent writes to different shards with causal dependencies."""
    nodes = conductor.spawn_cluster(node_count=4)
    c1 = fx.create_client(name="client1")
    c2 = fx.create_client(name="client2")
    log("\n> TEST: Cross-Shard Concurrent Write Conflicts")

    view = {
        "ConflictA": [nodes[0], nodes[1]],
        "ConflictB": [nodes[2], nodes[3]],
    }
    c1.broadcast_view(view)
    time.sleep(2)

    # Base write
    assert c1.put(nodes[0], "conflict_base", "initial")["ok"]
    time.sleep(1)

    # Both clients read base
    assert c1.get(nodes[0], "conflict_base")["ok"]
    assert c2.get(nodes[0], "conflict_base")["ok"]

    # Concurrent writes
    def w1(): c1.put(nodes[0], "conflict_a", "v1")
    def w2(): c2.put(nodes[2], "conflict_b", "v2")

    t1 = threading.Thread(target=w1)
    t2 = threading.Thread(target=w2)
    t1.start(); t2.start()
    t1.join(); t2.join()
    time.sleep(2)

    ra = c1.get(nodes[2], "conflict_a"); rb = c2.get(nodes[0], "conflict_b")
    assert ra["ok"] and ra["value"] == "v1"
    assert rb["ok"] and rb["value"] == "v2"

    return True, "OK"


def test_shard_failure_during_data_migration(conductor: ClusterConductor, fx: KvsFixture):
    """Shard fails while resharding is in progress."""
    nodes = conductor.spawn_cluster(node_count=8)
    client = fx.create_client(name="client1")
    log("\n> TEST: Shard Failure During Data Migration")

    initial_view = {
        "MigrationA": [nodes[0], nodes[1]],
        "MigrationB": [nodes[2], nodes[3]],
    }
    client.broadcast_view(initial_view)
    time.sleep(2)

    # Insert data
    keys = [f"migration_key_{i:02d}" for i in range(20)]
    for k in keys:
        assert client.put(nodes[0], k, f"value_{k}")["ok"]
    time.sleep(2)

    # Start reshard to 3 shards
    new_view = {
        "MigrationA": [nodes[0], nodes[1]],
        "MigrationB": [nodes[2], nodes[3]],
        "MigrationC": [nodes[4], nodes[5]],
    }
    def apply(): client.broadcast_view(new_view)
    mx = threading.Thread(target=apply)
    mx.start()
    time.sleep(0.5)
    conductor.simulate_kill_node(nodes[2], conductor.base_net)
    mx.join()
    time.sleep(3)

    ok = sum(1 for k in keys if client.get(nodes[0], k)["ok"])
    assert ok >= len(keys) * 0.7, f"Too many lost: {ok}/{len(keys)}"
    return True, "OK"


def test_many_shards_performance(conductor: ClusterConductor, fx: KvsFixture):
    """Performance with many shards (8 shards)."""
    nodes = conductor.spawn_cluster(node_count=8)
    client = fx.create_client(name="client1")
    log("\n> TEST: Many Shards Performance")

    view = {f"Perf{i}": [nodes[i]] for i in range(8)}
    start = time.time()
    client.broadcast_view(view)
    view_time = time.time() - start
    log(f"View setup: {view_time:.2f}s")
    time.sleep(2)

    # Writes
    num = 40
    start = time.time()
    for i in range(num):
        assert client.put(nodes[i % 8], f"perf_{i}", f"v{i}")["ok"]
    wtime = time.time() - start
    tpw = num / wtime
    log(f"W/sec: {tpw:.1f}")
    time.sleep(2)

    # Reads
    start = time.time()
    for i in range(num):
        assert client.get(nodes[(i+4)%8], f"perf_{i}")["ok"]
    rtime = time.time() - start
    tpr = num / rtime
    log(f"R/sec: {tpr:.1f}")

    assert tpw > 2.0 and tpr > 4.0
    return True, "OK"


def test_proxy_request_failures(conductor: ClusterConductor, fx: KvsFixture):
    """Proxy requests fail, system handles gracefully."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")
    log("\n> TEST: Proxy Request Failures")

    view = {
        "ProxyA": [nodes[0], nodes[1]],
        "ProxyB": [nodes[2], nodes[3]],
        "ProxyC": [nodes[4], nodes[5]],
    }
    client.broadcast_view(view)
    time.sleep(2)

    # Insert
    keys = [f"proxy_{i}" for i in range(15)]
    for k in keys:
        assert client.put(nodes[0], k, f"v_{k}")["ok"]
    time.sleep(2)

    pa = set(client.get_all(nodes[0])["values"])
    pb = set(client.get_all(nodes[2])["values"])
    pc = set(client.get_all(nodes[4])["values"])

    conductor.simulate_kill_node(nodes[2], conductor.base_net)
    conductor.simulate_kill_node(nodes[3], conductor.base_net)
    time.sleep(1)

    failed = succ = 0
    for k in keys:
        gr = client.get(nodes[0], k)
        if k in pb:
            assert not gr["ok"] and gr["status_code"] == 503
            failed += 1
        else:
            assert gr["ok"]
            succ += 1
    log(f"Failed={failed}, Succ={succ}")
    assert failed > 0 and succ > 0
    return True, "OK"


def test_large_dataset_resharding(conductor: ClusterConductor, fx: KvsFixture):
    """Performance with larger dataset during resharding."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")
    log("\n> TEST: Large Dataset Resharding")

    v0 = {
        "LargeA": [nodes[0], nodes[1]],
        "LargeB": [nodes[2], nodes[3]],
    }
    client.broadcast_view(v0)
    time.sleep(2)

    # Bulk insert
    num = 80
    batch = 20
    def ins(s):
        for i in range(s, s+batch):
            client.put(nodes[i%4], f"lk_{i}", f"lv_{i}")
    threads = [threading.Thread(target=ins, args=(i,)) for i in range(0, num, batch)]
    for t in threads: t.start()
    for t in threads: t.join()
    time.sleep(3)

    # Reshard to 3 shards
    v1 = {
        "LargeA": [nodes[0], nodes[1]],
        "LargeB": [nodes[2], nodes[3]],
        "LargeC": [nodes[4], nodes[5]],
    }
    start = time.time()
    client.broadcast_view(v1)
    time.sleep(5)
    rt = time.time() - start
    log(f"Reshard time: {rt:.2f}s")

    ok = sum(1 for i in range(num) if client.get(nodes[0], f"lk_{i}")["ok"])
    perc = ok / num * 100
    log(f"Integrity: {perc:.1f}%")
    assert perc >= 95.0 and rt < 30.0
    return True, "OK"

def test_complex_resharding_scenario(conductor: ClusterConductor, fx: KvsFixture):
    """Test complex resharding with multiple view changes."""
    nodes = conductor.spawn_cluster(node_count=8)
    client = fx.create_client(name="client1")
    log("\n> TEST: Complex Resharding Scenario")

    # --- view1: start with 2 shards ---
    view1 = {
        "Shard1": [nodes[0], nodes[1]],
        "Shard2": [nodes[2], nodes[3]]
    }
    client.broadcast_view(view1)
    time.sleep(2)

    # inject 30 keys
    initial_keys = [f"data_{i:03d}" for i in range(30)]
    for k in initial_keys:
        assert client.put(nodes[0], k, f"value_{k}")["ok"]
    time.sleep(2)

    # --- view2: expand to 4 shards ---
    view2 = {
        "Shard1": [nodes[0], nodes[1]],
        "Shard2": [nodes[2], nodes[3]],
        "Shard3": [nodes[4], nodes[5]],
        "Shard4": [nodes[6], nodes[7]]
    }
    log("Expanding to 4 shards…")
    client.broadcast_view(view2)
    time.sleep(5)

    # verify nothing lost
    for k in initial_keys:
        assert client.get(nodes[0], k)["ok"], f"lost during expansion: {k}"

    # --- view3: contract back to 3 shards ---
    view3 = {
        "Shard1": [nodes[0], nodes[1]],
        "Shard2": [nodes[2], nodes[3]],
        "Shard3": [nodes[4], nodes[5]]
    }
    log("Contracting to 3 shards…")
    client.broadcast_view(view3)
    time.sleep(5)

    for k in initial_keys:
        assert client.get(nodes[0], k)["ok"], f"lost during contraction: {k}"

    return True, "OK"


def test_shard_failure_handling(conductor: ClusterConductor, fx: KvsFixture):
    """Test behavior when an entire shard becomes unavailable."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")
    log("\n> TEST: Shard Failure Handling")

    view = {
        "Alpha": [nodes[0], nodes[1]],
        "Beta":  [nodes[2], nodes[3]],
        "Gamma": [nodes[4], nodes[5]]
    }
    client.broadcast_view(view)
    time.sleep(2)

    # put 15 keys
    test_keys = [f"key_{i:02d}" for i in range(15)]
    for k in test_keys:
        assert client.put(nodes[0], k, f"value_{k}")["ok"]
    time.sleep(2)

    # figure out which key lives where
    alpha_keys = set(client.get_all(nodes[0])["values"])
    beta_keys  = set(client.get_all(nodes[2])["values"])
    gamma_keys = set(client.get_all(nodes[4])["values"])
    log(f"Alpha={alpha_keys}, Beta={beta_keys}, Gamma={gamma_keys}")

    # kill Beta
    log("Simulating Beta failure…")
    conductor.simulate_kill_node(nodes[2], conductor.base_net)
    conductor.simulate_kill_node(nodes[3], conductor.base_net)
    time.sleep(2)

    # ensure alpha+gamma ok
    for k in alpha_keys:
        assert client.get(nodes[0], k)["ok"], f"Alpha lost {k}"
    for k in gamma_keys:
        assert client.get(nodes[4], k)["ok"], f"Gamma lost {k}"

    # Beta should now 503
    for k in beta_keys:
        r = client.get(nodes[0], k)
        assert not r["ok"] and r.get("status_code") in (408,503), f"Expected 503 for {k}"

    return True, "OK"


def test_large_scale_sharding(conductor: ClusterConductor, fx: KvsFixture):
    """Test sharding with many keys to verify distribution."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")
    log("\n> TEST: Large Scale Sharding")

    view = {
        "DataShard1": [nodes[0], nodes[1]],
        "DataShard2": [nodes[2], nodes[3]],
        "DataShard3": [nodes[4], nodes[5]]
    }
    client.broadcast_view(view)
    time.sleep(2)

    # put 100 keys
    num_keys = 100
    test_keys = [f"large_key_{i:04d}" for i in range(num_keys)]
    for k in test_keys:
        assert client.put(nodes[0], k, f"val_{k}")["ok"]
    time.sleep(3)

    # peek distribution
    c1 = len(client.get_all(nodes[0])["values"])
    c2 = len(client.get_all(nodes[2])["values"])
    c3 = len(client.get_all(nodes[4])["values"])
    total = c1+c2+c3
    assert total == num_keys, f"total {total} != {num_keys}"
    min_exp, max_exp = num_keys*0.2, num_keys*0.5
    for cnt in (c1,c2,c3):
        assert min_exp <= cnt <= max_exp

    # sample 20 reads via proxy
    missing = []
    for k in test_keys[:20]:
        if not client.get(nodes[1], k)["ok"]:
            missing.append(k)
    assert not missing, f"missing {missing}"

    return True, "OK"


def test_concurrent_resharding_and_operations(conductor: ClusterConductor, fx: KvsFixture):
    """Test operations during resharding process."""
    nodes = conductor.spawn_cluster(node_count=6)
    c1 = fx.create_client(name="client1")
    c2 = fx.create_client(name="client2")
    log("\n> TEST: Concurrent Resharding and Operations")

    # initial 2 shards
    v0 = {"ShardA": [nodes[0],nodes[1]], "ShardB": [nodes[2],nodes[3]]}
    c1.broadcast_view(v0)
    time.sleep(2)

    # put 10
    for i in range(10):
        c1.put(nodes[0], f"ck_{i:02d}", f"iv_{i}")
    time.sleep(1)

    # add ShardC
    v1 = {"ShardA":[nodes[0],nodes[1]],
          "ShardB":[nodes[2],nodes[3]],
          "ShardC":[nodes[4],nodes[5]]}
    c2.broadcast_view(v1)

    # concurrent puts/gets
    successes=0
    for i in range(10,20):
        if c2.put(nodes[1], f"ck_{i:02d}", f"dv_{i}")["ok"]:
            successes+=1
    reads=0
    for i in range(10):
        if c2.get(nodes[2], f"ck_{i:02d}")["ok"]:
            reads+=1
    log(f"puts={successes}, reads={reads}")
    time.sleep(5)

    # final check all 20
    for i in range(20):
        assert c1.get(nodes[0], f"ck_{i:02d}")["ok"], f"lost ck_{i:02d}"

    return True, "OK"


def test_cross_shard_causal_dependencies(conductor: ClusterConductor, fx: KvsFixture):
    """Test complex causal dependencies that span multiple shards."""
    nodes = conductor.spawn_cluster(node_count=4)
    client = fx.create_client(name="client1")
    log("\n> TEST: Cross-Shard Causal Dependencies")

    view = {"Left":[nodes[0],nodes[1]], "Right":[nodes[2],nodes[3]]}
    client.broadcast_view(view)
    time.sleep(2)

    ops = [("s1","v1"),("s2","v2"),("s3","v3"),("s4","v4"),("s5","v5")]
    for i,(k,v) in enumerate(ops):
        assert client.put(nodes[i%4], k, v)["ok"]
        gr = client.get(nodes[(i+1)%4], k)
        assert gr["ok"] and gr["value"]==v
        time.sleep(0.1)

    # verify chain
    for i,(k,exp) in enumerate(ops):
        idx=(len(ops)-1-i)%4
        gr = client.get(nodes[idx], k)
        assert gr["ok"] and gr["value"]==exp

    return True, "OK"

def test_shard_add_resharding(conductor: ClusterConductor, fx: KvsFixture):
    """Test adding a new shard and verify data resharding."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")

    log("\n> TEST: Shard Addition and Resharding")

    # Start with 2 shards (use Node objects, not raw dicts)
    initial_view = {
        "Shard1": [nodes[0], nodes[1]],
        "Shard2": [nodes[2], nodes[3]]
    }
    client.broadcast_view(initial_view)
    time.sleep(2)

    # Add initial data
    initial_keys = [f"initial_key_{i:02d}" for i in range(10)]
    for key in initial_keys:
        assert client.put(nodes[0], key, f"value_{key}")["ok"]

    time.sleep(2)

    # Record initial distribution
    shard1_before = client.get_all(nodes[0])["values"]
    shard2_before = client.get_all(nodes[2])["values"]
    log(f"Before resharding - Shard1: {len(shard1_before)} keys, Shard2: {len(shard2_before)} keys")

    # Add a third shard
    new_view = {
        "Shard1": [nodes[0], nodes[1]],
        "Shard2": [nodes[2], nodes[3]],
        "Shard3": [nodes[4], nodes[5]]
    }
    client.broadcast_view(new_view)
    time.sleep(5)

    # Verify all data is still accessible
    for key in initial_keys:
        resp = client.get(nodes[0], key)
        assert resp["ok"], f"GET failed for {key} after resharding"
        assert resp["value"] == f"value_{key}"

    # Check new distribution
    shard1_after = client.get_all(nodes[0])["values"]
    shard2_after = client.get_all(nodes[2])["values"]
    shard3_after = client.get_all(nodes[4])["values"]
    log(f"After resharding - Shard1={len(shard1_after)}, Shard2={len(shard2_after)}, Shard3={len(shard3_after)}")

    # No overlap and no loss
    all_after = set(shard1_after) | set(shard2_after) | set(shard3_after)
    assert all_after == set(initial_keys)
    assert len(shard1_after) + len(shard2_after) + len(shard3_after) == len(initial_keys)

    return True, "OK"


def test_shard_removal_resharding(conductor: ClusterConductor, fx: KvsFixture):
    """Test removing a shard and verify data migration."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")

    log("\n> TEST: Shard Removal and Resharding")

    # Start with 3 shards
    initial_view = {
        "Alpha": [nodes[0], nodes[1]],
        "Beta":  [nodes[2], nodes[3]],
        "Gamma": [nodes[4], nodes[5]]
    }
    client.broadcast_view(initial_view)
    time.sleep(2)

    # Add data across all shards
    test_keys = [f"removal_key_{i:02d}" for i in range(15)]
    for key in test_keys:
        assert client.put(nodes[0], key, f"value_{key}")["ok"]
    time.sleep(2)

    # Record before-state
    alpha_before = set(client.get_all(nodes[0])["values"])
    beta_before  = set(client.get_all(nodes[2])["values"])
    gamma_before = set(client.get_all(nodes[4])["values"])
    log(f"Before removal - Alpha={len(alpha_before)}, Beta={len(beta_before)}, Gamma={len(gamma_before)}")

    # Remove Beta
    new_view = {
        "Alpha": [nodes[0], nodes[1]],
        "Gamma": [nodes[4], nodes[5]]
    }
    client.broadcast_view(new_view)
    time.sleep(5)

    # Validate accessibility
    for key in test_keys:
        ok = client.get(nodes[0], key)["ok"] or client.get(nodes[4], key)["ok"]
        assert ok, f"{key} inaccessible after removal"

    # Final distribution
    alpha_after = set(client.get_all(nodes[0])["values"])
    gamma_after = set(client.get_all(nodes[4])["values"])
    log(f"After removal - Alpha={len(alpha_after)}, Gamma={len(gamma_after)}")

    # No loss
    assert alpha_after | gamma_after == set(test_keys)

    return True, "OK"

def test_shard_add_resharding(conductor: ClusterConductor, fx: KvsFixture):
    """Test adding a new shard and verify data resharding."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")

    log("\n> TEST: Shard Addition and Resharding")

    # Start with 2 shards (use Node objects, not raw dicts)
    initial_view = {
        "Shard1": [nodes[0], nodes[1]],
        "Shard2": [nodes[2], nodes[3]]
    }
    client.broadcast_view(initial_view)
    time.sleep(2)

    # Add initial data
    initial_keys = [f"initial_key_{i:02d}" for i in range(10)]
    for key in initial_keys:
        assert client.put(nodes[0], key, f"value_{key}")["ok"]

    time.sleep(2)

    # Record initial distribution
    shard1_before = client.get_all(nodes[0])["values"]
    shard2_before = client.get_all(nodes[2])["values"]
    log(f"Before resharding - Shard1: {len(shard1_before)} keys, Shard2: {len(shard2_before)} keys")

    # Add a third shard
    new_view = {
        "Shard1": [nodes[0], nodes[1]],
        "Shard2": [nodes[2], nodes[3]],
        "Shard3": [nodes[4], nodes[5]]
    }
    client.broadcast_view(new_view)
    time.sleep(5)

    # Verify all data is still accessible
    for key in initial_keys:
        resp = client.get(nodes[0], key)
        assert resp["ok"], f"GET failed for {key} after resharding"
        assert resp["value"] == f"value_{key}"

    # Check new distribution
    shard1_after = client.get_all(nodes[0])["values"]
    shard2_after = client.get_all(nodes[2])["values"]
    shard3_after = client.get_all(nodes[4])["values"]
    log(f"After resharding - Shard1={len(shard1_after)}, Shard2={len(shard2_after)}, Shard3={len(shard3_after)}")

    # No overlap and no loss
    all_after = set(shard1_after) | set(shard2_after) | set(shard3_after)
    assert all_after == set(initial_keys)
    assert len(shard1_after) + len(shard2_after) + len(shard3_after) == len(initial_keys)

    return True, "OK"


def test_shard_removal_resharding(conductor: ClusterConductor, fx: KvsFixture):
    """Test removing a shard and verify data migration."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")

    log("\n> TEST: Shard Removal and Resharding")

    # Start with 3 shards
    initial_view = {
        "Alpha": [nodes[0], nodes[1]],
        "Beta":  [nodes[2], nodes[3]],
        "Gamma": [nodes[4], nodes[5]]
    }
    client.broadcast_view(initial_view)
    time.sleep(2)

    # Add data across all shards
    test_keys = [f"removal_key_{i:02d}" for i in range(15)]
    for key in test_keys:
        assert client.put(nodes[0], key, f"value_{key}")["ok"]
    time.sleep(2)

    # Record before-state
    alpha_before = set(client.get_all(nodes[0])["values"])
    beta_before  = set(client.get_all(nodes[2])["values"])
    gamma_before = set(client.get_all(nodes[4])["values"])
    log(f"Before removal - Alpha={len(alpha_before)}, Beta={len(beta_before)}, Gamma={len(gamma_before)}")

    # Remove Beta
    new_view = {
        "Alpha": [nodes[0], nodes[1]],
        "Gamma": [nodes[4], nodes[5]]
    }
    client.broadcast_view(new_view)
    time.sleep(5)

    # Validate accessibility
    for key in test_keys:
        ok = client.get(nodes[0], key)["ok"] or client.get(nodes[4], key)["ok"]
        assert ok, f"{key} inaccessible after removal"

    # Final distribution
    alpha_after = set(client.get_all(nodes[0])["values"])
    gamma_after = set(client.get_all(nodes[4])["values"])
    log(f"After removal - Alpha={len(alpha_after)}, Gamma={len(gamma_after)}")

    # No loss
    assert alpha_after | gamma_after == set(test_keys)

    return True, "OK"


SHARD_TESTS = [
    TestCase("shard_add_resharding", test_shard_add_resharding),
    TestCase("shard_removal_resharding", test_shard_removal_resharding),
    TestCase("minimal_data_movement", test_minimal_data_movement),
    TestCase("resharding_preserves_causality", test_resharding_preserves_causality),  
    TestCase("key_assignment_consistency", test_key_assignment_consistency),
    TestCase("deep_cross_shard_causal_chains", test_deep_cross_shard_causal_chains),
    TestCase("partial_shard_recovery", test_partial_shard_recovery),
    TestCase("cross_shard_concurrent_write_conflicts", test_cross_shard_concurrent_write_conflicts),
    TestCase("shard_failure_during_data_migration", test_shard_failure_during_data_migration),
    TestCase("many_shards_performance", test_many_shards_performance),
    TestCase("proxy_request_failures", test_proxy_request_failures),
    TestCase("large_dataset_resharding", test_large_dataset_resharding), 
    TestCase("complex_resharding_scenario", test_complex_resharding_scenario),
    TestCase("shard_failure_handling", test_shard_failure_handling),
    TestCase("large_scale_sharding", test_large_scale_sharding),
    TestCase("concurrent_resharding_and_operations", test_concurrent_resharding_and_operations),
    TestCase("cross_shard_causal_dependencies", test_cross_shard_causal_dependencies), 
    
]
