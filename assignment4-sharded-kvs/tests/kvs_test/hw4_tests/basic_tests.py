import time
from ..containers import ClusterConductor
from ..hw4_api import KvsFixture 
from ..testcase import TestCase
from ..util import log

def set_view(conductor: ClusterConductor, fx: KvsFixture):
    """Test basic put and get operations with causal metadata."""
    nodes = conductor.spawn_cluster(node_count=6)
    client = fx.create_client(name="client1")
    shards = {
    "A": [nodes[0], nodes[1]],
    "B": [nodes[2], nodes[3]],
    "C": [nodes[4], nodes[5]]
    }
    results = client.broadcast_view(shards) 
    assert results, "Broadcasting view failed"
    return True, "OK"

def proxy_get(conductor: ClusterConductor, fx: KvsFixture):
    """Test the node's ability to proxy a get request"""
    nodes = conductor.spawn_cluster(node_count=2)
    client = fx.create_client(name="client1")
    shards = {
    "A": [nodes[0]],
    "B": [nodes[1]],
    }
    results = client.broadcast_view(shards)
    assert results, "Broadcasting view failed"
    client.put(nodes[0], "test_key", "value")
    """Since the data has to be assigned to only one shard, if we send both nodes a get request,
    one of the requests will proxied to the other node"""
    node0_result = client.get(nodes[0], "test_key")
    node1_result = client.get(nodes[1], "test_key")
    assert node0_result == node1_result , "Proxied result doesn't match original"
    return True, "OK"

def proxy_put(conductor: ClusterConductor, fx: KvsFixture):
    """Test the node's ability to proxy a put request"""
    nodes = conductor.spawn_cluster(node_count=2)
    client = fx.create_client(name="client1")
    shards = {
    "A": [nodes[0]],
    "B": [nodes[1]],
    }
    results = client.broadcast_view(shards)
    assert results, "Broadcasting view failed"
    client.put(nodes[0], "test_key", "value")
    node0_key_values = client.get_all(nodes[0])
    
    # Check if node 0 is responsible for the new data
    
    if len(node0_key_values["values"]) > 0:
        # Node1 will proxy the put request     
        client.put(nodes[1], "test_key", "new_value")
        proxied_result = client.get(nodes[0], "test_key")
    else:
        client.put(nodes[0], "test_key", "new_value")
        proxied_result = client.get(nodes[1], "test_key")
    
    assert proxied_result["value"] == "new_value", "Node proxy put failed to update test_key value"
    return True, "OK"


BASIC_TESTS = [
   # TestCase("set_view", set_view),
    #TestCase("proxy_get", proxy_get),
    #TestCase("proxy_put", proxy_put),
]