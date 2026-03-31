from __future__ import annotations
import os, threading, time, requests, re
from typing import Dict, List
from flask import Flask, jsonify, request

NODE_IDENTIFIER = os.getenv("NODE_IDENTIFIER", "0")
INTERNAL_HTTP_TIMEOUT = 15
BACKOFF_AFTER_FAILURE = INTERNAL_HTTP_TIMEOUT
SYNC_INTERVAL = 5

def check_view_exists(func):
    def wrapper(self, *args, **kwargs):
        if not self.view:
            return jsonify({"error": "Service Unavailable: No active view"}), 503
        return func(self, *args, **kwargs)
    wrapper.__name__ = func.__name__
    return wrapper

def check_in_view(func):
    def wrapper(self, *args, **kwargs):
        if not self.in_view:
            return jsonify({"error": "inactive server"}), 503
        return func(self, *args, **kwargs)
    wrapper.__name__ = func.__name__
    return wrapper


class Server:

    def __init__(self):
        self.app = Flask(__name__)
        
        self.store: Dict[str, Dict] = {}
        self.vc: Dict[str, int] = {}
        self.view: List[dict] = []
        self.in_view = False
        self.store_lock = threading.RLock()
        self.gossiper = None
        
        self.app.add_url_rule("/ping", "ping", self.ping, methods=["GET"])
        self.app.add_url_rule("/data/<key>", "data_key", self.data_key, methods=["PUT", "GET"])
        self.app.add_url_rule("/data", "get_all", self.get_all, methods=["GET"])
        self.app.add_url_rule("/view", "set_view", self.set_view, methods=["PUT"])
        self.app.add_url_rule("/internal/data/<key>", "internal_data_key", self.internal_data_key, methods=["PUT"])
        self.app.add_url_rule("/internal/sync", "internal_sync", self.internal_sync, methods=["GET"])
        

    def ping(self):
        return "", 200

    @check_view_exists
    @check_in_view
    def data_key(self, key: str):
        return self.put(key) if request.method == "PUT" else self.get(key)

    @check_view_exists
    @check_in_view
    def get_all(self):
        body = request.get_json(force=True)
        if "causal-metadata" not in body or not isinstance(body["causal-metadata"], dict):
            return jsonify({"error": "Bad Request"}), 400
        incoming_meta = body["causal-metadata"]
        needed_vc = self.extract_latest_vc(incoming_meta)
        while not self.vc_greater_equal(self.vc, needed_vc):
            time.sleep(0.01)
        with self.store_lock:
            items = {k: v["value"] for k, v in self.store.items()}
            combined_meta = {}
            for v in self.store.values():
                combined_meta.update(v["deps"])
            combined_meta.update(incoming_meta)
        return jsonify({"items": items, "causal-metadata": combined_meta}), 200

    def set_view(self):
        if not request.is_json:
            return jsonify({"error": "Bad Request"}), 400
        payload = request.get_json(force=True)
        if not isinstance(payload.get("view"), list):
            return jsonify({"error": "Bad Request"}), 400
        self.view = payload["view"]
        self.in_view = False
        for node in self.view:
            if str(node["id"]) == NODE_IDENTIFIER:
                self.in_view = True
                self.gossiper = threading.Thread(target=self.anti_entropy_daemon, daemon=True)
                self.gossiper.start()
        
        new_clock = {str(node["id"]): 0 for node in self.view}
        self.merge_clocks(new_clock)
        if self.in_view:
            for node in self.view:
                if str(node["id"]) == NODE_IDENTIFIER:
                    continue
                try:
                    r = requests.get(f"http://{node['address']}/internal/sync", timeout=INTERNAL_HTTP_TIMEOUT)
                    if r.status_code == 200:
                        for key, entry in r.json().items():
                            self.merge_entry(key, entry)
                except Exception:
                    continue
        return jsonify({"vc": self.vc}), 200

    def validate_key(self, key: str) -> bool:
        return isinstance(key, str) and bool(re.match(r"^[a-zA-Z0-9_.-]+$", key))

    def put(self, key: str):
        if not self.validate_key(key):
            return jsonify({"error": "Bad Request: invalid key"}), 400
        if not request.is_json:
            return jsonify({"error": "Bad Request: invalid json"}), 400
        body = request.get_json(force=True)
        if "value" not in body or "causal-metadata" not in body:
            return jsonify({"error": "Bad Request: missing 'value' and/or 'causal-metadata' field(s)"}), 400
        if not isinstance(body["value"], str) or not isinstance(body["causal-metadata"], dict):
            return jsonify({"error": "Bad Request: invalid type for 1 or more fields"}), 400
        value = body["value"]
        incoming_meta = body["causal-metadata"]
        incoming_vc = self.extract_latest_vc(incoming_meta)
        merged_vc = self.merge_clocks(incoming_vc)
        merged_vc = self.update_clock(merged_vc)
        timestamp = time.time()
        deps = incoming_meta | {key: {"vc": merged_vc.copy(), "timestamp": timestamp}}
        entry = {
            "value": value,
            "sender": NODE_IDENTIFIER,
            "vc": merged_vc.copy(),
            "timestamp": timestamp,
            "deps": deps
        }
        with self.store_lock:
            existed = key in self.store
            if not existed or self.is_entry_newer(entry, self.store[key]):
                self.store[key] = entry
        threading.Thread(target=self.replicate_to_nodes, args=(key, entry), daemon=True).start()
        return jsonify({"causal-metadata": deps, "view": self.view}), 200

    def get(self, key: str):
        if not request.is_json:
            return jsonify({"error": "Bad Request"}), 400
        body = request.get_json(force=True)
        if "causal-metadata" not in body or not isinstance(body["causal-metadata"], dict):
            return jsonify({"error": "Bad Request"}), 400
        incoming_meta = body["causal-metadata"]
        #needed_vc = self.extract_latest_vc(incoming_meta)
        if key in incoming_meta and key not in self.store:
            with self.store_lock:
                while key not in self.store:
                    time.sleep(0.01)
            #time.sleep(BACKOFF_AFTER_FAILURE)
        with self.store_lock:
            if key not in self.store:
                return "", 404
            entry = self.store[key]
            response_meta = incoming_meta | entry["deps"]
        return jsonify({"value": entry["value"], "causal-metadata": response_meta}), 200

    def replicate_to_nodes(self, key: str, entry: Dict):
        for node in self.view:
            if str(node["id"]) == NODE_IDENTIFIER:
                continue
            try:
                requests.put(
                    f"http://{node['address']}/internal/data/{key}",
                    json=entry,
                    timeout=INTERNAL_HTTP_TIMEOUT
                )
            except Exception:
                continue

    def internal_data_key(self, key: str):
        if not request.is_json:
            return "", 400
        entry = request.get_json(force=True)
        required = {"value", "sender", "vc", "timestamp", "deps"}
        if not required <= entry.keys():
            return "", 400
        self.merge_entry(key, entry)
        return "", 200

    def merge_entry(self, key: str, entry: Dict):
        self.merge_clocks(entry["vc"])
        with self.store_lock:
            if key not in self.store or self.is_entry_newer(entry, self.store[key]):
                self.store[key] = entry

    def internal_sync(self):
        with self.store_lock:
            return jsonify(self.store), 200

    def anti_entropy_daemon(self):
        while self.in_view:
            time.sleep(SYNC_INTERVAL)
            for node in self.view:
                if str(node["id"]) == NODE_IDENTIFIER:
                    continue
                try:
                    r = requests.get(f"http://{node['address']}/internal/sync", timeout=SYNC_INTERVAL)
                    if r.status_code == 200:
                        for k, e in r.json().items():
                            self.merge_entry(k, e)
                except Exception as e:
                    continue

    def vc_less_than(self, vc1: Dict[str, int], vc2: Dict[str, int]) -> bool:
        smaller, greater = False, False
        for n in set(vc1) | set(vc2):
            a, b = vc1.get(n, 0), vc2.get(n, 0)
            if a < b:
                smaller = True
            elif a > b:
                greater = True
        return smaller and not greater

    def vc_greater_equal(self, vc1: Dict[str, int], vc2: Dict[str, int]) -> bool:
        for n in set(vc1) | set(vc2):
            if vc1.get(n, 0) < vc2.get(n, 0):
                return False
        return True

    def is_concurrent(self, vc1: Dict[str, int], vc2: Dict[str, int]) -> bool:
        return not self.vc_less_than(vc1, vc2) and not self.vc_less_than(vc2, vc1)

    def is_entry_newer(self, incoming: Dict, existing: Dict) -> bool:
        v_in, v_ex = incoming["vc"], existing["vc"]
        if self.vc_less_than(v_ex, v_in):
            return True
        if self.vc_less_than(v_in, v_ex):
            return False
        if self.is_concurrent(v_in, v_ex):
            if incoming["timestamp"] != existing["timestamp"]:
                return incoming["timestamp"] > existing["timestamp"]
            return int(incoming["sender"]) > int(existing["sender"])
        return False

    def extract_latest_vc(self, causal_metadata: Dict[str, Dict]) -> Dict[str, int]:
        merged: Dict[str, int] = {}
        for meta in causal_metadata.values():
            for nid, clk in meta.get("vc", {}).items():
                merged[nid] = max(merged.get(nid, 0), clk)
        return merged

    def update_clock(self, vc: Dict[str, int]) -> Dict[str, int]:
        nid = str(NODE_IDENTIFIER)
        vc[nid] = vc.get(nid, 0) + 1
        self.vc = self.merge_clocks(vc)
        return vc

    def merge_clocks(self, incoming_vc: Dict[str, int]) -> Dict[str, int]:
        for nid, clk in incoming_vc.items():
            self.vc[nid] = max(self.vc.get(nid, 0), clk)
        for node in self.view:
            self.vc.setdefault(str(node["id"]), 0)
        return self.vc

    def serve_forever(self, host: str = "0.0.0.0", port: int = 8081):
        self.app.run(host=host, port=port, threaded=True)
        


if __name__ == "__main__":
    Server().serve_forever()