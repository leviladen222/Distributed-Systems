from __future__ import annotations
import os, threading, time, requests
from functools import wraps
from typing import Dict, List, Optional
from flask import Flask, Request, jsonify, request

NODE_IDENTIFIER = os.getenv("NODE_IDENTIFIER", "0")
INTERNAL_HTTP_TIMEOUT = 15
BACKOFF_AFTER_FAILURE = INTERNAL_HTTP_TIMEOUT

def check_view_exists(func):
    @wraps(func)
    def wrapper(self, *args, **kwargs):
        if not self.view:
            return jsonify({"error": "Service Unavailable: No active view"}), 503
        return func(self, *args, **kwargs)
    return wrapper

class Server:
    def __init__(self):
        self.app = Flask(__name__)
        self.store: Dict[str, str] = {}
        self.store_lock = threading.RLock()
        self.view: List[dict] = []
        self.primary: Optional[dict] = None
        self.app.add_url_rule("/ping", "ping", self.ping, methods=["GET"])
        self.app.add_url_rule("/data/<key>", "data_key", self.data_key, methods=["PUT", "GET", "DELETE"])
        self.app.add_url_rule("/data", "get_all", self.get_all, methods=["GET"])
        self.app.add_url_rule("/view", "set_view", self.set_view, methods=["PUT"])
        self.app.add_url_rule("/internal/data/<key>", "internal_data_key", self.internal_data_key, methods=["PUT", "DELETE"])
        self.app.add_url_rule("/internal/sync", "internal_sync", self.internal_sync, methods=["GET"])

    def is_self_primary(self) -> bool:
        return self.primary and str(self.primary["id"]) == NODE_IDENTIFIER

    def ping(self):
        return "", 200

    @check_view_exists
    def data_key(self, key: str):
        method = request.method
        if method in ("PUT", "DELETE") and not self.is_self_primary():
            return self._forward_to_primary(key, method)
        if method == "PUT":
            return self._put_primary(key)
        if method == "GET":
            return self._get(key)
        return self._delete_primary(key)

    @check_view_exists
    def get_all(self):
        with self.store_lock:
            return jsonify(self.store.copy()), 200

    def set_view(self):
        if not request.is_json:
            return jsonify({"error": "Bad Request"}), 400
        payload = request.get_json(force=True)
        if not isinstance(payload, dict) or not isinstance(payload.get("view"), list):
            return jsonify({"error": "Bad Request"}), 400
        self.view = payload["view"]
        self.primary = min(self.view, key=lambda x: x["id"], default=None)
        if not self.is_self_primary() and self.primary:
            self._copy_from_primary()
        return "", 200

    def _put_primary(self, key: str):
        if not request.is_json:
            return jsonify({"error": "Bad Request"}), 400
        body = request.get_json(force=True)
        if "value" not in body or not isinstance(body["value"], str):
            return jsonify({"error": "Bad Request"}), 400
        value = body["value"]
        try:
            self._replicate_to_backups(key, "PUT", {"value": value})
        except Exception:
            time.sleep(BACKOFF_AFTER_FAILURE)
            return "", 503
        with self.store_lock:
            existed = key in self.store
            self.store[key] = value
        return "", 200 if existed else 201

    def _delete_primary(self, key: str):
        with self.store_lock:
            if key not in self.store:
                return "", 404
        try:
            self._replicate_to_backups(key, "DELETE")
        except Exception:
            time.sleep(BACKOFF_AFTER_FAILURE)
            return "", 503
        with self.store_lock:
            del self.store[key]
        return "", 200

    def _get(self, key: str):
        with self.store_lock:
            if key not in self.store:
                return "", 404
            return jsonify({"value": self.store[key]}), 200

    def _forward_to_primary(self, key: str, method: str):
        url = f"http://{self.primary['address']}/data/{key}"
        try:
            if method == "PUT":
                resp = requests.put(url, json=request.get_json(silent=True), timeout=INTERNAL_HTTP_TIMEOUT)
            else:
                resp = requests.delete(url, timeout=INTERNAL_HTTP_TIMEOUT)
            return resp.content, resp.status_code, list(resp.headers.items())
        except requests.exceptions.RequestException:
            time.sleep(BACKOFF_AFTER_FAILURE)
            return "", 503

    def _replicate_to_backups(self, key: str, method: str, json_body: Optional[dict] = None):
        if not self.is_self_primary() or len(self.view) <= 1:
            return
        for node in self.view:
            if str(node["id"]) == NODE_IDENTIFIER:
                continue
            url = f"http://{node['address']}/internal/data/{key}"
            if method == "PUT":
                r = requests.put(url, json=json_body, timeout=INTERNAL_HTTP_TIMEOUT)
            else:
                r = requests.delete(url, timeout=INTERNAL_HTTP_TIMEOUT)
            if not (200 <= r.status_code < 300):
                raise RuntimeError

    def internal_data_key(self, key: str):
        if request.method == "PUT":
            body = request.get_json(force=True)
            if "value" not in body:
                return jsonify({"error": "Bad Request"}), 400
            with self.store_lock:
                existed = key in self.store
                self.store[key] = body["value"]
            return "", 200 if existed else 201
        with self.store_lock:
            if key not in self.store:
                return "", 404
            del self.store[key]
        return "", 200

    def internal_sync(self):
        with self.store_lock:
            return jsonify(self.store.copy()), 200

    def _copy_from_primary(self):
        try:
            url = f"http://{self.primary['address']}/internal/sync"
            resp = requests.get(url, timeout=INTERNAL_HTTP_TIMEOUT)
            if resp.status_code == 200:
                with self.store_lock:
                    self.store.clear()
                    self.store.update(resp.json())
        except requests.exceptions.RequestException:
            pass

    def serve_forever(self, host: str = "0.0.0.0", port: int = 8081):
        self.app.run(host=host, port=port, threaded=True)

if __name__ == "__main__":
    Server().serve_forever()