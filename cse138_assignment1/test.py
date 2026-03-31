#!/usr/bin/env python3

import json
import os
import re
import subprocess
import sys
import time
from typing import Any, Callable, List

import requests
import threading

# use docker or podman
engine = os.getenv("ENGINE", "docker")
base_url = "http://localhost:8081"


class TestCase:
    def __init__(self, name: str, fn: Callable):
        self.name = name
        self.run = fn


def fail(msg: str) -> None:
    print(f"FAIL: {msg}", file=sys.stderr)
    sys.exit(1)


def run_cleanup_cmd(args: List[str]) -> None:
    print(f"running: {' '.join(args)}", file=sys.stderr)
    try:
        result = subprocess.run(
            args, timeout=5, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL
        )
        if result.returncode == 0:
            print("  ✓ cleanup ok", file=sys.stderr)
        else:
            print(f"  ! cleanup fail (exit code {result.returncode})", file=sys.stderr)
    except subprocess.TimeoutExpired:
        print("  ! cleanup timeout", file=sys.stderr)


# kvs ops


def kvs_get(key: str) -> requests.Response:
    return requests.get(f"{base_url}/data/{key}")


def kvs_put(key: str, value: str) -> requests.Response:
    return requests.put(f"{base_url}/data/{key}", json={"value": value})


def kvs_delete(key: str) -> requests.Response:
    return requests.delete(f"{base_url}/data/{key}")


def kvs_get_all() -> requests.Response:
    return requests.get(f"{base_url}/data")


def kvs_clear() -> None:
    # util to clear all data
    for key in kvs_get_all().json().keys():
        r = kvs_delete(key)
        assert r.status_code == 200, f"failed to delete key {key}"


# test functions


def test_put_and_get():
    # new key should return 201
    r = kvs_put("test1", "hello")
    assert r.status_code == 201, f"expected 201 for new key, got {r.status_code}"

    # get should return value
    r = kvs_get("test1")
    assert r.status_code == 200, f"expected 200 for get, got {r.status_code}"
    assert r.json()["value"] == "hello", f"wrong value returned: {r.json()}"

    # clean up
    kvs_delete("test1")


def test_update():
    # setup
    kvs_put("test2", "original")

    # update should return 200
    r = kvs_put("test2", "updated")
    assert r.status_code == 200, f"expected 200 for update, got {r.status_code}"

    # verify update worked
    r = kvs_get("test2")
    assert r.json()["value"] == "updated", "update failed"

    # clean up
    kvs_delete("test2")


def test_delete():
    # setup
    kvs_put("test3", "delete_me")

    # delete should work
    r = kvs_delete("test3")
    assert r.status_code == 200, f"expected 200 for delete, got {r.status_code}"

    # key should be gone
    r = kvs_get("test3")
    assert r.status_code == 404, f"expected 404 after delete, got {r.status_code}"


def test_bulk_operations():
    # start empty
    kvs_clear()
    r = kvs_get_all()
    assert r.status_code == 200, f"expected 200 for empty get, got {r.status_code}"
    assert r.json() == {}, f"expected empty store, got: {r.json()}"

    # add data one by one, verify after each
    test_data = {"a": "first", "b": "second", "c": "third"}
    for k, v in test_data.items():
        # add new key
        r = kvs_put(k, v)
        assert r.status_code == 201, (
            f"expected 201 for new key {k}, got {r.status_code}"
        )

        # verify everything so far
        r = kvs_get_all()
        expected = {ek: test_data[ek] for ek in test_data.keys() if ek <= k}
        assert r.json() == expected, f"wrong data after adding {k}: {r.json()}"

    # verify that we can update the stored data
    updates = {"a": "updated_a", "c": "updated_c"}
    for k, v in updates.items():
        r = kvs_put(k, v)
        assert r.status_code == 200, f"expected 200 for update {k}, got {r.status_code}"

    # verify final state matches what we updated to
    r = kvs_get_all()
    expected = test_data.copy()
    expected.update(updates)
    assert r.json() == expected, f"wrong data after updates: {r.json()}"

    # verify delete affects bulk view
    r = kvs_delete("b")
    assert r.status_code == 200, f"expected 200 for delete, got {r.status_code}"

    r = kvs_get_all()
    del expected["b"]
    assert r.json() == expected, f"wrong data after delete: {r.json()}"

    # clean up
    kvs_clear()


def test_error_cases():
    # missing value field
    r = requests.put(f"{base_url}/data/test", json={"bad": "field"})
    assert r.status_code == 400, f"expected 400 for missing value, got {r.status_code}"

    # missing json
    r = requests.put(f"{base_url}/data/test", data="not json")
    assert r.status_code == 400, f"expected 400 for invalid json, got {r.status_code}"

def test_concurrent_puts():
    key = "race_key"
    values = ["v1", "v2", "v3", "v4", "v5"]

    def put_value(val):
        r = kvs_put(key, val)
        assert r.status_code in [200, 201], f"PUT failed with {r.status_code}"

    # Start all PUTs at once
    threads = [threading.Thread(target=put_value, args=(v,)) for v in values]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # Final value must be one of the concurrent writes
    final = kvs_get(key)
    assert final.status_code == 200, f"expected 200, got {final.status_code}"
    assert final.json()["value"] in values, f"final value not in expected set: {final.json()}"

    # clean up
    kvs_delete(key)
    
def test_put_and_delete_race():
    key = "flaky_key"

    def put():
        for _ in range(10):
            print(kvs_put(key, "value"))

    def delete():
        for _ in range(10):
            print(kvs_delete(key))

    # Run both simultaneously
    t1 = threading.Thread(target=put)
    t2 = threading.Thread(target=delete)
    t1.start()
    t2.start()
    t1.join()
    t2.join()

    # Final result: either key exists or doesn't, but shouldn't crash
    r = kvs_get(key)
    assert r.status_code in [200, 404], f"unexpected status code: {r.status_code}"
    
def test_concurrent_puts_multiple_keys():
    keys = [f"key_{i}" for i in range(20)]
    values = [f"value_{i}" for i in range(20)]

    def put(k, v):
        r = kvs_put(k, v)
        assert r.status_code in [200, 201]

    threads = [threading.Thread(target=put, args=(k, v)) for k, v in zip(keys, values)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    for k, v in zip(keys, values):
        r = kvs_get(k)
        assert r.status_code == 200
        assert r.json()["value"] == v

    # cleanup
    for k in keys:
        kvs_delete(k)


# run test set
tests = [
    TestCase("put and get", test_put_and_get),
    TestCase("updates", test_update),
    TestCase("deletes", test_delete),
    TestCase("bulk operations", test_bulk_operations),
    TestCase("error cases", test_error_cases),
    TestCase("concurrent puts to same key", test_concurrent_puts),
    TestCase("put and delete race", test_put_and_delete_race),
    TestCase("concurrent puts to multiple keys", test_concurrent_puts_multiple_keys),

]


def clean_term_output(text):
    # remove ansi escapes
    ansi_escape = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")
    text = ansi_escape.sub("", text)
    # normalize whitespace
    text = re.sub(r"[\r\t\f\v]", "", text)
    # fix newlines
    text = text.replace("\r\n", "\n")
    return text


def run_tests(project_dir: str) -> dict:
    from contextlib import redirect_stderr, redirect_stdout
    from io import StringIO

    result = {"score": 0, "log": ""}
    log_buffer = StringIO()

    with redirect_stdout(log_buffer), redirect_stderr(log_buffer):
        print(f"\ntesting project in {project_dir}")
        container = None

        try:
            # build docker image
            subprocess.run(
                [engine, "build", "-t", "kvstore-test", project_dir],
                check=True,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.STDOUT,
            )

            # start container
            container = subprocess.Popen(
                [
                    engine,
                    "run",
                    "--rm",  # clean up container after exit
                    "--name",
                    "kvstore_test_container",
                    "--init",  # signal handling
                    "-p",
                    "8081:8081",  # port fwd
                    "kvstore-test",
                ],
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )

            # wait for service to become available
            timeout = 30
            start_time = time.time()
            connected = False
            while time.time() - start_time < timeout:
                try:
                    requests.get(f"{base_url}/data")
                    connected = True
                    break
                except requests.ConnectionError:
                    time.sleep(0.5)

            if not connected:
                print(f"failed to connect after {timeout} seconds")
                print("  Ensure that your container listens on 0.0.0.0:8081")
                result["n_passed"] = 0
                result["score"] = 0
                result["log"] = log_buffer.getvalue()
                return result

            # run all tests
            all_passed = True
            n_passed = 0
            for test in tests:
                try:
                    test.run()
                    n_passed += 1
                    print(f"  ✓ {test.name}")
                except Exception as e:
                    print(f"  ✗ {test.name} failed: {str(e)}")
                    all_passed = False

            result["score"] = 1 if all_passed else 0
            result["n_passed"] = n_passed

        except subprocess.CalledProcessError as e:
            print(f"docker build failed: {str(e)}")
        except Exception as e:
            print(f"unexpected error: {str(e)}")
        finally:
            # ensure proper cleanup of docker resources
            if container:
                container.kill()
                container.wait()
                run_cleanup_cmd([engine, "rm", "-f", "kvstore_test_container"])

    result["log"] = log_buffer.getvalue()
    result["score"] = result.get("score", 0)
    result["n_passed"] = result.get("n_passed", 0)
    return result


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: python3 test.py <project_directory>")
        sys.exit(1)

    results = run_tests(sys.argv[1])
    print("\ntest results:")
    print(f"passed tests: {results['n_passed']}/{len(tests)}")
    print(f"score: {results['score']}/1")
    print("-- log --")
    print(clean_term_output(results["log"]))
    print("-- end log --")