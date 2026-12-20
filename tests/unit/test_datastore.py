import hashlib
import pickle
from concurrent.futures import ThreadPoolExecutor

import pytest

from mini_metaflow.datastore import (
    LocalDataStore,
    atomic_write_json,
    atomic_write_text,
    read_json,
    resolve_root,
)
from mini_metaflow.exceptions import DataStoreError, MetaflowNotFound


@pytest.fixture
def store(tmp_path):
    return LocalDataStore(tmp_path / ".metaflow")


def test_blob_roundtrip_and_dedup(store):
    values = [{"a": 1, "b": [1, 2, 3]}, "hello", 42, None, b"raw-bytes", [True, False]]
    shas = []
    for value in values:
        meta = store.put_artifact("DemoFlow", value)
        assert meta["sha"] == hashlib.sha256(
            pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)
        ).hexdigest()
        assert store.get_artifact("DemoFlow", meta["sha"]) == value
        shas.append(meta["sha"])

    assert len(set(shas)) == len(values)
    # identical content is stored once
    meta2 = store.put_artifact("DemoFlow", {"a": 1, "b": [1, 2, 3]})
    assert meta2["sha"] == shas[0]
    blob_files = [p for p in store.blobs_dir("DemoFlow").iterdir() if p.is_file()]
    assert len(blob_files) == len(values)
    assert not [p for p in store.blobs_dir("DemoFlow").iterdir() if p.name.endswith(".tmp")]

    raw_sha = store.put_bytes("DemoFlow", b"hello")
    assert raw_sha == hashlib.sha256(b"hello").hexdigest()
    assert store.get_bytes("DemoFlow", raw_sha) == b"hello"
    assert store.has_blob("DemoFlow", raw_sha)


def test_blob_errors(store):
    with pytest.raises(MetaflowNotFound):
        store.get_bytes("DemoFlow", "0" * 64)
    with pytest.raises(DataStoreError):
        store.get_bytes("DemoFlow", "../../etc/passwd")
    with pytest.raises(DataStoreError):
        store.get_artifact("DemoFlow", "not-a-sha")
    with pytest.raises(DataStoreError):
        store.put_bytes("DemoFlow", "not bytes")


def test_atomic_json_helpers(tmp_path):
    path = tmp_path / "nested" / "meta.json"
    atomic_write_json(path, {"x": 1})
    assert read_json(path) == {"x": 1}
    atomic_write_text(path.with_name("plain.txt"), "hello\n")
    assert path.with_name("plain.txt").read_text() == "hello\n"
    leftovers = [p for p in path.parent.iterdir() if p.name.endswith(".tmp")]
    assert leftovers == []
    path.write_text("{broken")
    with pytest.raises(DataStoreError):
        read_json(path)
    with pytest.raises(MetaflowNotFound):
        read_json(tmp_path / "missing.json")


def test_run_allocation_metadata_and_latest(store):
    rid1 = store.create_run("FlowA", {"status": "running", "parameters": {"x": 1}})
    rid2 = store.create_run("FlowA", {"status": "successful", "parameters": {"x": 2}})
    assert (rid1, rid2) == ("1", "2")
    assert store.read_latest_run("FlowA") == "2"
    assert store.list_run_ids("FlowA") == ["1", "2"]
    run = store.load_run("FlowA", rid2)
    assert run["flow_name"] == "FlowA" and run["run_id"] == "2"
    assert run["status"] == "successful"
    updated = store.update_run("FlowA", rid2, {"finished_at": "2026-12-20T00:00:00+00:00"})
    assert updated["finished_at"].startswith("2026-12-20")
    assert store.load_run("FlowA", rid2)["finished_at"].startswith("2026-12-20")
    with pytest.raises(MetaflowNotFound):
        store.load_run("FlowA", "99")

    # numeric ordering, including two-digit ids
    for _ in range(8):
        store.create_run("FlowB", {"status": "running"})
    ids = store.list_run_ids("FlowB")
    assert ids == [str(i) for i in range(1, 9)]
    store.create_run("FlowB", {"status": "running"})
    assert store.list_run_ids("FlowB")[-1] == "9"
    store.create_run("FlowB", {"status": "running"})
    assert store.list_run_ids("FlowB")[-1] == "10"
    assert store.read_latest_run("FlowB") == "10"


def test_run_allocation_is_atomic_under_concurrency(store):
    def alloc(_):
        return store.allocate_run_id("ConcurrentFlow")

    with ThreadPoolExecutor(max_workers=8) as pool:
        ids = list(pool.map(alloc, range(16)))
    assert sorted(ids, key=int) == [str(i) for i in range(1, 17)]
    assert len(set(ids)) == 16


def test_task_metadata_and_paths(store):
    rid = store.create_run("FlowC", {"status": "running"})
    store.write_task(
        "FlowC", rid, "start", "00001",
        {"status": "successful", "artifacts": {"x": {"sha": "a" * 64, "size": 1}}},
    )
    store.write_task("FlowC", rid, "start", "00002", {"status": "running"})
    store.write_task("FlowC", rid, "train", "00003", {"status": "successful"})
    task = store.load_task("FlowC", rid, "start", "00001")
    assert task["flow_name"] == "FlowC" and task["task_id"] == "00001"
    assert store.task_exists("FlowC", rid, "start", "00001")
    assert not store.task_exists("FlowC", rid, "start", "99999")
    assert store.list_step_names("FlowC", rid) == ["start", "train"]
    assert store.list_task_ids("FlowC", rid, "start") == ["00001", "00002"]
    assert [t["task_id"] for t in store.list_tasks("FlowC", rid, "start")] == ["00001", "00002"]
    assert len(store.list_tasks("FlowC", rid)) == 3
    with pytest.raises(MetaflowNotFound):
        store.load_task("FlowC", rid, "start", "99999")
    with pytest.raises(DataStoreError):
        store.write_task("FlowC", rid, "../evil", "00004", {})
    with pytest.raises(DataStoreError):
        store.write_task("FlowC", rid, "start", "a/b", {})

    log = store.log_path("FlowC", rid, "start", "00001", 1)
    assert log.name == "start_00001_attempt1.log"


def test_list_flows_and_root_resolution(tmp_path, monkeypatch):
    store = LocalDataStore(tmp_path / ".metaflow")
    assert store.list_flows() == []
    store.create_run("FlowZ", {"status": "running"})
    store.create_run("FlowA", {"status": "running"})
    (store.root / "not_a_flow").mkdir()
    assert store.list_flows() == ["FlowA", "FlowZ"]

    monkeypatch.chdir(tmp_path)
    assert resolve_root() == tmp_path / ".metaflow"
    monkeypatch.setenv("MINI_METAFLOW_DATASTORE_ROOT", str(tmp_path / "custom"))
    assert LocalDataStore().root == tmp_path / "custom"
    assert resolve_root(tmp_path / "explicit") == tmp_path / "explicit"
