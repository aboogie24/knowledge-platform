"""The graph step sends a document to the model only when its text is new or has changed."""

import os
from types import SimpleNamespace

os.environ.setdefault("GITHUB_REPO", "test/repo")
os.environ.setdefault("GITHUB_TOKEN", "test")

import pytest  # noqa: E402

from ingestion import graphiti_client as gc  # noqa: E402


class FakeDriver:
    """Stands in for Neo4j: keeps document records and episodes in memory."""

    def __init__(self):
        self.records: dict[str, dict] = {}
        self.episodes: list[dict] = []
        self.fail = False

    async def execute_query(self, cypher, params=None):
        if self.fail:
            raise RuntimeError("neo4j is down")
        p = params or {}
        if cypher == gc._RECORD_GET:
            r = self.records.get(p["doc_id"])
            return ([r] if r else [], None, None)
        if cypher == gc._RECORD_SET:
            self.records[p["doc_id"]] = dict(p)
            return ([], None, None)
        if cypher == gc._EPISODE_FIND:
            hits = [
                e
                for e in self.episodes
                if (e["name"], e["group_id"], e["content"]) == (p["name"], p["group_id"], p["content"])
            ]
            return ([{"uuid": hits[-1]["uuid"]}] if hits else [], None, None)
        raise AssertionError(f"unexpected query: {cypher}")


class FakeGraphiti:
    def __init__(self):
        self.driver = FakeDriver()
        self.added: list[str] = []
        self.removed: list[str] = []
        self.fail_add = False

    async def add_episode(self, name, episode_body, group_id, **_):
        if self.fail_add:
            raise RuntimeError("model said no")
        uuid = f"ep-{len(self.added) + 1}"
        self.added.append(name)
        self.driver.episodes.append(
            {"uuid": uuid, "name": name, "group_id": group_id, "content": episode_body}
        )
        return SimpleNamespace(episode=SimpleNamespace(uuid=uuid))

    async def remove_episode(self, episode_uuid, group_id=None):
        self.removed.append(episode_uuid)


def doc(doc_id="a", title="Alpha", body="one", tags=("homelab",)):
    return SimpleNamespace(
        id=doc_id, title=title, body_raw=body, content=body, tags=list(tags), updated_at=None,
        source_url="", path=f"{doc_id}.md", author="",
    )


@pytest.fixture
def indexer(monkeypatch):
    monkeypatch.setattr(gc, "EpisodeType", SimpleNamespace(text="text"))
    ix = gc.GraphitiIndexer()
    ix.enabled = True
    ix.throttle_seconds = 0
    ix.client = FakeGraphiti()
    return ix


async def test_unchanged_document_is_sent_once(indexer):
    assert await indexer.index_document(doc()) == "indexed"
    assert await indexer.index_document(doc()) == "unchanged"
    assert indexer.client.added == ["Alpha"]


async def test_a_restart_does_not_resend(indexer):
    await indexer.index_document(doc())
    # A new process has no memory of its own; only what is recorded in the graph database.
    restarted = gc.GraphitiIndexer()
    restarted.enabled, restarted.throttle_seconds, restarted.client = True, 0, indexer.client
    counts = await restarted.index_documents([doc(), doc("b", "Beta", "two")])
    assert counts == {"indexed": 1, "unchanged": 1, "failed": 0}
    assert indexer.client.added == ["Alpha", "Beta"]


async def test_changed_document_replaces_its_old_episode(indexer):
    await indexer.index_document(doc())
    assert await indexer.index_document(doc(body="one, edited")) == "indexed"
    assert indexer.client.removed == ["ep-1"]
    assert indexer.client.driver.records["a"]["episode_uuid"] == "ep-2"
    # A changed title counts too: it is part of what the graph is given.
    assert await indexer.index_document(doc(title="Alpha 2", body="one, edited")) == "indexed"


async def test_episode_from_before_records_is_adopted(indexer):
    indexer.client.driver.episodes.append(
        {"uuid": "old", "name": "Alpha", "group_id": "homelab", "content": "one"}
    )
    assert await indexer.index_document(doc()) == "unchanged"
    assert indexer.client.added == []
    assert indexer.client.driver.records["a"]["episode_uuid"] == "old"
    # But not when its text differs from the document as it is now.
    assert await indexer.index_document(doc("b", "Alpha", "different")) == "indexed"


async def test_failure_is_not_recorded_so_it_is_retried(indexer):
    indexer.client.fail_add = True
    assert await indexer.index_document(doc()) == "failed"
    assert indexer.client.driver.records == {}
    indexer.client.fail_add = False
    assert await indexer.index_document(doc()) == "indexed"


async def test_disabled_indexer_does_nothing(indexer):
    indexer.enabled = False
    assert await indexer.index_document(doc()) == "disabled"
    assert await indexer.index_documents([doc()]) == {"indexed": 0, "unchanged": 0, "failed": 0}
