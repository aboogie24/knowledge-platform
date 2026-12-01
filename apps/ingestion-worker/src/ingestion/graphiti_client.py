"""Graphiti/Neo4j client factory and helpers."""

import asyncio
import hashlib
from datetime import datetime

import structlog

from ingestion.config import settings

# Optional imports to keep startup resilient if Graphiti isn't configured
try:
    from graphiti_core import Graphiti
    from graphiti_core.nodes import EpisodeType
    from graphiti_core.llm_client import LLMConfig, OpenAIClient
    from graphiti_core.llm_client.anthropic_client import AnthropicClient
    from graphiti_core.embedder.openai import OpenAIEmbedder, OpenAIEmbedderConfig
except Exception:  # pragma: no cover - only hit when graphiti not installed
    Graphiti = None  # type: ignore
    EpisodeType = None  # type: ignore
    LLMConfig = None  # type: ignore
    OpenAIClient = None  # type: ignore
    AnthropicClient = None  # type: ignore
    OpenAIEmbedder = None  # type: ignore
    OpenAIEmbedderConfig = None  # type: ignore

logger = structlog.get_logger()


def _episode_uuid(result) -> str | None:
    """The id of the episode an add_episode call made, if it reported one."""
    episode = getattr(result, "episode", None)
    return getattr(episode, "uuid", None)


class GraphitiNotConfigured(Exception):
    """Raised when Graphiti integration is not available."""


def create_graphiti_client(prefer_openai: bool = False) -> Graphiti:
    """Create a Graphiti client, preferring Anthropic unless overridden."""
    if not Graphiti:
        raise GraphitiNotConfigured("graphiti-core is not installed")

    password = settings.neo4j_password_value
    if not password:
        raise GraphitiNotConfigured("Graphiti requires NEO4J_PASSWORD or NEO4J_AUTH to be set")

    if settings.use_anthropic and settings.anthropic_api_key and not prefer_openai:
        llm_client = AnthropicClient(
            config=LLMConfig(
                api_key=settings.anthropic_api_key,
                model=settings.anthropic_model,
                small_model=settings.anthropic_small_model,
            )
        )

        embedder = None
        if settings.openai_api_key and OpenAIEmbedder:
            embedder = OpenAIEmbedder(
                config=OpenAIEmbedderConfig(api_key=settings.openai_api_key)
            )

        return Graphiti(
            uri=settings.neo4j_uri,
            user=settings.neo4j_user,
            password=password,
            llm_client=llm_client,
            embedder=embedder,
        )

    if not settings.openai_api_key:
        raise GraphitiNotConfigured(
            "Graphiti requires ANTHROPIC_API_KEY or OPENAI_API_KEY to be set"
        )

    llm_client = OpenAIClient(
        config=LLMConfig(
            api_key=settings.openai_api_key,
            model=settings.openai_model,
        )
    )

    return Graphiti(
        uri=settings.neo4j_uri,
        user=settings.neo4j_user,
        password=password,
        llm_client=llm_client,
    )


# What has been sent to the graph, kept in Neo4j beside the graph itself: one small node per document with a
# fingerprint of its text and the episode it became. Indexing a document costs many model calls, so a document
# whose fingerprint has not changed is never sent again, including after a restart. If the graph is wiped,
# these records go with it and everything is indexed afresh, which is what should happen.
_RECORD_GET = """
MATCH (d:IngestedDocument {doc_id: $doc_id})
RETURN d.content_hash AS content_hash, d.episode_uuid AS episode_uuid, d.group_id AS group_id
LIMIT 1
"""
_RECORD_SET = """
MERGE (d:IngestedDocument {doc_id: $doc_id})
SET d.content_hash = $content_hash, d.episode_uuid = $episode_uuid, d.group_id = $group_id,
    d.title = $title, d.indexed_at = datetime()
"""
# An episode made before records were kept, holding exactly this text: it is adopted instead of paying again.
_EPISODE_FIND = """
MATCH (e:Episodic {name: $name, group_id: $group_id})
WHERE e.content = $content
RETURN e.uuid AS uuid
ORDER BY e.created_at DESC
LIMIT 1
"""


def content_hash(title: str, body: str) -> str:
    """A fingerprint of what is sent to the graph for a document. Any change to it means indexing again."""
    return hashlib.sha256(f"{title}\x00{body}".encode()).hexdigest()


class GraphitiIndexer:
    """Thin wrapper to ingest docs into Graphiti if configured."""

    def __init__(self):
        self.enabled = settings.use_graphiti
        self.client: Graphiti | None = None
        self.throttle_seconds = settings.graphiti_throttle_seconds
        self._fallback_to_openai = False

    async def _query(self, cypher: str, **params) -> list:
        records, _, _ = await self.client.driver.execute_query(cypher, params=params)
        return records

    async def _recorded(self, doc_id: str) -> dict | None:
        """What was last sent to the graph for this document, if anything."""
        try:
            records = await self._query(_RECORD_GET, doc_id=doc_id)
        except Exception as exc:
            logger.warning("graphiti_record_read_failed", doc_id=doc_id, error=str(exc))
            return None
        if not records:
            return None
        r = records[0]
        return {
            "content_hash": r["content_hash"],
            "episode_uuid": r["episode_uuid"],
            "group_id": r["group_id"],
        }

    async def _record(self, doc, digest: str, episode_uuid: str | None, group_id: str) -> None:
        try:
            await self._query(
                _RECORD_SET,
                doc_id=doc.id,
                content_hash=digest,
                episode_uuid=episode_uuid,
                group_id=group_id,
                title=doc.title,
            )
        except Exception as exc:
            # Not fatal: the document is in the graph. It will be sent once more next time.
            logger.warning("graphiti_record_write_failed", doc_id=doc.id, error=str(exc))

    async def _existing_episode(self, name: str, group_id: str, body: str) -> str | None:
        try:
            records = await self._query(_EPISODE_FIND, name=name, group_id=group_id, content=body)
        except Exception as exc:
            logger.warning("graphiti_episode_lookup_failed", name=name, error=str(exc))
            return None
        return records[0]["uuid"] if records else None

    async def initialize(self):
        """Connect and build indices/constraints."""
        if not self.enabled:
            logger.info("graphiti_disabled")
            return
        try:
            self.client = create_graphiti_client()
            await self.client.build_indices_and_constraints()
            logger.info("graphiti_initialized")
        except Exception as exc:
            logger.warning("graphiti_init_failed", error=str(exc))
            self.enabled = False

    async def index_document(self, doc) -> str:
        """Index a single document as an episode, unless the graph already has this exact text.

        Returns "indexed", "unchanged", "failed" or "disabled".
        """
        if not (self.enabled and self.client and EpisodeType):
            return "disabled"

        body = doc.body_raw or doc.content
        group_id = doc.tags[0] if doc.tags else "default"
        digest = content_hash(doc.title, body)

        previous = await self._recorded(doc.id)
        if previous and previous["content_hash"] == digest:
            logger.debug("graphiti_doc_unchanged", doc_id=doc.id)
            return "unchanged"
        if not previous:
            adopted = await self._existing_episode(doc.title, group_id, body)
            if adopted:
                await self._record(doc, digest, adopted, group_id)
                logger.info("graphiti_doc_adopted", doc_id=doc.id, episode_uuid=adopted)
                return "unchanged"

        if self.throttle_seconds:
            await asyncio.sleep(self.throttle_seconds)

        # The document changed: take its old episode out first, so the graph holds one version and not both.
        if previous and previous["episode_uuid"]:
            try:
                await self.client.remove_episode(
                    previous["episode_uuid"], group_id=previous["group_id"]
                )
            except Exception as exc:
                logger.warning("graphiti_remove_old_failed", doc_id=doc.id, error=str(exc))

        reference_time = doc.updated_at or datetime.utcnow()
        source_desc = f"{doc.source_url or doc.path} | tags: {','.join(doc.tags or [])} | author: {doc.author or 'unknown'}"

        try:
            result = await self.client.add_episode(
                name=doc.title,
                episode_body=body,
                source=EpisodeType.text,
                source_description=source_desc,
                reference_time=reference_time,
                group_id=group_id,
            )
            await self._record(doc, digest, _episode_uuid(result), group_id)
            logger.debug("graphiti_indexed_doc", doc_id=doc.id, title=doc.title)
            return "indexed"
        except Exception as exc:
            # If Anthropic credits are exhausted, optionally fall back to OpenAI once
            if (
                settings.use_anthropic
                and not self._fallback_to_openai
                and settings.openai_api_key
                and self._is_credit_error(exc)
            ):
                logger.warning(
                    "graphiti_fallback_to_openai",
                    doc_id=doc.id,
                    error=str(exc),
                )
                try:
                    self.client = create_graphiti_client(prefer_openai=True)
                    self._fallback_to_openai = True
                    result = await self.client.add_episode(
                        name=doc.title,
                        episode_body=body,
                        source=EpisodeType.text,
                        source_description=source_desc,
                        reference_time=reference_time,
                        group_id=group_id,
                    )
                    await self._record(doc, digest, _episode_uuid(result), group_id)
                    logger.debug("graphiti_indexed_doc_openai_fallback", doc_id=doc.id, title=doc.title)
                    return "indexed"
                except Exception as retry_exc:
                    logger.warning("graphiti_fallback_failed", doc_id=doc.id, error=str(retry_exc))
            logger.warning("graphiti_index_failed", doc_id=doc.id, error=str(exc))
            # Nothing is recorded, so it is tried again on the next sync.
            return "failed"

    async def index_documents(self, docs: list) -> dict:
        """Index multiple documents. Returns how many were sent, skipped as unchanged, or failed."""
        counts = {"indexed": 0, "unchanged": 0, "failed": 0}
        if not (self.enabled and self.client):
            return counts
        for doc in docs:
            outcome = await self.index_document(doc)
            if outcome in counts:
                counts[outcome] += 1
        logger.info("graphiti_sync_done", **counts)
        return counts

    @staticmethod
    def _is_credit_error(exc: Exception) -> bool:
        """Detect credit/insufficient balance errors."""
        msg = str(exc).lower()
        return "credit balance" in msg or "insufficient credit" in msg
