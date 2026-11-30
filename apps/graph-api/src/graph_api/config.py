"""Configuration for the GraphQL graph API."""

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Application settings loaded from environment."""

    model_config = SettingsConfigDict(env_file=".env", env_file_encoding="utf-8")

    # Server
    host: str = Field(default="0.0.0.0")
    port: int = Field(default=8081)
    log_level: str = Field(default="INFO")

    # Neo4j / Graphiti
    neo4j_uri: str = Field(default="bolt://localhost:7687")
    neo4j_user: str = Field(default="neo4j")
    neo4j_password: str = Field(default="")
    neo4j_auth: str = Field(
        default="",
        description="Optional NEO4J_AUTH value (format neo4j/<password>) from Neo4j secret",
    )

    # LLM configuration (Graphiti search may rely on rerankers/embedders)
    openai_api_key: str = Field(default="")
    openai_model: str = Field(default="gpt-4o-mini")
    anthropic_api_key: str = Field(default="")
    # Model names are retired over time; a retired one fails every call with a 404. Keep these current.
    # Graphiti asks for its answers by forcing a tool call (`tool_choice` naming the tool). Claude Sonnet 5.5,
    # Opus 5.5 and the Fable models refuse that with a 400, so the model here must be one that accepts it:
    # Claude Sonnet 5 and Claude Haiku 5.5 do. Check this before moving to a newer model.
    anthropic_model: str = Field(default="claude-sonnet-5")
    # Used by Graphiti for its simpler steps.
    anthropic_small_model: str = Field(default="claude-haiku-5-5")
    use_anthropic: bool = Field(default=True)

    graphiti_group_ids: list[str] = Field(default_factory=list)

    @property
    def neo4j_password_value(self) -> str:
        """Resolve Neo4j password, preferring explicit password then NEO4J_AUTH."""
        if self.neo4j_password:
            return self.neo4j_password
        if self.neo4j_auth:
            if "/" in self.neo4j_auth:
                return self.neo4j_auth.split("/", 1)[1]
            return self.neo4j_auth
        return ""


settings = Settings()
