"""Factory and helpers for building :class:`EmbeddingProvider` instances."""

import os
from typing import Optional

from datahub.ingestion.graph.client import DataHubGraph
from datahub.ingestion.source.unstructured.chunking_config import (
    EmbeddingConfig,
    ResolvedEmbeddingTarget,
)
from datahub.ingestion.source.unstructured.embedding_providers.base import (
    EmbeddingProvider,
)
from datahub.ingestion.source.unstructured.embedding_target import (
    resolve_embedding_target,
)

SUPPORTED_PROVIDERS: tuple[str, ...] = (
    "bedrock",
    "cohere",
    "openai",
    "local",
    "vertex_ai",
    "onnx",
    "classical",
    "datahub",
)

# Providers that embed in-process with no external API behind them ("local" is not one:
# it calls an OpenAI-compatible server over HTTP). Callers use this to skip API
# protections such as the documents-per-minute limiter.
IN_PROCESS_PROVIDERS: frozenset[str] = frozenset({"classical", "onnx"})


def resolve_local_base_url(endpoint: Optional[str]) -> str:
    """Return the OpenAI-compatible base URL for the local provider.

    Strips a trailing ``/embeddings`` so the OpenAI provider can append its own
    path.
    """
    raw = (
        endpoint
        or os.environ.get("LOCAL_EMBEDDING_ENDPOINT")  # noqa: TID251  # embedding provider credentials and settings, owned by those SDKs
        or "http://localhost:11434/v1/embeddings"
    )
    if raw.endswith("/embeddings"):
        return raw[: -len("/embeddings")]
    return raw


def derive_model_id(provider: Optional[str], model: Optional[str]) -> Optional[str]:
    """Return the human-readable ``provider/model`` id, or None if not configured.

    The ``local`` provider serves OpenAI-compatible models, so we tag it
    ``openai/<model>`` for parity with the canonical id used by
    :class:`OpenAIEmbeddingProvider`.
    """
    if not provider or not model:
        return None
    if provider == "local":
        return f"openai/{model}"
    return f"{provider}/{model}"


def create_embedding_provider(
    config: EmbeddingConfig,
    *,
    graph: Optional[DataHubGraph] = None,
    target: Optional[ResolvedEmbeddingTarget] = None,
) -> EmbeddingProvider:
    target = target or resolve_embedding_target(config, graph)
    provider = _create_embedding_provider(config, graph=graph, target=target)
    provider.model_embedding_key = target.model_embedding_key
    return provider


def _create_embedding_provider(
    config: EmbeddingConfig,
    *,
    graph: Optional[DataHubGraph],
    target: ResolvedEmbeddingTarget,
) -> EmbeddingProvider:
    """Build a provider instance from an :class:`EmbeddingConfig`.

    Validation of presence of provider/model/required fields is the caller's
    responsibility — this function assumes a fully resolved config.
    """
    provider = target.model_provider
    model = target.model_id
    api_key: Optional[str] = (
        config.api_key.get_secret_value() if config.api_key else None
    )
    timeout = config.request_timeout

    if target.transport == "datahub":
        from datahub.ingestion.source.unstructured.embedding_providers.datahub_server import (
            DataHubServerEmbeddingProvider,
        )

        if graph is None:
            raise ValueError(
                "The datahub embedding provider requires a DataHubGraph connection."
            )
        return DataHubServerEmbeddingProvider(graph, target=target, timeout=timeout)

    if provider is None or model is None:
        raise ValueError("EmbeddingConfig.provider and .model must be set")

    if provider == "bedrock":
        from datahub.ingestion.source.unstructured.embedding_providers.bedrock import (
            BedrockEmbeddingProvider,
        )

        return BedrockEmbeddingProvider(model=model, aws_region=config.aws_region)

    if provider == "cohere":
        from datahub.ingestion.source.unstructured.embedding_providers.cohere import (
            CohereEmbeddingProvider,
        )

        return CohereEmbeddingProvider(model=model, api_key=api_key, timeout=timeout)

    if provider == "openai":
        from datahub.ingestion.source.unstructured.embedding_providers.openai import (
            OpenAIEmbeddingProvider,
        )

        # Mirror the Vertex/Cohere pattern: resolve env var here so the constructor's
        # "no key" guard sees the same value the recipe-level validator did.
        return OpenAIEmbeddingProvider(
            model=model,
            api_key=api_key or os.environ.get("OPENAI_API_KEY"),  # noqa: TID251  # embedding provider credentials and settings, owned by those SDKs
            timeout=timeout,
        )

    if provider == "local":
        from datahub.ingestion.source.unstructured.embedding_providers.openai import (
            OpenAIEmbeddingProvider,
        )

        # Local OpenAI-compatible servers (Ollama, etc.) accept any token; the
        # placeholder key is plumbed through so the constructor's "no key"
        # guard only fires when targeting api.openai.com.
        return OpenAIEmbeddingProvider(
            model=model,
            api_key="local",
            base_url=resolve_local_base_url(config.endpoint),
            timeout=timeout,
        )

    if provider == "vertex_ai":
        from datahub.ingestion.source.unstructured.embedding_providers.vertex_ai import (
            VertexAIEmbeddingProvider,
        )

        # If neither config nor env var is set, the provider falls back to the
        # project on Application Default Credentials.
        project_id = config.vertex_project_id or os.environ.get("VERTEX_AI_PROJECT_ID")  # noqa: TID251  # embedding provider credentials and settings, owned by those SDKs
        return VertexAIEmbeddingProvider(
            model=model,
            project_id=project_id,
            location=config.vertex_location,
            timeout=timeout,
        )

    if provider == "onnx":
        from datahub.ingestion.source.unstructured.embedding_providers.onnx import (
            OnnxEmbeddingProvider,
        )

        # The server config names the model but not where its files live; the
        # executor resolves that from the same env var GMS uses, so both sides
        # load the identical model.onnx + tokenizer.json.
        model_dir = config.onnx_model_dir or os.environ.get("ONNX_EMBEDDING_MODEL_DIR")  # noqa: TID251  # embedding provider credentials and settings, owned by those SDKs
        if not model_dir:
            raise ValueError(
                "onnx provider requires a model directory. Set embedding.onnx_model_dir "
                "or the ONNX_EMBEDDING_MODEL_DIR environment variable to the directory "
                "containing model.onnx and tokenizer.json."
            )
        return OnnxEmbeddingProvider(
            model=model,
            model_dir=model_dir,
            pooling=config.onnx_pooling,
        )

    if provider == "classical":
        from datahub.ingestion.source.unstructured.embedding_providers.classical import (
            ClassicalEmbeddingProvider,
        )

        # Stateless and stdlib-only: the model name alone fixes the algorithm.
        return ClassicalEmbeddingProvider(model=model)

    raise ValueError(f"Unsupported embedding provider: {provider}")
