"""
Descriptor engine handling shared by the SDK helpers.

Each native descriptor index has one engine kind.
"""
from __future__ import annotations

from typing import Iterable, Optional, Union
from aperturedb.ServerCompatibility import (VECTOR_ENGINES, descriptor_selector, is_legacy,
                                            vector_index, vector_kind)


def engines_object(engine: Union[str, Iterable[str], None]) -> dict:
    """
    The ``engines`` configuration object for engine names, with default settings.

    An empty selection maps to IVF, the default engine.
    """
    names = [engine] if isinstance(engine, str) else list(engine or [])
    if not names:
        names = ["IVF"]
    return {vector_kind(name): {} for name in names}


def select_engine(configured) -> Optional[str]:
    """
    Select the default search engine from engine names or a settings mapping.
    """
    if isinstance(configured, (list, tuple)):
        configured = {vector_kind(name): {} for name in configured}
    if isinstance(configured, dict):
        return next((name for key, name in VECTOR_ENGINES.items()
                     if isinstance(configured.get(key), dict)), None)
    return None


def knn_options(max_exact_scan=None, filtered_knn=None, *, legacy=False):
    """Serialize explicit per-search options, including zero and false."""
    if legacy and max_exact_scan is not None:
        raise ValueError("max_exact_scan requires ApertureDB 1.0")
    return {key: value for key, value in (("max_exact_scan", max_exact_scan),
                                          ("filtered_knn", filtered_knn)) if value is not None}


def descriptor_search(client, class_name, engine=None, metric=None, *,
                      max_exact_scan=None, filtered_knn=None):
    """Build a search selector from the class's native vector index."""
    legacy = is_legacy(client)
    options = knn_options(max_exact_scan, filtered_knn, legacy=legacy)
    definition = vector_index(client, class_name, engine, metric)
    selected = VECTOR_ENGINES[definition["kind"]]
    metrics = definition["params"]["metric"]
    if isinstance(metrics, str):
        metrics = [metrics]
    return {**descriptor_selector(class_name, legacy=legacy), "engine": selected,
            "metric": metric or metrics[0], **options}
