"""
Descriptor engine handling shared by the SDK helpers.

Each native descriptor index has one engine kind.
"""
from __future__ import annotations

import logging
from typing import Iterable, Optional, Union
from aperturedb.ServerCompatibility import descriptor_selector, is_legacy, vector_index

logger = logging.getLogger(__name__)

# A search that names no engine uses the first configured engine in this order.
ENGINE_ORDER = (("flat", "Flat"), ("ivf", "IVF"),
                ("hnsw", "HNSW"), ("acorn", "ACORN"))
_KEYS = {name: key for key, name in ENGINE_ORDER}
_KEYS.update({"FaissFlat": "flat", "FaissIVFFlat": "ivf",
              "FaissHNSWFlat": "hnsw"})


def engines_object(engine: Union[str, Iterable[str], None]) -> dict:
    """
    The ``engines`` configuration object for engine names, with default settings.

    An empty selection maps to IVF, the default engine.
    """
    names = [engine] if isinstance(engine, str) else list(engine or [])
    if not names:
        names = ["IVF"]
    return {_KEYS.get(name, name.lower()): {} for name in names}


def select_engine(configured) -> Optional[str]:
    """
    Select the default search engine from engine names or a settings mapping.
    """
    if isinstance(configured, (list, tuple)):
        keys = {_KEYS.get(name) for name in configured}
        return next((name for key, name in ENGINE_ORDER if key in keys), None)
    if isinstance(configured, dict):
        return next((name for key, name in ENGINE_ORDER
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
    selected = dict(ENGINE_ORDER)[definition["kind"]]
    metrics = definition["params"]["metric"]
    if isinstance(metrics, str):
        metrics = [metrics]
    return {**descriptor_selector(class_name, legacy=legacy), "engine": selected,
            "metric": metric or metrics[0], **options}
