"""Build SDK commands for the connected server. Raw user queries are left intact."""
from copy import deepcopy

from aperturedb import _protocol_v1
from aperturedb.CommonLibrary import execute_query


OBJECT_TYPES = {
    "Entity": "entity", "Blob": "blob", "Image": "image", "Video": "video",
    "Descriptor": "descriptor", "Frame": "frame", "Clip": "clip",
    "BoundingBox": "bounding_box", "Polygon": "polygon", "Connection": "connection",
}


def is_legacy(client):
    """ApertureDB 0.20 uses protocol 1. Offline builders target ApertureDB 1.0."""
    return getattr(client, "protocol_version", None) == _protocol_v1.VERSION


def descriptor_selector(class_name, *, legacy=False):
    return {"set" if legacy else "with_class": class_name}


# The iteration order is the default search preference among active indexes.
VECTOR_ENGINES = {"flat": "Flat", "ivf": "IVF",
                  "hnsw": "HNSW", "acorn": "ACORN"}


def vector_kind(engine):
    """Return the native index kind for a supported descriptor engine name."""
    kind = engine.lower() if isinstance(engine, str) else None
    if kind not in VECTOR_ENGINES:
        raise ValueError(
            f"Unsupported descriptor engine {engine!r}. Choose from {', '.join(VECTOR_ENGINES.values())}.")
    return kind


def vector_index_commands(name, dimensions, metric, engines, metadata=None, *, legacy=False):
    """Build a descriptor set or one vector index command per engine."""
    if not isinstance(name, str) or not name or (not legacy and name.startswith("_")):
        raise ValueError(
            "A descriptor class must have a nonempty application name")
    if isinstance(dimensions, bool) or int(dimensions) != dimensions or dimensions <= 0:
        raise ValueError("Descriptor dimensions must be a positive integer")
    if not engines:
        raise ValueError("Select at least one descriptor index kind")
    for kind, settings in engines.items():
        if kind not in VECTOR_ENGINES or not isinstance(settings, dict):
            raise ValueError(
                "Invalid descriptor index configuration for " + str(kind))
        if {"dimensions", "metric", "engines"} & settings.keys():
            raise ValueError(
                "Engine settings must not override the vector definition")
    if legacy:
        params = {"name": name, "dimensions": int(dimensions), "metric": metric,
                  "engines": deepcopy(engines)}
        if metadata is not None:
            params["properties"] = deepcopy(metadata)
        return [{"AddDescriptorSet": params}]
    commands = []
    for kind, settings in engines.items():
        params = {"dimensions": int(dimensions),
                  "metric": metric, **deepcopy(settings)}
        definition = {"target": "descriptor", "class": name, "property": "_blob",
                      "kind": kind, "params": params}
        if metadata is not None:
            definition["metadata"] = deepcopy(metadata)
        commands.append({"CreateIndex": definition})
    return commands


def _search_kinds(engine):
    return (vector_kind(engine),) if engine is not None else VECTOR_ENGINES


def preferred_vector_index(indexes, engine=None, metric=None, *, include_disabled=False):
    """Prefer active indexes in engine order. Setup can also reuse a disabled definition."""
    return _select_index(indexes, _search_kinds(engine), metric, include_disabled)


def _select_index(indexes, kinds, metric, include_disabled=False):
    disabled = None
    for kind in kinds:
        for index in indexes:
            if index["kind"] != kind:
                continue
            metrics = index["params"]["metric"]
            if metric is None or (metric == metrics if isinstance(metrics, str) else metric in metrics):
                if not index.get("disabled"):
                    return index
                if include_disabled and disabled is None:
                    disabled = index
    return disabled


def descriptor_set_indexes(client, class_name=None):
    """Expose each configured 0.20 engine with the set's shared metrics and properties."""
    params = {"engines_format": "object", "results": {"all_properties": True}}
    if class_name is not None:
        params["with_name"] = class_name
    _, response, _ = execute_query(
        client, [{"FindDescriptorSet": params}], raise_on_error=True)
    indexes = []
    for row in response[0]["FindDescriptorSet"].get("entities") or []:
        metadata = {key: value for key,
                    value in row.items() if not key.startswith("_")}
        for kind, settings in row["_engines"].items():
            indexes.append({
                "target": "descriptor", "class": row["_name"], "property": "_blob",
                "kind": kind, "params": {"dimensions": row["_dimensions"],
                                         "metric": row["_metrics"], **settings},
                "metadata": metadata,
            })
    return indexes


def vector_index(client, class_name, engine=None, metric=None):
    """Read the matching engine and metric for a descriptor search."""
    kinds = _search_kinds(engine)
    if is_legacy(client):
        indexes = descriptor_set_indexes(client, class_name)
    else:
        _, response, _ = execute_query(client, [{"GetIndexes": {
            "target": "descriptor", "class": class_name, "property": "_blob",
        }}], raise_on_error=True)
        indexes = response[0]["GetIndexes"].get("indexes") or []
    index = _select_index(indexes, kinds, metric)
    if index is None:
        raise ValueError(
            "No matching vector index for descriptor class " + class_name)
    return index


def connection_selector(class_name, target, *, legacy=False):
    """Validate the connection selector required by the server's index commands."""
    if legacy:
        if target is not None or not isinstance(class_name, str) or not class_name:
            raise ValueError("Server 0.20 requires a connection class name")
        return {"class": class_name, "target": "connection"}
    if (not isinstance(class_name, dict) or set(class_name) != {"src", "connection", "dst"}
            or not isinstance(target, dict) or set(target) != {"src", "dst"}
            or not all(isinstance(value, str) and value for value in (*class_name.values(), *target.values()))):
        raise ValueError("Supply class_name with src, connection and dst class names "
                         "and target with src and dst endpoint types")
    return {"class": class_name, "target": target}


def schema_for_display(schema):
    """Adapt typed schema arrays to the SDK's display-only graph structure.

    Public get_schema() continues to return the server's original response.
    Type-qualified labels keep identically named application classes distinct.
    """
    if "entities" in schema or "connections" in schema:
        return schema
    result = deepcopy(schema)
    entities = {}
    for entry in result.get("nodes") or []:
        item = dict(entry)
        item["_target"] = entry["type"]
        item["_class"] = entry["class"]
        entities[f'{entry["type"]}:{entry["class"]}'] = item
    connections = {}
    for entry in result.get("edges") or []:
        item = dict(entry)
        item["_target"] = "connection"
        classes = entry["class"]
        item["_class"] = classes["connection"]
        item["src"] = f'{entry["target"]["src"]}:{classes["src"]}'
        item["dst"] = f'{entry["target"]["dst"]}:{classes["dst"]}'
        connections.setdefault(classes["connection"], []).append(item)
    result["entities"] = {"returned": len(entities), "classes": entities}
    result["connections"] = {"returned": len(
        connections), "classes": connections}
    return result
