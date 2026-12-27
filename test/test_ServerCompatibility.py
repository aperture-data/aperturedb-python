"""Command helpers for both supported server protocols, without a database."""
from unittest.mock import MagicMock, patch

import pytest

from aperturedb.DataModels import DescriptorDataModel, DescriptorSetDataModel, ImageDataModel
from aperturedb.DescriptorEngines import descriptor_search
from aperturedb.Entities import Entities
from aperturedb.Query import ObjectType, Query, generate_add_query
from aperturedb.QueryError import QueryError
from aperturedb.Descriptors import Descriptors
from aperturedb.ServerCompatibility import descriptor_selector, schema_for_display
from aperturedb.Utils import Utils
from aperturedb.types import QueryResults


def client():
    result = MagicMock()
    result.clone.return_value = result
    result.last_query_ok.return_value = True
    return result


@pytest.mark.parametrize("selector", ["Person", "entity:Person"])
@pytest.mark.parametrize("version", [1, 4])
def test_custom_entity_adjacency_preserves_source_and_empty_groups(selector, version):
    db = client()
    db.protocol_version = version
    people = [{"_uniqueid": "p1"}, {"_uniqueid": "p2"}]
    pets = [{"_uniqueid": "pet1", "name": "Toby"}]
    db.query.side_effect = [
        ([{"FindEntity": {"status": 0, "entities": people}}], []),
        ([{"FindEntity": {"status": 0, "returned": 1}},
          {"FindEntity": {"status": 0, "entities": pets}}], []),
        ([{"FindEntity": {"status": 0, "returned": 1}},
          {"FindEntity": {"status": 0, "returned": 0}}], [])]
    sources = Entities.retrieve(db, Query.spec(with_class=selector))
    groups = sources.get_connected_entities("Pet")
    assert [list(group) for group in groups] == [pets, []]
    for call, row in zip(db.query.call_args_list[1:], people):
        source, destination = call.args[0]
        assert source["FindEntity"]["with_class"] == "Person"
        assert source["FindEntity"]["constraints"] == [
            "$_uniqueid", "==", row["_uniqueid"]]
        assert destination["FindEntity"]["with_class"] == "Pet"
        assert destination["FindEntity"]["is_connected_to"] == {"ref": 1}


def test_grouped_query_skips_sources_without_neighbors():
    db = client()
    people = [{"_uniqueid": "p1"}, {"_uniqueid": "p2"}]
    pets = [{"_uniqueid": "pet1"}]
    db.query.return_value = ([
        {"FindEntity": {"status": 0, "entities": people}},
        {"FindEntity": {"status": 0, "entities": {"p2": pets}}}], [])
    spec = Query.spec(with_class="Person").connected_to(
        Query.spec(with_class="Pet", group_by_src=True))
    assert list(Entities.retrieve(db, spec)) == pets


def test_empty_source_collection_has_no_adjacency_queries():
    db = client()
    db.query.return_value = (
        [{"FindEntity": {"status": 0, "returned": 0}}], [])
    sources = Entities.retrieve(db, Query.spec(with_class="Person"))
    assert sources.get_connected_entities("Pet") == []
    db.query.assert_called_once()


def test_descriptor_selector_names_the_class():
    assert descriptor_selector("Faces") == {"with_class": "Faces"}


def test_modern_search_uses_vector_definition_and_explicit_metric():
    db = client()
    db.query.return_value = ([{"GetIndexes": {"status": 0, "indexes": [{
        "kind": "hnsw", "params": {"metric": ["CS"]}
    }, {
        "kind": "flat", "params": {"metric": ["L2"]}
    }]}}], [])
    assert descriptor_search(db, "Faces") == {
        "with_class": "Faces", "engine": "Flat", "metric": "L2"}
    assert descriptor_search(db, "Faces", "HNSW", "CS") == {
        "with_class": "Faces", "engine": "HNSW", "metric": "CS"}
    assert all(list(call.args[0][0]) == ["GetIndexes"]
               for call in db.query.call_args_list)


def test_vector_search_selects_only_active_indexes():
    db = client()
    definition = {"target": "descriptor", "class": "Faces", "property": "_blob",
                  "params": {"dimensions": 8, "metric": ["L2"]}}
    indexes = [{**definition, "kind": "flat", "disabled": True},
               {**definition, "kind": "hnsw", "disabled": False}]
    db.query.return_value = (
        [{"GetIndexes": {"status": 0, "indexes": indexes}}], [])
    assert Utils(db).get_vector_indexes("Faces") == indexes
    assert descriptor_search(db, "Faces")["engine"] == "HNSW"
    with pytest.raises(ValueError, match="No matching vector index"):
        descriptor_search(db, "Faces", "Flat")
    indexes[1]["disabled"] = True
    with pytest.raises(ValueError, match="No matching vector index"):
        descriptor_search(db, "Faces")


def test_vector_creation_preserves_metadata_and_engine_settings():
    utils = Utils(client())
    engines = {"hnsw": {"M": 24, "lazy_indexing": True}}
    with patch.object(utils, "execute", return_value=([], [])) as execute:
        assert utils.create_vector_index("Faces", 8, ["L2", "CS"], engines,
                                         {"model": "v1"})
    body = execute.call_args.args[0][0]["CreateIndex"]
    assert body == {"target": "descriptor", "class": "Faces", "property": "_blob",
                    "kind": "hnsw", "params": {"dimensions": 8, "metric": ["L2", "CS"],
                                               "M": 24, "lazy_indexing": True},
                    "metadata": {"model": "v1"}}


def test_kind_and_params_select_one_index():
    utils = Utils(client())
    with patch.object(utils, "execute") as execute:
        assert utils.create_vector_index(
            "Faces", 8, kind="ivf", params={"nlist": 32})
    [command] = execute.call_args.args[0]
    assert command["CreateIndex"]["kind"] == "ivf"
    assert command["CreateIndex"]["params"] == {
        "metric": "CS", "dimensions": 8, "nlist": 32}


def test_configured_engines_create_separate_indexes_in_one_query():
    utils = Utils(client())
    with patch.object(utils, "execute") as execute:
        assert utils.create_vector_index(
            "Faces", 8, engines={"flat": {}, "ivf": {"nprobe": 2}})
    commands = [item["CreateIndex"] for item in execute.call_args.args[0]]
    assert [index["kind"] for index in commands] == ["flat", "ivf"]
    assert "nprobe" not in commands[0]["params"]
    assert commands[1]["params"]["nprobe"] == 2


def test_add_descriptorset_creates_a_native_vector_index():
    utils = Utils(client())
    with patch.object(utils, "execute", return_value=([], [])) as execute:
        assert utils.add_descriptorset(
            "Faces", 8, engine=["Flat"], properties={"model": "v1"})
    assert execute.call_args.args[0][0]["CreateIndex"]["metadata"] == {
        "model": "v1"}


def test_modern_descriptor_class_listing_and_count():
    utils = Utils(client())
    with patch.object(utils, "get_indexes", return_value=[{"class": "Faces", "kind": "flat"}, {"class": "Faces", "kind": "hnsw"}, {"class": "Text", "kind": "ivf"}]):
        assert utils.get_descriptorset_list() == ["Faces", "Text"]
        assert utils.count_descriptorsets() == 2
    with patch.object(utils, "execute", return_value=([{"FindDescriptor": {"count": 11}}], [])) as run:
        assert utils.count_descriptors_in_set("Faces") == 11
    assert run.call_args.args[0] == [{"FindDescriptor": {
        "with_class": "Faces", "results": {"count": True}}}]


@pytest.mark.parametrize("state", [{"disabled": False, "stats": {}}, {"disabled": True}])
def test_descriptor_removal_requires_retirement_in_the_deleting_transaction(state):
    db = client()
    definition = {"target": "descriptor", "class": "Faces",
                  "property": "_blob", "kind": "flat"}
    db.query.side_effect = [
        ([{"GetIndexes": {"status": 0, "indexes": [
            {**definition, "params": {"dimensions": 8}, **state},
            {**definition, "class": "Other"},
        ]}}], []),
        ([{"DeleteDescriptor": {"status": 0}}, {"RemoveIndex": {"status": 0}}], []),
    ]
    assert Utils(db).remove_descriptorset("faces")
    assert [call.args[0] for call in db.query.call_args_list] == [
        [{"GetIndexes": {}}],
        [{"DeleteDescriptor": {"with_class": "faces", "require_class_retirement": True}},
         {"RemoveIndex": definition}],
    ]


def test_descriptor_removal_reports_a_failed_retirement_check():
    db = client()
    db.query.side_effect = [
        ([{"GetIndexes": {"status": 0, "indexes": []}}], []),
        (QueryResults([{"DeleteDescriptor": {"status": -1, "info": "Class is still referenced"}}],
                      {"version": 4, "status": 422, "outcome": "rolled_back",
                       "code": "invalid_command"}), []),
    ]
    db.last_query_ok.side_effect = [True, False]
    assert not Utils(db).remove_descriptorset("Faces")
    assert db.query.call_count == 2


def test_index_normalization_preserves_new_metadata_stats_and_endpoints():
    definition = {"target": "descriptor", "class": "Faces", "property": "_blob",
                  "kind": "flat", "params": {"dimensions": 8},
                  "metadata": {"model": "v1"}, "stats": {"generation": 3}}
    assert Utils._parse_indexes([definition]) == [definition]
    edge = {"target": {"src": "image", "dst": "entity"},
            "class": {"src": "Assets", "connection": "owns", "dst": "Customers"},
            "property": "id", "kind": "ordered", "params": {}}
    assert Utils._parse_indexes([edge]) == [edge]


def test_property_helpers_report_only_active_indexes():
    utils = Utils(client())
    definition = {"target": "entity", "class": "Person", "kind": "ordered"}
    indexes = [{**definition, "property": "id", "disabled": True},
               {**definition, "property": "name", "disabled": True},
               {**definition, "property": "name", "kind": "trigram", "disabled": False}]
    with patch.object(utils, "get_indexes", return_value=indexes):
        assert utils.get_indexed_props("Person") == ["name"]
        lookup = utils._indexed_lookup()
        assert not lookup("entity", "Person", "id")
        assert lookup("entity", "Person", "name")


def test_property_creation_does_not_count_disabled_indexes_as_success():
    utils = Utils(client())
    with patch.object(utils, "get_indexes", return_value=[{"disabled": True}]), \
            patch.object(utils, "execute", side_effect=Exception("Index conflict")):
        assert not utils.create_entity_index("Person", "id")
        classes = {"src": "People", "connection": "owns", "dst": "Assets"}
        target = {"src": "entity", "dst": "image"}
        assert not utils.create_connection_index(classes, "id", target=target)


def test_typed_index_helper_selects_native_object_type():
    utils = Utils(client())
    with patch.object(utils, "_has_index", return_value=False), \
            patch.object(utils, "execute", return_value=([], [])) as execute:
        assert utils.create_entity_index("image:Assets", "id")
    assert execute.call_args.args[0][0]["CreateIndex"] == {
        "target": "image", "class": "Assets", "property": "id", "kind": "ordered"}


def test_schema_display_keeps_same_named_classes_distinct_without_mutation():
    schema = {"status": 0, "nodes": [
        {"type": "image", "class": "Customers", "matched": 2, "properties": {}},
        {"type": "entity", "class": "Customers", "matched": 3, "properties": {}},
    ], "edges": [{"class": {"src": "Customers", "connection": "owns", "dst": "Customers"},
                  "target": {"src": "entity", "dst": "image"}, "matched": 2}]}
    displayed = schema_for_display(schema)
    assert set(displayed["entities"]["classes"]) == {
        "image:Customers", "entity:Customers"}
    assert displayed["connections"]["classes"]["owns"][0]["dst"] == "image:Customers"
    assert isinstance(schema["nodes"], list)


def test_descriptor_wrapper_sends_modern_search_and_leaves_input_vector_order():
    db = client()
    descriptors = Descriptors(db)
    with patch("aperturedb.Descriptors.descriptor_search", return_value={
        "with_class": "Faces", "engine": "Flat", "metric": "CS"}), \
            patch("aperturedb.Descriptors.execute_query", return_value=(
                0, [{"FindDescriptor": {"status": 0, "entities": []}}], [])) as run:
        descriptors.find_similar("Faces", [1.0, 2.0], 3)
    body = run.call_args.args[1][0]["FindDescriptor"]
    assert body["with_class"] == "Faces" and "set" not in body
    assert body["engine"] == "Flat" and body["metric"] == "CS"


def test_connection_metadata_uses_endpoint_object_targets():
    utils = Utils(client())
    with pytest.raises(ValueError, match="endpoint types"):
        utils.create_connection_index("owns", "id")
    classes = {"src": "People", "connection": "owns", "dst": "Assets"}
    target = {"src": "entity", "dst": "image"}
    with pytest.raises(ValueError, match="endpoint types"):
        utils.remove_connection_index(classes, "id", target={"src": "entity"})
    with patch.object(utils, "execute", return_value=([], [])) as run:
        assert utils.create_connection_index(classes, "id", target=target)
        assert utils.remove_connection_index(classes, "id", target=target)
    for call in run.call_args_list:
        body = next(iter(call.args[0][0].values()))
        assert body == {"target": {"src": "entity", "dst": "image"},
                        "class": {"src": "People", "connection": "owns", "dst": "Assets"},
                        "property": "id", "kind": "ordered"}


def test_descriptor_removal_targets_indexes_at_either_endpoint_once():
    utils = Utils(client())

    def index(src, dst, source_type="descriptor", destination_type="descriptor"):
        return {"class": {"src": src, "connection": "owns", "dst": dst},
                "target": {"src": source_type, "dst": destination_type},
                "property": "id", "kind": "ordered"}

    selected = [index("People", "Faces", source_type="entity"),
                index("Faces", "People", destination_type="entity"),
                index("Faces", "Faces")]
    unrelated = [index("Faces", "Other", source_type="entity"),
                 index("Other", "Faces", destination_type="image"),
                 {"target": "entity", "class": "Faces",
                  "property": "id", "kind": "ordered"}]
    with patch.object(utils, "get_indexes", return_value=selected + unrelated), \
            patch.object(utils, "execute") as run:
        assert utils.remove_descriptorset("Faces")
    run.assert_called_once()
    assert run.call_args.args[0] == [
        {"DeleteDescriptor": {"with_class": "Faces", "require_class_retirement": True}},
        *({"RemoveIndex": definition} for definition in selected),
    ]


def test_get_connection_indexes_maps_generic_filter_to_partial_endpoint_target():
    utils = Utils(client())
    with patch.object(utils, "execute", return_value=([{"GetIndexes": {"indexes": []}}], [])) as run:
        assert utils.get_indexes(target="connection", class_name="owns") == []
    assert run.call_args.args[0] == [
        {"GetIndexes": {"target": {}, "class": {"connection": "owns"}}}]


def test_partial_endpoint_filters_use_grouped_classes():
    utils = Utils(client())
    with patch.object(utils, "execute", return_value=([{"GetIndexes": {"indexes": []}}], [])) as run:
        utils.get_indexes(target={"dst": "image"},
                          class_name={"connection": "entity:owns", "src": "People"})
    assert run.call_args.args[0] == [{"GetIndexes": {
        "target": {"dst": "image"}, "class": {"connection": "entity:owns", "src": "People"}}}]


def test_missing_descriptor_class_removal_is_idempotent():
    utils = Utils(client())
    with patch.object(utils, "get_indexes", return_value=[]), \
            patch.object(utils, "execute") as run:
        assert utils.remove_descriptorset("Missing")
    run.assert_called_once_with([{"DeleteDescriptor": {
        "with_class": "Missing", "require_class_retirement": True}}], success_statuses=[0, 2])


def test_schema_diagram_uses_distinct_safe_node_ids_for_typed_classes():
    utils = Utils(client())
    schema = {"status": 0, "nodes": [
        {"type": "entity", "class": "Same", "matched": 1, "properties": {}},
        {"type": "image", "class": "Same", "matched": 1, "properties": {}},
    ], "edges": [{"class": {"src": "Same", "connection": "owns:part", "dst": "Same"},
                  "target": {"src": "entity", "dst": "image"}, "matched": 1, "properties": {}}]}
    with patch.object(utils, "get_schema", return_value=schema), \
            patch.object(utils, "get_indexes", return_value=[]):
        graph = utils.visualize_schema()
    assert "entity:Same" in graph.source and "image:Same" in graph.source
    assert "node0:connection0 -> node1" in graph.source


def test_connection_index_display_is_scoped_to_its_endpoint_categories():
    utils = Utils(client())
    classes = {"src": "People", "connection": "owns", "dst": "Assets"}
    definitions = [{"target": {"src": "entity", "dst": "image"},
                    "class": classes, "property": "id", "kind": "ordered"}]
    with patch.object(utils, "get_indexes", return_value=definitions) as run:
        lookup = utils._indexed_lookup()
        assert lookup({"src": "entity", "dst": "image"}, classes, "id")
        assert not lookup({"src": "entity", "dst": "video"}, classes, "id")
    run.assert_called_once()


@pytest.mark.parametrize("remaining,success", [(0, True), (1, False)])
def test_remove_all_native_objects_uses_valid_selectors_atomically(remaining, success):
    utils = Utils(client())
    definition = {"target": "descriptor", "class": "Faces",
                  "property": "_blob", "kind": "flat"}
    schema = {"nodes": [{"type": "blob", "class": "Files",
                         "matched": remaining}], "edges": []}

    def validate_deletions(query, **kwargs):
        deletes = {command: body for item in query for command, body in item.items()
                   if command.startswith("Delete")}
        assert set(deletes) == {"Delete" + name for name in (
            "Connection", "Image", "Video", "Blob", "Clip", "BoundingBox",
            "Polygon", "Frame", "Descriptor", "Entity")}
        # Native media delete validation rejects empty commands. Accept a real
        # selector so this regression fails before the fix even with no video.
        for name, body in deletes.items():
            if name != "DeleteConnection":
                assert body.get("constraints") or body.get(
                    "with_class") or body.get("ref"), name
        assert query[-1] == {"RemoveIndex": definition}
        assert kwargs["success_statuses"] == [0, 2]
        return [], []

    with patch.object(utils, "get_indexes", return_value=[definition]), \
            patch.object(utils, "get_schema", return_value=schema), \
            patch.object(utils, "execute", side_effect=validate_deletions) as run:
        assert utils.remove_all_objects() is success
    run.assert_called_once()


def test_schema_display_accepts_a_schema_without_classes():
    displayed = schema_for_display({"status": 0, "nodes": None, "edges": None})
    assert displayed["entities"] == {"returned": 0, "classes": {}}
    assert displayed["connections"] == {"returned": 0, "classes": {}}


def test_v1_descriptor_models_and_search_use_one_set_for_all_engines():
    db = client()
    db.protocol_version = 1
    engines = {"flat": {}, "hnsw": {"M": 16}}
    definition = DescriptorSetDataModel(
        name="Faces", dimensions=2, engines=engines, metric="CS")
    commands, _, _ = generate_add_query(definition, client=db)
    assert commands == [{"AddDescriptorSet": {
        "name": "Faces", "dimensions": 2, "metric": "CS",
        "engines": engines, "properties": {"id": definition.id}}}]
    descriptor = DescriptorDataModel(vector=[1., 0.], set=definition)
    commands, blobs, _ = generate_add_query(descriptor, client=db)
    add = commands[0]["AddDescriptor"]
    assert add["set"] == "Faces" and "class" not in add
    db.query.return_value = ([{"FindDescriptorSet": {
        "status": 0, "entities": [{"_name": "Faces", "_dimensions": 2,
                                   "_metrics": ["CS"], "_engines": engines}]}}], [])
    spec = Query.spec(with_class="descriptor:Faces",
                      vector=[1., 0.], k_neighbors=1)
    commands, inputs = spec.query(client=db)
    assert inputs == blobs
    find = commands[0]["FindDescriptor"]
    assert find["set"] == "Faces" and "with_class" not in find
    assert find["engine"] == "Flat" and find["metric"] == "CS"
    with pytest.raises(ValueError, match="max_exact_scan"):
        descriptor_search(db, "Faces", max_exact_scan=100)


def test_v1_media_models_and_queries_do_not_use_application_classes(tmp_path):
    db = client()
    db.protocol_version = 1
    filename = tmp_path / "image"
    filename.write_bytes(b"image contents")
    photo = ImageDataModel(url=str(filename))
    commands, blobs, _ = generate_add_query(photo, client=db)
    assert "class" not in commands[0]["AddImage"]
    assert blobs == [filename.read_bytes()]
    commands, blobs, _ = generate_add_query(
        photo, cached=[photo.id], client=db)
    assert "with_class" not in commands[0]["FindImage"] and not blobs
    spec = Query.spec(with_class="Photos")
    spec.db_object = ObjectType.IMAGE
    with pytest.raises(ValueError, match="application classes"):
        spec.query(client=db)


def test_v1_index_cleanup_preserves_descriptor_manager_indexes():
    db = client()
    db.protocol_version = 1
    utils = Utils(db)
    indexes = [{"target": "entity", "class": "_Descriptor", "property": "_set_name",
                "kind": "ordered"},
               {"target": "entity", "class": "_DescriptorSet", "property": "_name",
                "kind": "ordered"},
               {"target": "entity", "class": "_Descriptor", "property": "_create_txn",
                "kind": "ordered"}]
    user = {"target": "entity", "class": "_Descriptor",
            "property": "user_id", "kind": "ordered"}
    with patch.object(utils, "get_indexes", side_effect=[indexes + [user], indexes]), \
            patch.object(utils, "execute") as execute:
        assert utils.remove_all_indexes()
    execute.assert_called_once_with([{"RemoveIndex": user}])


@pytest.mark.parametrize("version,command", [(1, "UpdateUser"), (4, "AlterUser")])
def test_personal_token_commands(version, command):
    db = client()
    db.protocol_version = version
    utils = Utils(db)
    with patch.object(utils, "execute", return_value=([], [])) as execute:
        utils.assign_token("alice", "example")
        utils.remove_token("alice", "example")
    assert [call.args[0] for call in execute.call_args_list] == [
        [{command: {"username": "alice", key: ["example"]}}]
        for key in ("add_tokens", "remove_tokens")]


@pytest.mark.parametrize("method", ["assign_token", "remove_token"])
def test_personal_token_errors_retain_query_details(method):
    db = client()
    db.protocol_version = 4
    utils = Utils(db)
    failure = QueryError({"status": -1, "info": "Denied"})
    with patch.object(utils, "execute", side_effect=failure), pytest.raises(QueryError) as caught:
        getattr(utils, method)("alice", "example")
    assert caught.value is failure
