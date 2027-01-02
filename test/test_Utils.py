from unittest.mock import patch, MagicMock
import io
import json
import pytest
from aperturedb.Utils import Utils


class TestUtils():

    def test_remove_all_objects(self, utils):
        assert utils.remove_all_objects() == True, \
            "Failed to remove all objects"

    def test_remove_all_indexes(self, utils):
        assert utils.remove_all_indexes() == True, \
            "Failed to remove all indexes"

    def test_get_descriptorset_list(self, utils):
        assert utils.get_descriptorset_list() == []

    def test_vector_index_uses_literal_class_name(self, utils):
        classes = {"Features": 3, "descriptor:Features": 5}
        for name, dimensions in classes.items():
            assert utils.create_vector_index(name, dimensions, kind="flat")
        for name, dimensions in classes.items():
            indexes = utils.get_vector_indexes(name)
            assert [(i["class"], i["params"]["dimensions"])
                    for i in indexes] == [(name, dimensions)]

    def test_censor_tokens(self):
        from aperturedb.LoggingUtils import censor_tokens

        # Normal response (no auth)
        response = [{"FindImage": {"status": 0}}]
        assert censor_tokens(response) == response

        # Auth response with tokens
        response = [{
            "Authenticate": {
                "status": 0,
                "session_token": "adbs_1234567890abcdef",
                "refresh_token": "adbr_abcdef1234567890",
                "other_field": "visible"
            }
        }]
        censored = censor_tokens(response)
        assert censored[0]["Authenticate"]["session_token"] == "adbs_1234...cdef"
        assert censored[0]["Authenticate"]["refresh_token"] == "adbr_abcd...7890"
        assert censored[0]["Authenticate"]["other_field"] == "visible"

        # Short tokens
        response = [{
            "Authenticate": {
                "status": 0,
                "session_token": "adbs_1234",
                "refresh_token": "short"
            }
        }]
        censored = censor_tokens(response)
        assert censored[0]["Authenticate"]["session_token"] == "adbs_..."
        assert censored[0]["Authenticate"]["refresh_token"] == "..."

        # RefreshToken command
        response = [{
            "RefreshToken": {
                "status": 0,
                "session_token": "adbs_longertokentest"
            }
        }]
        censored = censor_tokens(response)
        assert censored[0]["RefreshToken"]["session_token"] == "adbs_long...test"


def typed_schema(name_property, since_property):
    """A GetSchema reply with one entity class and two same-named connections."""
    return {
        "nodes": [
            {"type": "entity", "class": "Person", "matched": 10,
             "properties": {"name": name_property}},
            {"type": "image", "class": "Person", "matched": 2,
             "properties": {}},
        ],
        "edges": [
            {"class": {"src": "Person", "connection": "Knows", "dst": "Person"},
             "target": {"src": "entity", "dst": "entity"}, "matched": 5,
             "properties": {"since": since_property}},
            {"class": {"src": "Person", "connection": "Knows", "dst": "Person"},
             "target": {"src": "entity", "dst": "image"}, "matched": 3,
             "properties": {}},
        ],
    }


class TestUtilsSummaryNormalization():

    def test_summary_lists_typed_classes_and_connections(self, capsys):
        # We don't use the 'utils' fixture because it requires a live DB connection
        utils = Utils(MagicMock())
        mock_status = json.dumps(
            [{"GetStatus": {"version": "1.0", "status": "OK", "info": ""}}])
        with patch.object(utils, 'get_schema', return_value=typed_schema(
                [10, True, "string"], [4, False, "date"])), \
                patch.object(utils, 'status', return_value=mock_status):
            utils.summary()
        output = capsys.readouterr().out
        assert "◆ entity:Person" in output
        assert "▣ image:Person" in output
        assert output.count("⟶ Knows") == 2
        assert "entity:Person ====> entity:Person" in output
        assert "entity:Person ====> image:Person" in output

    def test_summary_omits_unsupported_symbols(self):
        utils = Utils(MagicMock())
        output = io.TextIOWrapper(io.BytesIO(), encoding="ascii")
        with patch("sys.stdout", output):
            utils._object_summary(
                "entity:Person", {"matched": 10, "properties": None})
        output.seek(0)
        assert output.readline().strip() == "entity:Person"
        assert output.readline().strip() == "Total elements: 10"

    def test_summary_property_object_form(self, capsys):
        utils = Utils(MagicMock())
        schema = typed_schema({"count": 10, "type": "string"},
                              {"count": 4, "type": "date"})
        schema["nodes"][0]["properties"]["id"] = {
            "count": 10, "type": "number"}
        mock_status = json.dumps(
            [{"GetStatus": {"version": "1.0", "status": "OK", "info": ""}}])
        indexes = [{"target": "entity", "class": "Person", "property": "name",
                    "kind": "ordered", "params": {}}]

        with patch.object(utils, 'get_schema', return_value=schema), \
                patch.object(utils, 'status', return_value=mock_status), \
                patch.object(utils, 'get_indexes', return_value=indexes) as get_indexes:
            utils.summary()

        get_indexes.assert_called_once()
        lines = capsys.readouterr().out.splitlines()
        name_line = next(l for l in lines if "| name" in l)
        id_line = next(l for l in lines if "| id" in l)
        since_line = next(l for l in lines if "| since" in l)
        assert name_line.startswith("I ")
        assert id_line.startswith("  !")
        assert since_line.startswith("  !") and "4" in since_line


class TestUtilsResponseShapes():

    def test_property_info(self):
        assert Utils._property_info([3, True, "string"]) == (3, True, "string")
        assert Utils._property_info(
            {"count": 3, "type": "string"}) == (3, None, "string")
        assert Utils._property_info(
            {"count": 3, "indexed": False, "type": "number"}) == (3, False, "number")

    def test_parse_indexes_nested(self):
        indexes = {
            "entity": {
                "Person": {
                    "name": [
                        {"kind": "ordered", "params": {"text": "case_sensitive"},
                         "version": 1, "type_versions": []},
                        {"kind": "trigram", "params": {"text": "dual_case"},
                         "version": 1, "type_versions": []}
                    ]
                }
            },
            "connection": {
                "Knows": {"since": [{"kind": "ordered", "params": {}}]}
            }
        }
        assert Utils._parse_indexes(indexes) == [
            {"target": "entity", "class": "Person", "property": "name",
             "kind": "ordered", "params": {"text": "case_sensitive"}},
            {"target": "entity", "class": "Person", "property": "name",
             "kind": "trigram", "params": {"text": "dual_case"}},
            {"target": "connection", "class": "Knows", "property": "since",
             "kind": "ordered", "params": {}},
        ]
        assert Utils._parse_indexes({}) == []

    def test_parse_indexes_flat(self):
        indexes = [{"index_type": "entity", "class": "Person",
                    "property_key": "name", "kind": "ordered", "params": {}}]
        assert Utils._parse_indexes(indexes) == [
            {"target": "entity", "class": "Person", "property": "name",
             "kind": "ordered", "params": {}}]

    def test_get_indexed_props(self):
        utils = Utils(MagicMock())
        indexes = [
            {"target": "entity", "class": "_Image", "property": "a",
             "kind": "ordered", "params": {}},
            {"target": "entity", "class": "_Image", "property": "a",
             "kind": "trigram", "params": {}},
            {"target": "entity", "class": "_Image", "property": "b",
             "kind": "ordered", "params": {}},
        ]
        with patch.object(utils, 'get_indexes', return_value=indexes) as get_indexes:
            assert utils.get_indexed_props("_Image") == ["a", "b"]
        get_indexes.assert_called_once_with(
            target="entity", class_name="_Image")


class TestUtilsIndexCleanup():

    def test_remove_all_indexes_removes_every_definition(self):
        utils = Utils(MagicMock())
        entity = {"target": "entity", "class": "Person",
                  "property": "name", "kind": "ordered"}
        vector = {"target": "descriptor", "class": "Faces",
                  "property": "_blob", "kind": "hnsw"}
        indexes = [entity, vector]

        def execute(query):
            for command in query:
                indexes.remove(command["RemoveIndex"])
            return [], []

        with patch.object(utils, 'get_indexes', side_effect=lambda: list(indexes)), \
                patch.object(utils, 'execute', side_effect=execute) as query:
            assert utils.remove_all_indexes()

        assert indexes == []
        query.assert_called_once_with([
            {"RemoveIndex": entity}, {"RemoveIndex": vector}])

    def test_cleanup_detects_remaining_index(self):
        utils = Utils(MagicMock())
        index = {"target": "entity", "class": "Person",
                 "property": "name", "kind": "trigram"}
        with patch.object(utils, 'get_indexes', return_value=[index]), \
                patch.object(utils, 'execute', return_value=([], [])):
            assert not utils.remove_all_indexes()

    def test_descriptor_cleanup_removes_each_vector_class(self):
        utils = Utils(MagicMock())
        with patch.object(utils, 'get_descriptorset_list', return_value=["Faces", "Text"]), \
                patch.object(utils, 'remove_descriptorset', return_value=True) as remove:
            assert utils.remove_all_descriptorsets()
        assert [call.args for call in remove.call_args_list] == [
            ("Faces",), ("Text",)]


@pytest.mark.parametrize("property_form", ["array", "object"])
@pytest.mark.parametrize("consumer", ["summary", "visualize_schema"])
def test_schema_consumers_support_both_property_forms(
        property_form, consumer, capsys):
    if consumer == "visualize_schema":
        pytest.importorskip("graphviz")
    utils = Utils(MagicMock())
    if property_form == "array":
        name = [10, True, "string"]
        since = [4, False, "date"]
    else:
        name = {"count": 10, "type": "string"}
        since = {"count": 4, "type": "date"}
    schema = typed_schema(name, since)
    requests = []

    def execute(query):
        requests.append(query)
        if query == [{"GetSchema": {}}]:
            return [{"GetSchema": schema}], []
        assert query == [{"GetIndexes": {}}]
        return [{"GetIndexes": {"indexes": {"entity": {"Person": {
            "name": [{"kind": "ordered", "params": {}}]}}}}}], []

    status = json.dumps([{"GetStatus": {
        "version": "1.0.0", "status": 0, "info": ""}}])
    with patch.object(utils, 'execute', side_effect=execute), \
            patch.object(utils, 'status', return_value=status):
        result = getattr(utils, consumer)()

    if consumer == "summary":
        lines = capsys.readouterr().out.splitlines()
        assert next(line for line in lines if "| name" in line).startswith("I ")
        since_line = next(line for line in lines if "| since" in line)
        assert since_line.startswith("  !") and "(80%)" in since_line
    else:
        assert "Indexed, string" in result.source
        assert "Unindexed, date" in result.source
        assert "◆ <B>entity:Person</B>" in result.source
        assert "▣ <B>image:Person</B>" in result.source
        assert result.source.count("⟶ <B>Knows</B>") == 2
        # Typed classes use generated node IDs: entity:Person is node0.
        assert "node0:connection0 -> node0" in result.source
        assert "node0:connection1 -> node1" in result.source
    assert requests.count([{"GetSchema": {}}]) == 1
    assert requests.count([{"GetIndexes": {}}]) == (property_form == "object")


def test_index_requests_use_current_selectors_and_explicit_kind():
    utils = Utils(MagicMock())
    params = {"target": "entity", "class": "Person",
              "property": "name", "kind": "ordered"}
    with patch.object(utils, 'get_indexes', return_value=[]), \
            patch.object(utils, 'execute', return_value=([], [])) as execute:
        assert utils.create_entity_index("Person", "name")
        assert utils.remove_entity_index("Person", "name")
    assert [call.args[0] for call in execute.call_args_list] == [
        [{"CreateIndex": params}], [{"RemoveIndex": params}]]


def test_create_index_accepts_an_existing_index():
    utils = Utils(MagicMock())
    existing = [{"target": "entity", "class": "Person", "property": "name",
                 "kind": "ordered", "params": {}}]
    with patch.object(utils, 'get_indexes', return_value=existing) as get_indexes, \
            patch.object(utils, 'execute') as execute:
        assert utils.create_entity_index("Person", "name")
    get_indexes.assert_called_once_with("entity", "Person", "name", "ordered")
    execute.assert_not_called()


def test_create_index_accepts_an_index_created_concurrently():
    utils = Utils(MagicMock())
    with patch.object(utils, 'get_indexes', side_effect=[[], [{"kind": "ordered"}]]), \
            patch.object(utils, 'execute', side_effect=Exception("query failed with result -1")):
        assert utils.create_entity_index("Person", "name")


def test_create_index_reports_other_failures():
    utils = Utils(MagicMock())
    with patch.object(utils, 'get_indexes', return_value=[]), \
            patch.object(utils, 'execute', side_effect=Exception("query failed with result -1")):
        assert not utils.create_entity_index("Person", "name")


@pytest.mark.parametrize("schema", [
    {"nodes": [{"type": "entity", "class": "Person", "matched": 1, "properties": None}],
     "edges": None},
    {"nodes": None, "edges": None},
], ids=["no connections", "no classes"])
def test_visualize_schema_without_classes_of_a_kind(schema):
    pytest.importorskip("graphviz")
    utils = Utils(MagicMock())

    def execute(query):
        if query == [{"GetSchema": {}}]:
            return [{"GetSchema": schema}], []
        return [{"GetIndexes": {"indexes": {}}}], []

    status = json.dumps([{"GetStatus": {
        "version": "1.0.0", "status": 0, "info": ""}}])
    with patch.object(utils, 'execute', side_effect=execute), \
            patch.object(utils, 'status', return_value=status):
        result = utils.visualize_schema()
    assert ("Person" in result.source) == (schema["nodes"] is not None)


@pytest.mark.parametrize("method, command", [
    ("count_images", "FindImage"),
    ("count_bboxes", "FindBoundingBox"),
    ("count_entities", "FindEntity"),
    ("count_connections", "FindConnection"),
])
def test_count_requests_use_inequality(method, command):
    utils = Utils(MagicMock())
    with patch.object(utils, 'execute', return_value=(
            [{command: {"count": 3}}], [])) as execute:
        kwargs = {"constraints": {"age": ["!=", 20]}}
        if method in ("count_entities", "count_connections"):
            kwargs["connections_class" if method ==
                   "count_connections" else "entity_class"] = "Person"
        assert getattr(utils, method)(**kwargs) == 3
    call = execute.call_args
    query = call.kwargs.get("query", call.args[0] if call.args else None)
    assert query[0][command]["constraints"] == ["$age", "!=", 20]
