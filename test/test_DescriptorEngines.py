import json
from unittest.mock import MagicMock, patch

import pytest

from aperturedb.DescriptorEngines import engines_object, select_engine
from aperturedb.DescriptorSetDataCSV import DescriptorSetDataCSV
from aperturedb.Descriptors import Descriptors
from aperturedb.Query import ObjectType, Query
from aperturedb.Utils import Utils


@pytest.mark.parametrize("engine, expected", [
    ("HNSW", {"hnsw": {}}),
    (["Flat", "HNSW"], {"flat": {}, "hnsw": {}}),
    (["ivf"], {"ivf": {}}),
    ([], {"ivf": {}}),
])
def test_engines_object(engine, expected):
    assert engines_object(engine) == expected


@pytest.mark.parametrize("configured, expected", [
    (["HNSW", "Flat"], "Flat"),
    (["HNSW", "IVF"], "IVF"),
    (["hnsw"], "HNSW"),
    ({"hnsw": {"M": 16}, "ivf": {}}, "IVF"),
    ({"acorn": {"lazy_indexing": False}}, "ACORN"),
    ({"hnsw": None}, None),
    ([], None),
    (None, None),
])
def test_select_engine_reads_both_engine_forms(configured, expected):
    assert select_engine(configured) == expected


@pytest.mark.parametrize("name", ["FaissFlat", "FaissIVFFlat", "FaissHNSWFlat", "unknown", ""])
@pytest.mark.parametrize("version", [1, 4])
def test_unsupported_engine_fails_at_creation_and_search(name, version):
    client = MagicMock(protocol_version=version)
    client.clone.return_value = client
    utils = Utils(client)
    with patch.object(utils, "execute") as execute:
        with pytest.raises(ValueError, match="Unsupported descriptor engine"):
            utils.add_descriptorset("faces", 4, engine=name)
        with pytest.raises(ValueError, match="Unsupported descriptor engine"):
            utils.create_vector_index("faces", 4, engines=["Flat", name])
        with pytest.raises(ValueError, match="Invalid descriptor index configuration"):
            utils.create_vector_index("faces", 4, engines={name: {}})
        execute.assert_not_called()
    with pytest.raises(ValueError, match="Unsupported descriptor engine"):
        Descriptors(client).find_similar("faces", [0.0], 1, engine=name)
    with pytest.raises(ValueError, match="Unsupported descriptor engine"):
        Query.spec(set="faces", vector=[0.0], k_neighbors=1,
                   engine=name, metric="CS").query()
    with pytest.raises(ValueError, match="Unsupported descriptor engine"):
        select_engine([name])
    client.query.assert_not_called()


@pytest.mark.parametrize("name, version", [
    ("Flat", 1), ("IVF", 1), ("HNSW", 1),
    ("Flat", 4), ("IVF", 4), ("HNSW", 4), ("ACORN", 4),
])
def test_supported_engine_round_trips_through_index_and_search(name, version):
    client = MagicMock(protocol_version=version)
    client.clone.return_value = client
    utils = Utils(client)
    with patch.object(utils, "execute") as execute:
        assert utils.add_descriptorset("faces", 1, engine=name)
    command = execute.call_args.args[0][0]
    if version == 1:
        engines = command["AddDescriptorSet"]["engines"]
        assert engines == {name.lower(): {}}
        client.query.return_value = ([{"FindDescriptorSet": {
            "status": 0, "entities": [{"_name": "faces", "_dimensions": 1,
                                       "_metrics": ["CS"], "_engines": engines}]}}], [])
    else:
        index = command["CreateIndex"]
        assert index["kind"] == name.lower()
        client.query.return_value = (
            [{"GetIndexes": {"status": 0, "indexes": [index]}}], [])
    query = Query.spec(set="faces", k_neighbors=1, vector=[1.0],
                       engine=name.lower(), metric="CS")
    for db in (client, None):
        params = query.query(client=db)[0][0]["FindDescriptor"]
        assert params["engine"] == name
        selector = "set" if db is not None and version == 1 else "with_class"
        assert params[selector] == "faces"


def test_add_descriptorset_creates_one_index_per_engine():
    utils = Utils(MagicMock())
    with patch.object(utils, "execute", return_value=([], [])) as execute:
        assert utils.add_descriptorset("faces", 4, engine=["Flat", "HNSW"])
    commands = [item["CreateIndex"] for item in execute.call_args.args[0]]
    assert [command["kind"] for command in commands] == ["flat", "hnsw"]
    assert all(command["class"] == "faces" for command in commands)


@pytest.mark.parametrize("engine, metric, expected", [
    (None, None, ("Flat", "L2")), ("HNSW", None, ("HNSW", "CS")),
    (None, "CS", ("HNSW", "CS"))])
def test_find_similar_names_the_engine_and_metric(engine, metric, expected):
    client = MagicMock()
    client.query.return_value = ([{"GetIndexes": {"status": 0, "indexes": [
        {"kind": "hnsw", "params": {"metric": ["CS"]}},
        {"kind": "flat", "params": {"metric": "L2"}}]}}], [])
    descriptors = Descriptors(client)
    with patch("aperturedb.Descriptors.execute_query",
               return_value=(0, [{"FindDescriptor": {"entities": []}}], [])) as run:
        descriptors.find_similar("faces", [0.0, 1.0], 3,
                                 engine=engine, metric=metric)
    command = run.call_args.args[1][0]["FindDescriptor"]
    assert (command["engine"], command["metric"]) == expected
    assert command["with_class"] == "faces" and "set" not in command


@pytest.mark.parametrize("engine, options", [
    ("ACORN", {}), ("ACORN", {"max_exact_scan": 0}),
    ("ACORN", {"max_exact_scan": 100, "filtered_knn": False}),
    ("HNSW", {"max_exact_scan": 100, "filtered_knn": True}),
])
def test_knn_search_helpers_preserve_query_options(engine, options):
    client = MagicMock()
    client.query.return_value = ([{"GetIndexes": {"status": 0, "indexes": [
        {"kind": engine.lower(), "params": {"metric": "L2"}}]}}], [])
    descriptors = Descriptors(client)
    with patch("aperturedb.Descriptors.execute_query",
               return_value=(0, [{"FindDescriptor": {"entities": []}}], [])) as run:
        descriptors.find_similar(
            "faces", [0.0, 1.0], 3, engine=engine, **options)
    command = run.call_args.args[1][0]["FindDescriptor"]
    spec = Query.spec(set="faces", vector=[0.0, 1.0], k_neighbors=3,
                      engine=engine, metric="L2", **options)
    spec.db_object = ObjectType.DESCRIPTOR
    built = spec.query(client=client)[0][0]["FindDescriptor"]
    for params in command, built:
        assert params["engine"] == engine and params["metric"] == "L2"
        assert {key: params[key] for key in (
            "max_exact_scan", "filtered_knn") if key in params} == options


def test_similar_image_limit_applies_only_to_the_knn_command():
    from aperturedb.Images import Images
    client = MagicMock()
    client.query.return_value = ([{"GetIndexes": {"status": 0, "indexes": [
        {"kind": "hnsw", "params": {"metric": "L2"}}]}}], [])
    images = Images(client, response=[{"_uniqueid": "source"}])
    responses = [(0, [], [bytes(8)]), (0, [{"FindDescriptor": {"entities": []}},
                                           {"FindImage": {"entities": {}}}], [])]
    with patch("aperturedb.Images.execute_query", side_effect=responses) as execute:
        images.get_similar_images("faces", 2, engine="HNSW", metric="L2",
                                  filtered_knn=True, max_exact_scan=0)
    lookup = execute.call_args_list[0].args[1][1]["FindDescriptor"]
    search = execute.call_args_list[1].args[1][0]["FindDescriptor"]
    assert "max_exact_scan" not in lookup and "filtered_knn" not in lookup
    assert search["max_exact_scan"] == 0 and search["filtered_knn"] is True


def test_sparql_forwards_knn_options():
    pytest.importorskip("rdflib")
    from aperturedb.SPARQL import SPARQL
    client = MagicMock()
    client.query.return_value = ([{"GetIndexes": {"status": 0, "indexes": [
        {"kind": "hnsw", "params": {"metric": "L2"}}]}}], [])
    schema = {"nodes": [{"type": "descriptor",
                         "class": "Faces", "properties": {}}], "edges": []}
    query = """SELECT ?d WHERE { ?d knn:similarTo [
        knn:set "Faces"; knn:k_neighbors 2; knn:engine "HNSW"; knn:metric "L2";
        knn:vector "[1.0,0.0]"; knn:filtered_knn true; knn:max_exact_scan 0] . }"""
    with patch("aperturedb.SPARQL.Utils.get_schema", return_value=schema), \
            patch("aperturedb.SPARQL.execute_query",
                  return_value=(0, [{"FindDescriptor": {"entities": []}}], [])) as execute:
        assert list(SPARQL(client).query(query)) == []
    command = execute.call_args.args[1][0]["FindDescriptor"]
    assert command["max_exact_scan"] == 0 and command["filtered_knn"] is True


def test_query_spec_sends_an_explicit_engine():
    query = Query.spec(set="faces", vector=[0.0], k_neighbors=2,
                       engine="HNSW", metric="CS")
    command = query.query()[0][0]
    params = next(iter(command.values()))
    assert params["k_neighbors"] == 2
    assert params["engine"] == "HNSW"
    with pytest.raises(ValueError, match="Pass client="):
        Query.spec(set="faces", k_neighbors=2).query()


def test_descriptorset_csv_creates_native_indexes(tmp_path):
    path = tmp_path / "sets.adb.csv"
    engines = json.dumps({"hnsw": {"M": 16}})
    path.write_text('name,dimensions,engines,metric\n'
                    f'faces,4,"{engines.replace(chr(34), chr(34) * 2)}",L2\n')
    query, _ = DescriptorSetDataCSV(str(path)).getitem(0)
    assert query == [{"CreateIndex": {
        "target": "descriptor", "class": "faces", "property": "_blob",
        "kind": "hnsw", "params": {"dimensions": 4, "metric": "L2", "M": 16},
        "metadata": {}}}]

    names = tmp_path / "names.adb.csv"
    names.write_text('name,dimensions,engine,metric\n'
                     'faces,4,HNSW,L2\n'
                     'cars,4,"[\'Flat\', \'IVF\']",L2\n')
    data = DescriptorSetDataCSV(str(names))
    for idx, expected in enumerate([["hnsw"], ["flat", "ivf"]]):
        commands = data.getitem(idx)[0]
        assert [command["CreateIndex"]["kind"]
                for command in commands] == expected
