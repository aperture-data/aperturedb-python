import json
from unittest.mock import MagicMock, patch

import pytest

from aperturedb.DescriptorEngines import (descriptorset_engine, engines_object,
                                          select_engine)
from aperturedb.DescriptorSetDataCSV import DescriptorSetDataCSV
from aperturedb.Descriptors import Descriptors
from aperturedb.Query import ObjectType, Query
from aperturedb.Utils import Utils


@pytest.mark.parametrize("engine, expected", [
    ("HNSW", {"hnsw": {}}),
    (["Flat", "HNSW"], {"flat": {}, "hnsw": {}}),
    (["FaissIVFFlat"], {"ivf": {}}),
    ([], {"ivf": {}}),
])
def test_engines_object(engine, expected):
    assert engines_object(engine) == expected


@pytest.mark.parametrize("configured, expected", [
    (["HNSW", "Flat"], "Flat"),
    (["HNSW", "IVF"], "IVF"),
    (["FaissHNSWFlat"], "HNSW"),
    ({"hnsw": {"M": 16}, "ivf": {}}, "IVF"),
    ({"acorn": {"lazy_indexing": False}}, "ACORN"),
    ({"hnsw": None}, None),
    ([], None),
    (None, None),
])
def test_select_engine_reads_both_engine_forms(configured, expected):
    assert select_engine(configured) == expected


def test_descriptorset_engine_reads_the_set_and_tolerates_failures():
    client = MagicMock()
    client.query.return_value = (
        [{"FindDescriptorSet": {"status": 0, "entities": [{"_engines": ["HNSW"]}]}}], [])
    assert descriptorset_engine(client, "faces") == "HNSW"
    client.query.assert_called_once_with(
        [{"FindDescriptorSet": {"with_name": "faces", "engines": True}}])
    client.query.return_value = (
        [{"FindDescriptorSet": {"status": 0, "returned": 0}}], [])
    assert descriptorset_engine(client, "missing") is None
    client.query.side_effect = Exception("connection lost")
    assert descriptorset_engine(client, "faces") is None


def test_add_descriptorset_sends_the_engines_object():
    utils = Utils(MagicMock())
    with patch.object(utils, "execute", return_value=([], [])) as execute:
        assert utils.add_descriptorset("faces", 4, engine=["Flat", "HNSW"])
    command = execute.call_args.args[0][0]["AddDescriptorSet"]
    assert command["engines"] == {"flat": {}, "hnsw": {}}
    assert "engine" not in command


@pytest.mark.parametrize("engine, resolved, expected", [
    (None, "HNSW", "HNSW"), ("Flat", "HNSW", "Flat"), (None, None, None)])
def test_find_similar_names_an_engine(engine, resolved, expected):
    descriptors = Descriptors(MagicMock())
    with patch("aperturedb.DescriptorEngines.descriptorset_engine", return_value=resolved), \
            patch("aperturedb.Descriptors.execute_query",
                  return_value=(0, [{"FindDescriptor": {"entities": []}}], [])) as run:
        descriptors.find_similar("faces", [0.0, 1.0], 3, engine=engine)
    command = run.call_args.args[1][0]["FindDescriptor"]
    assert command.get("engine") == expected


@pytest.mark.parametrize("engine, options", [
    ("ACORN", {}), ("ACORN", {"max_exact_scan": 0}),
    ("ACORN", {"max_exact_scan": 100, "filtered_knn": False}),
    ("HNSW", {"max_exact_scan": 100, "filtered_knn": True}),
])
def test_knn_search_helpers_preserve_query_options(engine, options):
    client = MagicMock()
    client.hello_version = 2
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


def test_legacy_knn_rejects_explicit_cap_and_preserves_filtered_knn():
    client = MagicMock()
    client.hello_version = 1
    with pytest.raises(ValueError, match="max_exact_scan requires ApertureDB 1.0"):
        Descriptors(client).find_similar(
            "faces", [0.0], 3, engine="ACORN", max_exact_scan=0)
    spec = Query.spec(set="faces", k_neighbors=2,
                      engine="HNSW", filtered_knn=True)
    spec.db_object = ObjectType.DESCRIPTOR
    params = spec.query(client=client)[0][0]["FindDescriptor"]
    assert params["filtered_knn"] is True and "max_exact_scan" not in params


def test_similar_image_limit_applies_only_to_the_knn_command():
    from aperturedb.Images import Images
    client = MagicMock()
    client.hello_version = 2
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
    client.hello_version = 2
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
    query = Query.spec(set="faces", vector=[0.0], k_neighbors=2, engine="HNSW")
    command = query.query()[0][0]
    params = next(iter(command.values()))
    assert params["k_neighbors"] == 2
    assert params["engine"] == "HNSW"
    params = next(
        iter(Query.spec(set="faces", k_neighbors=2).query()[0][0].values()))
    assert "engine" not in params


def test_descriptorset_csv_sends_the_engines_object(tmp_path):
    path = tmp_path / "sets.adb.csv"
    engines = json.dumps({"hnsw": {"M": 16}})
    path.write_text('name,dimensions,engines,metric\n'
                    f'faces,4,"{engines.replace(chr(34), chr(34) * 2)}",L2\n')
    query, _ = DescriptorSetDataCSV(str(path)).getitem(0)
    command = query[0]["AddDescriptorSet"]
    assert command["engines"] == {"hnsw": {"M": 16}}
    assert "engine" not in command

    names = tmp_path / "names.adb.csv"
    names.write_text('name,dimensions,engine,metric\n'
                     'faces,4,HNSW,L2\n'
                     'cars,4,"[\'Flat\', \'FaissIVFFlat\']",L2\n')
    data = DescriptorSetDataCSV(str(names))
    for idx, expected in enumerate([{"hnsw": {}}, {"flat": {}, "ivf": {}}]):
        command = data.getitem(idx)[0][0]["AddDescriptorSet"]
        assert command["engines"] == expected
        assert "engine" not in command
