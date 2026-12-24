from unittest.mock import Mock

import pytest

from aperturedb.Polygons import Polygons, region_iou
from aperturedb.QueryError import QueryError


def rectangle(x, y, width, height):
    return {"_coordinates": {"x": x, "y": y, "width": width, "height": height}}


def square(x):
    return [[x, 0], [x + 2, 0], [x + 2, 2], [x, 2]]


def test_region_iou_preserves_row_and_column_order():
    regions = [rectangle(0, 0, 2, 2), {"_vertices": [square(2)]}]
    scores = region_iou(
        regions, [regions[1], rectangle(1, 0, 2, 2), regions[0]])
    assert scores[0] == pytest.approx([0, 1 / 3, 1])
    assert scores[1] == pytest.approx([1, 1 / 3, 0])


def test_region_iou_combines_outlines_and_repairs_self_touching_polygons():
    separate = {"_vertices": [square(0), square(4)]}
    touching = {"_vertices": [
        [[0, 0], [1, 1], [2, 0], [2, 2], [1, 1], [0, 2]]]}
    assert region_iou([separate], [rectangle(0, 0, 6, 2)])[
        0][0] == pytest.approx(2 / 3)
    assert region_iou([touching], [rectangle(0, 0, 2, 2)]) == [[0.5]]


def test_region_iou_empty_and_missing_geometry():
    region = rectangle(0, 0, 2, 2)
    assert region_iou([region, region], []) == [[], []]
    assert region_iou([], [region]) == []
    with pytest.raises(ValueError, match="_vertices"):
        region_iou([{}], [region])


def polygon_client(entities):
    client = Mock()
    client.query.return_value = (
        [{"FindPolygon": {"status": 0, "entities": entities}}], [])
    client.last_query_ok.return_value = True
    return client


def test_intersection_compares_every_row_of_the_same_collection():
    client = polygon_client([
        {"_uniqueid": "b", "_vertices": [square(4)]},
        {"_uniqueid": "a", "_vertices": [square(0)]},
    ])
    polygons = Polygons(client, response=[
        {"_uniqueid": "a", "ann_id": 2},
        {"_uniqueid": "b", "ann_id": 1},
    ])
    assert polygons.intersection(polygons, 0.5) == [1, 2]
    client.query.assert_called_once_with([{"FindPolygon": {
        "constraints": ["$_uniqueid", "in", {"array": ["a", "b"]}],
        "vertices": True, "uniqueids": True,
    }}], [])
    assert polygons.intersection(polygons, 1.0) == []


def test_intersection_maps_reordered_results_to_annotation_ids():
    client = polygon_client([
        {"_uniqueid": "c", "_vertices": [square(0)]},
        {"_uniqueid": "b", "_vertices": [square(4)]},
        {"_uniqueid": "a", "_vertices": [square(0)]},
    ])
    left = Polygons(client, response=[
        {"_uniqueid": "b", "ann_id": 9}, {"_uniqueid": "a", "ann_id": 3}])
    right = Polygons(client, response=[{"_uniqueid": "c", "ann_id": 2}])
    assert left.intersection(right, 0.5) == [2, 3]


def test_intersection_skips_empty_queries_and_reports_missing_polygons():
    client = polygon_client([])
    empty = Polygons(client, response=[])
    polygons = Polygons(client, response=[{"_uniqueid": "a", "ann_id": 1}])
    assert empty.intersection(polygons, 0) == []
    assert polygons.intersection(empty, 0) == []
    client.query.assert_not_called()
    with pytest.raises(ValueError, match="polygon a"):
        polygons.intersection(polygons, 0)
    client.query.return_value = (
        [{"FindPolygon": {"status": -1, "info": "Check the polygon."}}], [])
    with pytest.raises(QueryError, match="FindPolygon failed"):
        polygons.intersection(polygons, 0)


def test_intersection_uses_vertices_from_the_query():
    client = Mock()
    left = Polygons(client, response=[{"ann_id": 1, "_vertices": [square(0)]}])
    right = Polygons(client, response=[
                     {"ann_id": 2, "_vertices": [square(1)]}])
    assert left.intersection(right, 0.25) == [1, 2]
    client.query.assert_not_called()
