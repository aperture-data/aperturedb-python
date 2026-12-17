from __future__ import annotations

from shapely import Polygon, box, make_valid, unary_union

from aperturedb.Entities import Entities
from aperturedb.CommonLibrary import execute_query
from aperturedb.Constraints import predicate


def _region_shape(region: dict):
    if "_coordinates" in region:
        c = region["_coordinates"]
        return box(c["x"], c["y"], c["x"] + c["width"], c["y"] + c["height"])
    if "_vertices" in region:
        # An outline may touch itself at a vertex; keep only the areas.
        parts = []
        for verts in region["_vertices"]:
            shape = make_valid(Polygon(verts))
            parts.extend(g for g in getattr(
                shape, "geoms", [shape]) if g.area > 0)
        return unary_union(parts)
    raise ValueError(
        "A region needs _coordinates (FindBoundingBox with coordinates: true) "
        "or _vertices (FindPolygon with vertices: true)")


def region_iou(regions_1: list[dict], regions_2: list[dict]) -> list[list[float]]:
    """
    Measure the overlap between every pair of regions as intersection over union.

    Each region is an entity from a `FindBoundingBox` response with
    `coordinates: true`, or from a `FindPolygon` response with `vertices: true`.
    Compare regions in the same image coordinate system. A polygon with
    several outlines counts as one region. Disjoint regions score 0 and
    identical regions with positive area score 1.

    Args:
        regions_1 (list[dict]): Regions for the rows of the result.
        regions_2 (list[dict]): Regions for the columns of the result.

    Returns:
        list[list[float]]: One row for each region in `regions_1`, with one value for each region in `regions_2`.
    """
    if not regions_1 or not regions_2:
        return [[] for _ in regions_1]

    shapes_2 = [_region_shape(region) for region in regions_2]
    result = []
    for region in regions_1:
        a = _region_shape(region)
        row = []
        for b in shapes_2:
            overlap = a.intersection(b).area
            union = a.area + b.area - overlap
            row.append(overlap / union if union > 0 else 0.0)
        result.append(row)
    return result


class Polygons(Entities):
    db_object = "_Polygon"

    def intersection(self, other: Polygons, threshold: float) -> list[int]:
        """
        Return annotation IDs from both collections for pairs whose IoU exceeds the threshold.

        Compare polygons from the same image. Each needs an integer `ann_id`
        and either `_vertices` or a `_uniqueid` to fetch its vertices.

        Args:
            other (Polygons): Polygons to compare with this collection.
            threshold (float): A pair matches when its IoU is greater than this value.

        Returns:
            list[int]: Matching annotation IDs, sorted and listed once each.
        """
        left, right = list(self), list(other)
        if not left or not right:
            return []

        regions = self._with_vertices(left + right)
        scores = region_iou(regions[:len(left)], regions[len(left):])
        result = set()
        for p1, row in zip(left, scores):
            for p2, value in zip(right, row):
                if value > threshold:
                    result.add(int(p1["ann_id"]))
                    result.add(int(p2["ann_id"]))
        return sorted(result)

    def _with_vertices(self, polygons: list[dict]) -> list[dict]:
        ids = list(dict.fromkeys(p["_uniqueid"]
                   for p in polygons if "_vertices" not in p))
        if not ids:
            return polygons
        query = [{
            "FindPolygon": {
                "constraints": predicate("_uniqueid", "in", ids),
                "vertices": True,
                "uniqueids": True,
            }
        }]
        status, response, _ = execute_query(self.client, query, [])
        if status:
            raise RuntimeError(
                "FindPolygon failed while retrieving polygon vertices")
        entities = response[0]["FindPolygon"].get("entities", [])
        regions = {e["_uniqueid"]: e for e in entities}
        for uid in ids:
            if uid not in regions:
                raise ValueError(f"FindPolygon did not return polygon {uid}")
        return [p if "_vertices" in p else regions[p["_uniqueid"]] for p in polygons]
