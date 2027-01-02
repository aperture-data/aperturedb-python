from __future__ import annotations
from copy import copy, deepcopy
from typing import Any, Dict, List, Union
from aperturedb.Query import Query, QueryBuilder, ObjectType

from aperturedb.Subscriptable import Subscriptable
from aperturedb.Constraints import Constraints, predicate
from aperturedb.Connector import Connector
from aperturedb.CommonLibrary import execute_query
from aperturedb.QueryError import QueryError, QueryInput
import pandas as pd
import logging
logger = logging.getLogger(__name__)


class Entities(Subscriptable):
    """
    This class is the common class to query any entity from ApertureDB.
    The specialized subclasses, which provide a more user friendly interface, are:
    * [Blobs](/python_sdk/object_wrappers/Blobs)
    * [Bounding Boxes](/python_sdk/object_wrappers/BoundingBoxes)
    * [Images](/python_sdk/object_wrappers/Images)
    * [Polygons](/python_sdk/object_wrappers/Polygons)
    * [Videos](/python_sdk/object_wrappers/Videos)
    """
    db_object = "Entity"

    @classmethod
    def retrieve_entities(cls,
                          client: Connector,
                          spec: Query,
                          with_adjacent: Dict[str, Query] = None
                          ) -> List[Entities]:
        """Return one typed collection for each command in traversal order."""
        if cls.db_object != "Entity":
            spec = copy(spec)
            spec.db_object = cls.db_object
        # Prepend the adjacent filters without changing the caller's chains.
        if with_adjacent:
            first, *others = map(deepcopy, with_adjacent.values())
            for other in others:
                first.connected_to(other)
            spec = first.connected_to(spec)

        query, blobs_in = spec.query(client=client, uniqueids=True)
        registry = load_entities_registry(
            custom_entities=spec.command_properties(prop="registry_type"))
        logger.debug(f"query={query}")
        _, responses, _ = execute_query(
            client, query, blobs_in, raise_on_error=True)
        results = []
        for command, resp in zip(spec.commands(), responses):
            selector = command.registry_type
            rows = "connections" if selector == ObjectType.CONNECTION.value else "entities"
            subresponse = resp[command.find_command].get(rows, [])
            if not isinstance(subresponse, list):
                flattened = []
                for previtem in results[-1].response:
                    flattened.extend(subresponse.get(
                        previtem["_uniqueid"], []))
                subresponse = flattened
            results.append(registry[selector](
                client=client, response=subresponse, type=selector, spec=command))

        cls.__postprocess__(entities=results[-1], with_adjacent=with_adjacent)
        return results

    @classmethod
    def retrieve(cls,
                 client: Connector,
                 spec: Query,
                 with_adjacent: Dict[str, Query] = None) -> Entities:
        """Retrieve the final collection, including IDs for projected rows."""
        results = cls.retrieve_entities(
            client=client, spec=spec, with_adjacent=with_adjacent)

        return results[-1]

    # This needs to be defined so that the application can access the adjacent items,
    # with every item of this iterable.

    @classmethod
    def __decorator(cls, index, adjacent):
        item = {}
        for k, v in adjacent.items():
            item[k] = v[index]
        return item

    @classmethod
    def __postprocess__(cls, entities: Entities, with_adjacent: object = None):
        adjacent = {}
        if with_adjacent:
            for k, v in with_adjacent.items():
                adjacent[k] = entities.get_connected_entities(
                    etype=v.with_class,
                    constraints=v.constraints)

            entities.decorator = cls.__decorator
            entities.adjacent = adjacent

    def __init__(self,
                 client: Connector = None,
                 response: dict = None,
                 type: str = None,
                 spec: Query = None) -> None:
        super().__init__()
        self.client = client
        self.response = response
        self.type = type
        self.decorator = None
        self.get_image = False
        self.spec = spec
        self.blobs = spec.blobs if spec else False

    def getitem(self, idx):
        item = self.response[idx]
        if self.decorator is not None:
            for k, v in self.decorator(idx, self.adjacent).items():
                item[k] = v

        return item

    def __len__(self):
        return len(self.response)

    def _with_response(self, response):
        return self.__class__(client=self.client, response=response,
                              type=self.type, spec=self.spec)

    def filter(self, predicate):
        return self._with_response(list(filter(predicate, self.response)))

    def __add__(self, other: Entities) -> Entities:
        if (self.client is not other.client or type(self) is not type(other)
                or self.type != other.type):
            raise ValueError(
                "Combined collections must have the same client and object type")
        return self._with_response(self.response + other.response)

    def __sub__(self, other: Entities) -> Entities:
        return self._with_response([x for x in self.response if x not in other.response])

    def sort(self, key) -> Entities:
        return self._with_response(sorted(self.response, key=key))

    def inspect(self, **kwargs) -> pd.DataFrame:
        return pd.json_normalize([item for item in self])

    def _object_command(self, entity, operation, **params):
        selector = self.db_object
        if selector == "Entity":
            selector = self.type or ObjectType.ENTITY
        if entity.get("_class"):
            params["with_class"] = entity["_class"]
        params["constraints"] = predicate(
            "_uniqueid", "==", entity["_uniqueid"])
        return QueryBuilder.build_command(selector, params, operation)

    def update_properties(self, extra_properties: List[dict]) -> bool:
        """Update one object per property dictionary in collection order.

        Each object is updated separately. Return True when every object
        matched. If an update fails, prior updates may already be committed.
        """
        if len(extra_properties) != len(self):
            raise ValueError("Provide one property dictionary per object")
        for index, (entity, properties) in enumerate(zip(self.response, extra_properties)):
            query = [self._object_command(
                entity, "Update", properties=properties)]
            _, response, _ = execute_query(
                self.client, query, [], raise_on_error=True)
            command = QueryBuilder.get_query_cmd(query[0])
            result = response[0][command]
            if result.get("count") != 1:
                raise QueryError(
                    {**result, "info": "Expected exactly one object to be updated."},
                    item=QueryInput(index, query, []), command_index=0, input_command_index=0)
        return True

    def get_connected_entities(self,  etype: Union[ObjectType, str], constraints: Constraints = None) -> List[Entities]:
        """
        Gets all entities adjacent to and clustered around items of the collection

        Args:
            etype (ObjectType or str): Type or class of the connected entities to retrieve.
            constraints (Constraints, optional): Filter applied to the connected entities. Defaults to None.

        Returns:
            List[Entities]: One collection of connected entities for each entity in this collection.
        """
        result = []
        entity_class = etype.value if isinstance(etype, ObjectType) else etype
        destination = load_entities_registry([entity_class])[entity_class]
        for entity in self.response:
            params_dst = {
                "is_connected_to": {
                    "ref": 1
                },
                "results": {
                    "all_properties": True
                }
            }
            if constraints and constraints.constraints:
                params_dst["constraints"] = constraints.constraints

            query = [
                self._object_command(entity, "Find", _ref=1),
                QueryBuilder.find_command(
                    oclass=entity_class, params=params_dst)
            ]
            res, r, b = execute_query(
                self.client, query, [], raise_on_error=True)
            response = r[1][QueryBuilder.get_query_cmd(query[1])]
            result.append(destination(
                client=self.client, response=response.get("entities", []), type=entity_class))
        return result

    def get_object_name(self) -> str:
        as_str = self.db_object if not isinstance(
            self.db_object, ObjectType) else self.db_object.value
        return as_str[1:]

    def get_blob(self, entity) -> Any:
        """
        Helper to get blobs for FindImage, FindVideo and FindBlob commands.
        """
        cmd_params = {
            "blobs": True,
            "uniqueids": True,
            "results": {
                "count": True
            }
        }
        # An entities object is created with the response of the query
        # or a spec. Check if the spec is not None, and if it has operations.
        if self.spec and self.spec.operations:
            cmd_params["operations"] = self.spec.operations.operations_arr
        query = [
            self._object_command(entity, "Find", **cmd_params)
        ]
        res, r, b = execute_query(self.client, query, [], raise_on_error=True)
        return b[0]


def load_entities_registry(custom_entities: List[str] = None) -> dict:
    from aperturedb.Polygons import Polygons
    from aperturedb.Images import Frames, Images
    from aperturedb.Blobs import Blobs
    from aperturedb.BoundingBoxes import BoundingBoxes
    from aperturedb.Videos import Videos
    from aperturedb.Clips import Clips
    from aperturedb.Descriptors import Descriptors

    known_entities = {
        ObjectType.POLYGON.value: Polygons,
        ObjectType.IMAGE.value: Images,
        ObjectType.FRAME.value: Frames,
        ObjectType.VIDEO.value: Videos,
        ObjectType.BOUNDING_BOX.value: BoundingBoxes,
        ObjectType.BLOB.value: Blobs,
        ObjectType.CLIP.value: Clips,
        ObjectType.DESCRIPTOR.value: Descriptors
    }
    for entity in set(custom_entities or []):
        if entity not in known_entities:
            target, _ = QueryBuilder.split_type_selector(entity)
            if target is not None:
                from aperturedb.ServerCompatibility import OBJECT_TYPES
                object_type = next(
                    name for name, value in OBJECT_TYPES.items() if value == target)
                known_entities[entity] = known_entities.get(
                    "_" + object_type, Entities)
            else:
                known_entities[entity] = Entities
    return known_entities
