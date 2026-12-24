import logging
from aperturedb.CSVParser import CSVParser, CONSTRAINTS_PREFIX
from aperturedb.Query import ObjectType, QueryBuilder
from aperturedb.ServerCompatibility import connection_selector
from aperturedb.Constraints import predicate

logger = logging.getLogger(__name__)

CONNECTION_CLASS = "ConnectionClass"
PROPERTIES = "properties"
CONSTRAINTS = "constraints"


class ConnectionDataCSV(CSVParser):
    """**ApertureDB Connection Data.**

    This class loads the Connection Data which is present in a CSV file,
    and converts it into a series of aperturedb queries.

    !!! note
        Is backed by a CSV file with the following columns:

        ``ConnectionClass``, ``Class1@PROP_NAME``, ``Class2@PROP_NAME`` ... ``PROP_NAME_N``, ``constraint_PROP1``

    Example CSV file::

        ConnectionClass,_Image@id,_Descriptor@UUID,confidence,id,constraint_id
        has_image,321423532,AID-0X3E,0.4354,5432543254,5432543254
        has_image,42342522,BXY-AB1Z,0.6432,98476542,98476542
        ...

    **ConnectionClass**: Arbitrary class name for the entity this would be saved as.

    **``ClassName``@``PropertyName``**: This is a special combination of Class Name and Property Name that can uniquely identify an entity. ‘@’ is a delimiter, so should not be used in a property name.

    **PROP_NAME_1 .. PROP_NAME_N**: Arbitrary property names.

    **constraint_PROP_NAME_1**: A equality check against a unique property to ensure duplicates are not inserted.

    Example usage:

    ``` python

        data = ConnectionDataCSV("/path/to/ConnectionData.csv")
        loader = ParallelLoader(client)
        loader.ingest(data)
    ```


    !!! info
        This example CSV's first row creates connection between an Image(id=321423532) and a descriptor(UUID=AID-0X3E)
        It also connects the images and descriptors in the subsequent rows.

        In the above example, the constraint_id ensures that a connection with the specified
        id would be only inserted if it does not already exist in the database.
    """

    def __init__(self, filename: str, **kwargs):
        super().__init__(filename, **kwargs)

        self.props_keys = [x for x in self.header[3:]
                           if not x.startswith(CONSTRAINTS_PREFIX)]

        self.constraints_keys = [x for x in self.header[3:]
                                 if x.startswith(CONSTRAINTS_PREFIX)]

        self.src_class = self.header[1].split("@")[0]
        self.src_key = self.header[1].split("@")[1]
        self.dst_class = self.header[2].split("@")[0]
        # Pandas appends a .n to the column name if there is a duplicate
        self.dst_key = self.header[2].split("@")[1].split(".")[0]
        self.command = "AddConnection"

    def _index_selector(self, name):
        if self._legacy:
            return connection_selector(name, None, legacy=True)
        src_type, src_class = self._endpoint(self.src_class)
        dst_type, dst_class = self._endpoint(self.dst_class)
        return connection_selector({"src": src_class, "connection": name, "dst": dst_class},
                                   {"src": src_type, "dst": dst_type})

    def get_indices(self):
        names = self.df[CONNECTION_CLASS].unique()
        if hasattr(names, "compute"):
            names = names.compute()
        properties = self.get_indexed_properties()
        return {"commands": [{"CreateIndex": {
            **self._index_selector(name), "property": prop, "kind": "ordered",
        }} for name in names for prop in properties]}

    def getitem(self, idx):
        idx = self.df.index.start + idx
        src_value = self.df.loc[idx, self.header[1]]
        dst_value = self.df.loc[idx, self.header[2]]
        connection_class = self.df.loc[idx, CONNECTION_CLASS]
        q = []

        try:
            ref_src = 1
            cmd_params = {
                "_ref": ref_src,
                "unique": True,
                "constraints": predicate(self.src_key, "==", src_value)
            }
            q.append(self._find(self.src_class, cmd_params))

            ref_dst = 2
            cmd_params = {
                "_ref": ref_dst,
                "unique": True,
                "constraints": predicate(self.dst_key, "==", dst_value)
            }
            q.append(self._find(self.dst_class, cmd_params))

            ae = self._basic_command(idx,
                                     custom_fields={
                                         "class": connection_class,
                                         "src": ref_src,
                                         "dst": ref_dst,
                                     })

            q.append(ae)
        except KeyError as ex:
            error_str = " expected key='" + ex.args[0] + "' in '" + self.df.loc[idx] + \
                "'. Ignored."
            logger.error(error_str)

        return q, []

    def _find(self, selector, params):
        target, name = self._endpoint(selector)
        if self._legacy and target != "entity":
            # 0.20 media share their built-in class. Descriptor sets are named.
            if target == "descriptor":
                params["set"] = name
            selector = ObjectType[target.upper()]
        return QueryBuilder.find_command(selector, params)

    def _endpoint(self, selector):
        target, class_name = QueryBuilder.split_type_selector(selector)
        if target is not None:
            if target == "connection":
                raise ValueError(
                    "Connection endpoints must select object classes")
            return target, class_name
        if selector.startswith("_") and not self._legacy:
            raise ValueError(
                "Connection CSV headers require explicit typed classes, for example image:Assets@id")
        return "entity", selector

    def validate(self):

        self.header = list(self.df.columns.values)

        if self.header[0] != CONNECTION_CLASS:
            raise Exception(
                "Error with CSV file field: 0 - " + CONNECTION_CLASS)
        if "@" not in self.header[1]:
            raise Exception("Error with CSV file field: 1")
        if "@" not in self.header[2]:
            raise Exception("Error with CSV file field: 2")
