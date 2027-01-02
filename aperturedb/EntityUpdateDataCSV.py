from aperturedb import CSVParser


class ConditionalUpdateCSV(CSVParser.CSVParser):
    """Build conditional commands for a fixed object type or application class."""
    UPDATE_CONSTRAINT_PREFIX = "updateif_"
    entity_selection = None

    def validate(self):
        self.props_keys = []
        self.constraints_keys = []
        self.search_keys = []
        for key in self.header[1:]:
            if key.startswith(CSVParser.CONSTRAINTS_PREFIX):
                self.constraints_keys.append(key)
            elif key.startswith(self.UPDATE_CONSTRAINT_PREFIX):
                self.search_keys.append(self._update_key(key))
            elif key.startswith(("updateif<", "updateif>", "updateif!", "updateif=")):
                raise ValueError(
                    f"Invalid update column {key!r}. Put the operator after updateif_")
            else:
                self.props_keys.append(key)
        if not self.constraints_keys or not self.search_keys:
            raise ValueError(
                "Conditional updates require both constraint_ and updateif_ columns")
        return True

    def _update_key(self, key):
        column = key.removeprefix(self.UPDATE_CONSTRAINT_PREFIX)
        operators = {"<": "<", ">": ">", "!": "!="}
        op = operators.get(column[:1], "==")
        if op != "==":
            column = column[1:]
        prop = column.removeprefix(CSVParser.DATE_PREFIX)
        if not prop or any(char in prop for char in "<>!="):
            raise ValueError(f"Invalid update column {key!r}")
        return key, column, op

    def _update_constraints(self, idx, identity):
        # A property can have multiple comparisons, including an identity match.
        constraints = {key: list(ops) for key, ops in identity.items()}
        for key, column, op in self.search_keys:
            prop, value = self._parse_prop(column, self.df.loc[idx, key])
            constraints.setdefault(prop, []).extend([op, value])
        return constraints

    def getitem(self, idx):
        idx = self.df.index.start + idx
        properties = self.parse_properties(idx)
        identity = self.parse_constraints(idx)
        selector = {} if self.entity_selection is None else {
            "class": self.entity_selection}
        entity_add = self._parsed_command(
            "Add" + self.entity, selector, identity, properties)
        condition_add_failed = {"results": {0: {"status": ["==", 2]}}}
        selector = {} if self.entity_selection is None else {
            "with_class": self.entity_selection}
        entity_update = self._parsed_command(
            "Update" + self.entity, selector, self._update_constraints(idx, identity), properties)
        query_set = [entity_add, [condition_add_failed, entity_update]]

        if hasattr(self, "modify_item") and callable(self.modify_item):
            query_set = self.modify_item(query_set, idx)

        return [query_set], []


class SingleEntityUpdateDataCSV(ConditionalUpdateCSV):
    """
    Insert missing entities and update existing entities conditionally.

    The ``constraint_`` columns identify an entity. Every identity condition
    and every ``updateif_`` condition must hold for an update, even when
    several conditions refer to the same property. The comparison is from
    the stored value to the CSV value.

    - ``updateif_version`` requires equality.
    - ``updateif_<version`` requires a smaller stored value.
    - ``updateif_>version`` requires a larger stored value.
    - ``updateif_!version`` requires a different stored value.
    - ``updateif_<date:published`` requires an earlier stored date.

    Example CSV file::

        EntityClass,id,name,version,constraint_id,updateif_<version
        Product,7,Camera,3,7,3

    Example usage:

    ```python
        data = SingleEntityUpdateDataCSV("Product", "/path/to/products.csv")
        ParallelQuerySet(client).query(data)
    ```
    """

    def __init__(self, entity_class: str, filename: str, **kwargs):
        if entity_class in ("Image", "Video", "Blob", "BoundingBox", "Connection", "Polygon", "Descriptor", "DescriptorSet", "Frame"):
            self.entity = entity_class
            self.entity_selection = None
        else:
            self.entity = "Entity"
            self.entity_selection = entity_class
        super().__init__(filename, entity_class=entity_class, **kwargs)
