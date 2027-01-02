import hashlib
from datetime import datetime

from aperturedb.EntityUpdateDataCSV import ConditionalUpdateCSV


class BlobNewestDataCSV(ConditionalUpdateCSV):
    """
    Insert missing blobs and conditionally update existing blobs.

    Use the identity columns and update guards from ``SingleEntityUpdateDataCSV``.
    Both metadata updates and blob replacements require every guard to match.

    Each generated comparison requires its matching generated property.
    Use an empty ``gen_blobsha1_sha`` column to store the blob's SHA-1 in
    ``sha`` and an empty ``updateif_blobsha1_sha`` column to check it. When
    the stored value matches, only metadata is updated. When it differs, the
    existing entity is deleted and reinserted, removing its connections.
    Other generated values are ``blobsize`` (bytes) and ``insertdate`` (ISO time).
    Without generated comparisons only metadata changes.

    Example CSV file::

        filename,id,label,constraint_id,version,updateif_<version,gen_blobsha1_sha,updateif_blobsha1_sha
        file1.jpg,321423532,dog,321423532,2,2,,

    Example usage:

    ```python
        data = ImageForceNewestDataCSV("/path/to/images.csv", class_name="Photos",
                                       blobs_relative_to_csv=True)
        ParallelQuerySet(client).query(data)
    ```
    """
    GENERATE_PROP_PREFIX = "gen_"
    known_generators = {"blobsize", "blobsha1", "insertdate"}

    def __init__(self, entity_class: str, filename: str, **kwargs):
        self.entity = entity_class
        super().__init__(filename, **kwargs)

    def validate(self):
        super().validate()
        self.generated = {}
        properties = []
        for key in self.props_keys:
            if not key.startswith(self.GENERATE_PROP_PREFIX):
                properties.append(key)
                continue
            action, _, prop = key.removeprefix(
                self.GENERATE_PROP_PREFIX).partition("_")
            if action not in self.known_generators or not prop or prop in self.generated:
                raise ValueError(f"Invalid generated column {key!r}")
            self.generated[prop] = action
        self.props_keys = properties
        self.generated_checks = []
        guards = []
        for key, column, op in self.search_keys:
            action, _, prop = column.partition("_")
            if op == "==" and action in self.known_generators and prop:
                if self.generated.get(prop) != action:
                    raise ValueError(
                        f"{key!r} requires {self.GENERATE_PROP_PREFIX}{column}")
                self.generated_checks.append(prop)
            else:
                guards.append((key, column, op))
        self.search_keys = guards
        return True

    def read_blob(self, idx):
        raise NotImplementedError

    def getitem(self, idx):
        idx = self.df.index.start + idx
        blob = self.read_blob(idx)
        generated = {}

        def generate(action):
            if action not in generated:
                if action == "blobsize":
                    generated[action] = len(blob)
                elif action == "blobsha1":
                    generated[action] = hashlib.sha1(blob).hexdigest()
                elif action == "insertdate":
                    generated[action] = datetime.now().isoformat()
                else:
                    raise ValueError(f"Unknown generator {action!r}")
            return generated[action]

        properties = self.parse_properties(idx)
        add_properties = properties.copy()
        for prop, action in self.generated.items():
            add_properties[prop] = generate(action)
        identity = self.parse_constraints(idx)
        entity_add = self._parsed_command(
            "Add" + self.entity, constraints=identity, properties=add_properties)

        # A failed guard also produces an update count of zero. Keep the same
        # guards on the delete so a stale row cannot replace a newer blob.
        constraints = self._update_constraints(idx, identity)
        entity_delete = self._parsed_command(
            "Delete" + self.entity, constraints=constraints)
        for prop in self.generated_checks:
            constraints.setdefault(prop, []).extend(
                ["==", add_properties[prop]])
        entity_update = self._parsed_command(
            "Update" + self.entity, constraints=constraints, properties=properties)

        exists = {"results": {0: {"status": ["==", 2]}}}
        query_set = [entity_add, [exists, entity_update]]
        blob_set = [[blob], []]
        if self.generated_checks:
            replace = {"results": {
                0: {"status": ["==", 2]},
                1: {"count": ["==", 0]},
            }}
            query_set.append([replace, [entity_delete, entity_add]])
            blob_set.append([blob])

        if hasattr(self, "modify_item") and callable(self.modify_item):
            query_set = self.modify_item(query_set, idx)

        return [[query_set], [blob_set]]
