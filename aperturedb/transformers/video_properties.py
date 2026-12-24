from aperturedb.transformers.transformer import Transformer
from aperturedb.Subscriptable import Subscriptable

import logging
import uuid
import hashlib

logger = logging.getLogger(__name__)


class VideoProperties(Transformer):
    """
    This computes some video properties and adds them to the metadata.
    """

    def __init__(self, data: Subscriptable, **kwargs) -> None:
        super().__init__(data, **kwargs)

        try:
            utils = self.get_utils()
            selector = self._media_index_class("Video", utils.client)
            if selector is None:
                logger.warning(
                    "No video class found; adb_data_source is not indexed")
            elif not utils._has_index("entity", selector, "adb_data_source", None,
                                      include_disabled=True):
                utils.create_entity_index(selector, "adb_data_source")
        except Exception:
            logger.exception(
                "Error checking or creating index for _Video properties", stack_info=True)

    def getitem(self, subscript):
        x = self.data[subscript]
        blob_index = 0
        for cmd_dict in x[0]:
            cmd_name = None
            if isinstance(cmd_dict, dict) and len(cmd_dict) > 0:
                cmd_name = next(iter(cmd_dict.keys()))

            if cmd_name in ["AddImage", "AddDescriptor", "AddVideo", "AddBlob"]:
                if blob_index >= len(x[1]):
                    logger.warning(
                        "Missing blob for command %s (expected at index %d), stopping property processing for this transaction.",
                        cmd_name, blob_index)
                    break

            try:
                if cmd_name == "AddVideo":
                    src_properties = cmd_dict["AddVideo"].setdefault(
                        "properties", {})
                    # Compute the dynamic properties and apply them to metadata
                    blob = x[1][blob_index]
                    src_properties["adb_video_size"] = len(blob)
                    src_properties["adb_video_id"] = str(
                        src_properties["id"] if src_properties.get("id") not in (None, "")
                        else uuid.uuid4().hex
                    )
                    src_properties["adb_video_sha256"] = hashlib.sha256(
                        blob).hexdigest()

            except Exception:
                # Importantly, do not raise an exception here, since it will kill ingestion.
                # Create a log message instead, for post-mortem analysis.
                logger.exception(
                    "Error applying video properties", stack_info=True)

            if cmd_name in ["AddImage", "AddDescriptor", "AddVideo", "AddBlob"]:
                blob_index += 1

        return x
