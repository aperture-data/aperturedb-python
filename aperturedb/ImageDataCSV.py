import boto3

import cv2

from aperturedb import CSVParser
from aperturedb.EntityUpdateDataCSV import ConditionalUpdateCSV
from aperturedb.BlobNewestDataCSV import BlobNewestDataCSV
from aperturedb.SparseAddingDataCSV import SparseAddingDataCSV
from aperturedb.Sources import Sources
import logging
import os

logger = logging.getLogger(__name__)

HEADER_PATH = "filename"
HEADER_URL = "url"
HEADER_S3_URL = "s3_url"
HEADER_GS_URL = "gs_url"
PROPERTIES = "properties"
CONSTRAINTS = "constraints"
IMG_FORMAT = "format"


class ImageDataProcessor():
    """
    **Processing for Image data, used when loading images**

    Set ``blobs_relative_to_csv=True`` to resolve local filenames relative to
    the CSV directory. URLs always pass directly to their source loader.
    """

    def __init__(self, check_image, n_download_retries):
        self.source_loader = {
            HEADER_PATH: self.load_image,
            HEADER_URL: self.load_url,
            HEADER_S3_URL: self.load_s3_url,
            HEADER_GS_URL: self.load_gs_url,
        }
        self.check_image = check_image
        self.n_download_retries = n_download_retries

    def set_processor(self, use_dask: bool, source_type):
        if source_type not in self.source_loader:
            allowed = ", ".join(self.source_loader)
            raise ValueError(
                f"Error with CSV file field: {source_type}. Allowed values: {allowed}")
        self.source_type = source_type
        if not use_dask and self.source_type == HEADER_S3_URL:
            # The connections by boto3 cause ResourceWarning. Known
            # issue: https://github.com/boto/boto3/issues/454
            s3_client = boto3.client('s3')
            self.sources = Sources(
                self.n_download_retries,
                s3_client=s3_client)
        else:
            self.sources = Sources(self.n_download_retries)

    def _setup_conditional_images(self):
        self.set_processor(self.use_dask, self.header[0])
        self.props_keys = [key for key in self.props_keys
                           if key not in (IMG_FORMAT, HEADER_PATH)]

    def _read_image(self, row):
        source = self.df.loc[row, self.source_type]
        if self.source_type == HEADER_PATH and self.blobs_relative_to_csv:
            source = os.path.join(self.relative_path_prefix, source)
        ok, image = self.source_loader[self.source_type](source)
        if not ok:
            raise ValueError(f"Error loading image: {source}")
        return image

    def get_indices(self):
        return self._media_indices("Image")

    def load_image(self, filename):

        if self.check_image:
            try:
                a = cv2.imread(filename)
                if a.size <= 0:
                    logger.error(f"IMAGE SIZE ERROR: {filename}")
                    return False, None
            except Exception:
                logger.exception(f"IMAGE ERROR: {filename}")

        return self.sources.load_from_file(filename)

    def check_image_buffer(self, img):

        if not self.check_image:
            return True

        try:
            # This is a full decoding of the image, a compute intensive operation.
            # decoded_img = cv2.imdecode(img, cv2.IMREAD_COLOR)
            # if decoded_img is None:
            #     logger.error("Error decoding image")
            #     print(img[0], img[1], img[2], img[3], img[4], img[5], img[6], img[7])
            #     return False

            # Instead, we do a much lighter check on the header of the image,
            # which is already in memory.
            # Check header signature for file format:
            # https://en.wikipedia.org/wiki/List_of_file_signatures

            # NOTE: Make sure we are checking for the same values
            #       as Image.cc on ApertureDB
            # Ideally, we don't want this logic here because it is replicated
            # on the server side, and we have to maintain it in both places.
            # But because it is expensive to send the image to the server
            # only to find out it is bad, we do it here.

            # JPEG
            if img[0] == 255 and img[1] == 216:
                return True
            # PNG
            if img[0] == 137 and img[1] == 80 and img[2] == 78 and img[3] == 71:
                return True
            # TIF
            if img[0] == 73 and img[1] == 73 and img[2] == 42:
                return True

        except Exception as e:
            logger.exception(e)
            return False

        return False  # When header is not recognized

    def load_url(self, url):
        return self.sources.load_from_http_url(url, self.check_image_buffer)

    def load_s3_url(self, s3_url):
        return self.sources.load_from_s3_url(s3_url, self.check_image_buffer)

    def load_gs_url(self, gs_url):
        return self.sources.load_from_gs_url(gs_url, self.check_image_buffer)


class ImageDataCSV(CSVParser.CSVParser, ImageDataProcessor):
    """**ApertureDB Image Data.**

    This class loads the Image Data which is present in a CSV file,
    and converts it into a series of ApertureDB queries.


    !!! note
        Is backed by a CSV file with the following columns:


        ``filename``, ``PROP_NAME_1``, ... ``PROP_NAME_N``, ``constraint_PROP1``, ``format``

        OR

        ``url``, ``PROP_NAME_1``, ... ``PROP_NAME_N``, ``constraint_PROP1``, ``format``

        OR

        ``s3_url``, ``PROP_NAME_1``, ... ``PROP_NAME_N``, ``constraint_PROP1``, ``format``

        OR

        ``gs_url``, ``PROP_NAME_1``, ... ``PROP_NAME_N``, ``constraint_PROP1``, ``format``

    Example CSV file::

        filename,id,label,constraint_id,format
        /home/user/file1.jpg,321423532,dog,321423532,jpg
        /home/user/file2.jpg,42342522,cat,42342522,png
        ...

    Example usage:

    ``` python

        data = ImageDataCSV("/path/to/ImageData.csv", class_name="Photos")
        loader = ParallelLoader(client)
        loader.ingest(data)
    ```

    or

    ``` bash

        adb ingest from-csv /path/to/ImageData.csv --ingest-type IMAGE --class-name Photos
    ```


    !!! info
        In the above example, the constraint_id ensures that an Image with the specified
        id would be only inserted if it does not already exist in the database.
    """

    def __init__(self, filename: str, check_image: bool = True, n_download_retries: int = 3, **kwargs):

        ImageDataProcessor.__init__(
            self, check_image, n_download_retries)
        CSVParser.CSVParser.__init__(self, filename, **kwargs)
        self.set_processor(self.use_dask, self.header[0])
        self.command = "AddImage"

    def getitem(self, idx):
        idx = self.df.index.start + idx

        img = self._read_image(idx)
        custom_fields = {}
        if self.format_given:
            custom_fields["format"] = self.df.loc[idx, IMG_FORMAT]
        ai = self._basic_command(idx, custom_fields)
        # Transformers use the reference to identify the image command.
        ai[self.command]["_ref"] = 1
        return [ai], [img]

    def get_indices(self):
        return self._media_indices("Image")

    def validate(self):
        self.format_given = IMG_FORMAT in self.header
        self.props_keys = [key for key in self.header[1:]
                           if key != IMG_FORMAT and not key.startswith(CSVParser.CONSTRAINTS_PREFIX)]
        self.constraints_keys = [key for key in self.header[1:]
                                 if key.startswith(CSVParser.CONSTRAINTS_PREFIX)]


class ImageUpdateDataCSV(ConditionalUpdateCSV, ImageDataProcessor):
    """
    **ApertureDB Image CSV Parser for Adding an Image and updating the properties on the image.**
    Usage is in EntityUpdateDataCSV.

    Note that this class will not change a blob in an existing entity. If looking to change a blob in
     an existing entity, look at ImageForceNewestDataCSV, but be careful of all caveats.

    """

    def __init__(self, filename: str, check_image: bool = True, n_download_retries: int = 3, **kwargs):
        ImageDataProcessor.__init__(
            self, check_image, n_download_retries)
        self.entity = "Image"
        ConditionalUpdateCSV.__init__(self, filename, **kwargs)

        self._setup_conditional_images()

    def getitem(self, idx):
        query_set, _ = super().getitem(idx)
        image = self._read_image(self.df.index.start + idx)
        blob_set = [[image], []]
        return [query_set, [blob_set]]


class ImageForceNewestDataCSV(BlobNewestDataCSV, ImageDataProcessor):
    """
    **ApertureDB Image CSV Parser for Maintaining a Blob set with changing blob data.**
    See BlobNewestDataCSV for usage.
    """

    def __init__(self, filename, check_image=True, n_download_retries=3, **kwargs):
        ImageDataProcessor.__init__(
            self, check_image, n_download_retries)
        BlobNewestDataCSV.__init__(
            self, "Image", filename, **kwargs)

        self._setup_conditional_images()

    def read_blob(self, idx):
        return self._read_image(idx)


class ImageSparseAddDataCSV(SparseAddingDataCSV, ImageDataProcessor):
    """
    **ApertureDB Spare Loading Image Data.**

    ImageSparseAddDataCSV should be used the same as ImageDataCSV.

    See SparseAddingDataCSV for description of when to use this versus ImageDataCSV.


    Example CSV file::

        filename,id,label,constraint_id,format
        /home/user/file1.jpg,321423532,dog,321423532,jpg
        /home/user/file2.jpg,42342522,cat,42342522,png
        ...

    Example usage:

    ```python

        data = ImageSparseAddDataCSV("/path/to/ImageData.csv", class_name="Photos")
        loader = ParallelLoader(client)
        loader.ingest(data)
    ```
    """

    def __init__(self, filename: str, check_image: bool = True, n_download_retries: int = 3, **kwargs):
        ImageDataProcessor.__init__(
            self, check_image, n_download_retries)
        SparseAddingDataCSV.__init__(self, "Image", filename, **kwargs)
        self._setup_conditional_images()

    def getitem(self, idx):
        query_set, _ = super().getitem(idx)
        image = self._read_image(self.df.index.start + idx)
        blob_set = [[], [image]]
        return [query_set, [blob_set]]
