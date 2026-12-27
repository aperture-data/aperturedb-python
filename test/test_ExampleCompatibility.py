"""Exercise published generator examples without importing/downloading ML data."""
import ast
from contextlib import contextmanager
import runpy
from pathlib import Path
import tempfile
from types import SimpleNamespace
from typing import List, Tuple
import unittest
from unittest.mock import patch

from aperturedb.QueryError import IncompleteBlobError, QueryError
from aperturedb.Subscriptable import Subscriptable
from aperturedb.types import QueryResults

OK = {"version": 4, "status": 200, "outcome": "completed"}

EXAMPLES = Path(__file__).resolve().parents[1] / 'examples'


def definitions(name, wanted, namespace):
    source = ast.parse((EXAMPLES / name).read_text())
    tree = ast.Module(body=[node for node in source.body
                            if isinstance(node, (ast.ClassDef, ast.FunctionDef)) and node.name in wanted],
                      type_ignores=[])
    exec(compile(tree, str(EXAMPLES / name), 'exec'), namespace)
    return namespace


def generator(name, class_name):
    namespace = dict(List=List, Tuple=Tuple,
                     PyTorchData=Subscriptable, TensorFlowData=Subscriptable, KaggleData=Subscriptable,
                     pd=SimpleNamespace(DataFrame=object),
                     image_to_bytes=lambda _: b'image', np_arr_img_to_bytes=lambda _: b'image',
                     polygonFromMask=lambda _: [[0, 0, 3, 0, 3, 4, 0, 4]])
    import os
    namespace['os'] = os
    cls = definitions(name, {class_name}, namespace)[class_name]
    return cls.__new__(cls)


class ExampleCompatibilityTests(unittest.TestCase):
    def check_classes(self, data, expected):
        query, blobs = data.generate_query(0)
        self.assertEqual(blobs, [b'image'])
        seen = set()
        for command in query:
            name, parameters = next(iter(command.items()))
            if name in expected:
                seen.add(name)
                self.assertEqual(parameters['class'], expected[name])
        self.assertEqual(seen, set(expected))
        legacy = data._for_client(SimpleNamespace(protocol_version=1))
        commands, blobs = legacy.generate_query(0)
        self.assertEqual(blobs, [b'image'])
        for command in commands:
            name, parameters = next(iter(command.items()))
            if name in expected:
                self.assertNotIn('class', parameters)

    def test_coco_image_box_polygon_classes(self):
        data = generator('CocoDataPyTorch.py', 'CocoDataPyTorch')
        data.dataset_name = 'example'
        annotation = {'category_id': 1, 'bbox': [
            0, 0, 3, 4], 'segmentation': []}
        data.loaded_dataset = [(object(), [annotation])]
        data.coco_detection = SimpleNamespace(coco=SimpleNamespace(
            loadCats=lambda _: [{'supercategory': 'Animal', 'name': 'Bird'}], annToMask=lambda _: object()))
        self.check_classes(data, {'AddImage': 'CocoImage', 'AddBoundingBox': 'CocoBoundingBox',
                                  'AddPolygon': 'CocoPolygon'})

    def test_celeba_image_and_face_classes(self):
        data = generator('CelebADataKaggle.py', 'CelebADataKaggle')
        record = {name: 1 for name in ('x_1', 'y_1', 'width', 'height', 'lefteye_x', 'lefteye_y',
                  'righteye_x', 'righteye_y', 'nose_x', 'nose_y', 'leftmouth_x', 'leftmouth_y',
                                       'rightmouth_x', 'rightmouth_y')}
        record['image_id'] = 'image.png'
        data.collection = [record]
        with tempfile.TemporaryDirectory() as root:
            data.workdir = root
            path = Path(root) / 'img_align_celeba/img_align_celeba/image.png'
            path.parent.mkdir(parents=True)
            path.write_bytes(b'image')
            self.check_classes(
                data, {'AddImage': 'CelebAImage', 'AddBoundingBox': 'CelebAFace'})

    def test_cifar_image_class(self):
        data = generator('Cifar10DataTensorFlow.py', 'Cifar10DataTensorFlow')
        data.x = [SimpleNamespace(numpy=lambda: object())]
        data.y = [SimpleNamespace(numpy=lambda: 1)]
        data.train_len = 1
        self.check_classes(data, {'AddImage': 'Cifar10Image'})

    def test_http_example_uses_typed_classes_and_publishes_only_complete_downloads(self):
        namespace = runpy.run_path(str(EXAMPLES / 'rest_api/rest_api.py'))

        class Client:
            def __init__(self, fail=False):
                self.fail, self.calls = fail, []

            def query(self, commands, blobs):
                self.calls.append((commands, blobs))
                return [{'AddImage': {'status': 0}}], []

            @contextmanager
            def query_stream(self, commands):
                self.calls.append((commands, []))

                def blobs():
                    yield SimpleNamespace(iter_chunks=lambda: iter([b'raw', b'image']))
                    if self.fail:
                        raise ConnectionError('Incomplete HTTP transfer')
                yield SimpleNamespace(header=OK, json=[{'FindImage': {'status': 0}}], blobs=blobs())

        with tempfile.TemporaryDirectory() as root, patch('builtins.print'):
            root = Path(root)
            source = root / 'source.png'
            source.write_bytes(b'image')
            client = Client()
            namespace['add_image'](
                client, source, 'id', 'RestExampleImage')
            add = client.calls[-1][0][0]['AddImage']
            self.assertEqual(add['class'], 'RestExampleImage')
            paths = namespace['download_image'](
                client, 'id', 'RestExampleImage', root / 'out')
            find = client.calls[-1][0][0]['FindImage']
            self.assertEqual(find['with_class'], 'RestExampleImage')
            self.assertEqual(paths[0].read_bytes(), b'rawimage')
            failing = Client(fail=True)
            with self.assertRaises(ConnectionError):
                namespace['download_image'](
                    failing, 'id', 'RestExampleImage', root / 'failed')
            self.assertEqual(list((root / 'failed').iterdir()), [])

    def test_http_example_discards_partial_files_and_keeps_later_images(self):
        namespace = runpy.run_path(str(EXAMPLES / 'rest_api/rest_api.py'))

        def partial():
            yield b'prefix'
            raise IncompleteBlobError({"status": -1, "info": "Incomplete blob",
                                       "size": 20, "successful_bytes": 6})

        @contextmanager
        def stream(commands):
            blobs = [{"status": -1, "info": "missing"},
                     SimpleNamespace(iter_chunks=partial),
                     SimpleNamespace(iter_chunks=lambda: iter([b'complete']))]
            yield SimpleNamespace(header=OK, json=[{'FindImage': {'status': 0}}], blobs=blobs)

        client = SimpleNamespace(query_stream=stream)
        with tempfile.TemporaryDirectory() as directory, patch('builtins.print'):
            root = Path(directory)
            paths = namespace['download_image'](client, 'id', 'Images', root)
            self.assertEqual(paths, [root / 'image-2.png'])
            self.assertEqual(list(root.iterdir()), paths)
            self.assertEqual(paths[0].read_bytes(), b'complete')

    def test_http_example_does_not_publish_failed_results(self):
        namespace = runpy.run_path(str(EXAMPLES / 'rest_api/rest_api.py'))
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'source.png'
            source.write_bytes(b'image')
            target = Path(directory) / 'out'
            for status in (-1, 3, 4, 5):
                detail = {'status': status,
                          'info': 'Cannot return the result.'}
                client = SimpleNamespace(
                    query=lambda q, b: ([{'AddImage': detail}], []))
                with self.assertRaises(QueryError) as failure:
                    namespace['add_image'](
                        client, source, 'id', 'RestExampleImage')
                self.assertEqual(failure.exception.command_index, 0)
                self.assertEqual(failure.exception.status, status)

                @contextmanager
                def stream(commands):
                    yield SimpleNamespace(header=OK, json=[{'FindImage': detail}], blobs=None)

                client.query_stream = stream
                with self.assertRaises(QueryError) as failure:
                    namespace['download_image'](
                        client, 'id', 'RestExampleImage', target)
                self.assertEqual(failure.exception.command_index, 0)
                self.assertEqual(failure.exception.status, status)
                self.assertEqual(failure.exception.query_status, 200)
                self.assertEqual(failure.exception.outcome, "completed")
                self.assertEqual(list(target.iterdir()), [])

    def test_http_example_preserves_unattributed_request_errors(self):
        namespace = runpy.run_path(str(EXAMPLES / 'rest_api/rest_api.py'))

        @contextmanager
        def stream(commands):
            header = {"version": 4, "status": 500, "outcome": "unknown",
                      "code": "write_unconfirmed"}
            yield SimpleNamespace(header=header, json=QueryResults([], header), blobs=None)

        client = SimpleNamespace(query_stream=stream)
        with tempfile.TemporaryDirectory() as directory, self.assertRaises(QueryError) as failure:
            namespace['download_image'](
                client, 'id', 'RestExampleImage', directory)
        self.assertIsNone(failure.exception.command_index)
        self.assertEqual(failure.exception.code, 'write_unconfirmed')

    def test_stream_rejects_malformed_error_before_saving(self):
        namespace = runpy.run_path(str(EXAMPLES / 'rest_api/rest_api.py'))

        @contextmanager
        def stream(commands):
            yield SimpleNamespace(header=OK, json=[{'FindImage': {
                'status': 4, 'info': ' '
            }}], blobs=None)

        client = SimpleNamespace(query_stream=stream)
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaises(QueryError) as failure:
                namespace['download_image'](
                    client, 'id', 'RestExampleImage', directory)
            self.assertEqual(list(Path(directory).iterdir()), [])
        self.assertIsNone(failure.exception.command_index)
        self.assertIsNone(failure.exception.status)
