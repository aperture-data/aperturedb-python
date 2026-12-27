"""Command generation and ingestion on both supported server APIs."""
import json
import os
from pathlib import Path
import struct
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import call, patch

import numpy as np
import pandas as pd

from aperturedb.BBoxDataCSV import BBoxDataCSV
from aperturedb.BlobDataCSV import BlobDataCSV
from aperturedb.ConnectionDataCSV import ConnectionDataCSV
from aperturedb.DataModels import ClipDataModel, DescriptorDataModel, DescriptorSetDataModel, ImageDataModel
from aperturedb.DescriptorDataCSV import DescriptorDataCSV
from aperturedb.DescriptorSetDataCSV import DescriptorSetDataCSV
from aperturedb.ImageDataCSV import ImageDataCSV
from aperturedb.ParallelLoader import ParallelLoader
from aperturedb.ParallelQuery import ParallelQuery
from aperturedb.PolygonDataCSV import PolygonDataCSV
from aperturedb.Query import ObjectType, Query, QueryBuilder, RangeType, generate_add_query
from aperturedb.VideoDataCSV import VideoDataCSV
from aperturedb.ServerCompatibility import is_legacy


class Client:
    config = 'offline command fixture'

    def __init__(self):
        self.queries = []

    def clone(self):
        return self

    def query(self, query, blobs=None):
        self.queries.append(query)
        if 'GetIndexes' in query[0]:
            return [{'GetIndexes': {'status': 0, 'indexes': [{'kind': 'hnsw', 'params': {
                'metric': ['CS']}}]}}], []
        return [{'GetStatus': {'status': 0}}], []


class TypedGenerators(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary.cleanup)
        self.root = Path(self.temporary.name)
        self.blob = self.root / 'image.png'
        self.blob.write_bytes(b'\x89PNG\x00fixture')

    def data(self, cls, columns, row, **options):
        return cls(str(self.root / 'input.csv'), df=pd.DataFrame([row], columns=columns), **options)

    def test_typed_selectors_preserve_type_and_application_class(self):
        for target, command in [('entity', 'Entity'), ('image', 'Image'), ('descriptor', 'Descriptor'),
                                ('bounding_box', 'BoundingBox'), ('connection', 'Connection')]:
            self.assertEqual(QueryBuilder.find_command(target + ':Assets', {}),
                             {'Find' + command: {'with_class': 'Assets'}})
            self.assertEqual(QueryBuilder.add_command(target + ':Assets', {}),
                             {'Add' + command: {'class': 'Assets'}})

    def test_query_scope_is_preserved_for_builtin_object_types(self):
        spec = Query.spec(with_class='Photos', blobs=True)
        spec.db_object = ObjectType.IMAGE
        query, _ = spec.query(client=Client())
        self.assertEqual(query[0]['FindImage']['with_class'], 'Photos')
        self.assertEqual(spec.with_class, 'Photos')
        self.assertEqual(spec.registry_type, '_Image')

    def test_specialized_queries_normalize_typed_class_selectors(self):
        image = Query.spec(with_class='image:Photos')
        image.db_object = ObjectType.IMAGE
        query, _ = image.query()
        self.assertEqual(query[0]['FindImage']['with_class'], 'Photos')
        self.assertEqual(image.with_class, 'Photos')
        descriptor = Query.spec(with_class='descriptor:Faces', vector=[
                                1.0, 2.0], k_neighbors=2)
        descriptor.db_object = ObjectType.DESCRIPTOR
        query, _ = descriptor.query(client=Client())
        self.assertEqual(query[0]['FindDescriptor']['with_class'], 'Faces')
        invalid = Query.spec(with_class='descriptor:Faces')
        invalid.db_object = ObjectType.IMAGE
        with self.assertRaisesRegex(ValueError, 'object type'):
            invalid.query()
        mismatch = Query.spec(with_class='descriptor:Other', set='Faces')
        mismatch.db_object = ObjectType.DESCRIPTOR
        with self.assertRaisesRegex(ValueError, 'different descriptor classes'):
            mismatch.query()

    def test_update_and_delete_builders_use_read_scope_keys(self):
        for operation in ['Find', 'Update', 'Delete']:
            self.assertEqual(QueryBuilder.build_command('image:Photos', {}, operation),
                             {operation + 'Image': {'with_class': 'Photos'}})
            self.assertEqual(QueryBuilder.build_command('People', {}, operation),
                             {operation + 'Entity': {'with_class': 'People'}})

    def test_connection_builder_supplies_the_class_once(self):
        params = {"src": 1, "dst": 2}
        for _ in range(2):
            self.assertEqual(QueryBuilder.add_command("connection:Owns", params),
                             {"AddConnection": {"class": "Owns", "src": 1, "dst": 2}})
        self.assertEqual(params, {"src": 1, "dst": 2})
        for duplicate in ({"class": {"connection": "Other"}}, {"with_class": "Owns"}):
            with self.assertRaisesRegex(ValueError, "already supplies"):
                QueryBuilder.find_command("connection:Owns", duplicate)
        for qualifier in ({"class": {"src": "People"}}, {"target": {"src": "entity"}}):
            with self.assertRaisesRegex(ValueError, "references"):
                QueryBuilder.add_command(
                    "connection:Owns", {**params, **qualifier})

    def test_connection_builder_groups_independent_endpoint_filters(self):
        endpoints = {"src": "People", "dst": "Photos"}
        triple = {**endpoints, "connection": "Owns"}
        targets = {"src": "entity", "dst": "image"}
        params = {"target": targets, "class": endpoints}
        for operation in ("Find", "Update", "Delete"):
            expected = {operation +
                        "Connection": {"class": triple, "target": targets}}
            from_name = QueryBuilder.build_command(
                "connection:Owns", params, operation)
            from_triple = QueryBuilder.build_command(ObjectType.CONNECTION,
                                                     {"class": triple, "target": targets}, operation)
            self.assertEqual(from_name, expected)
            self.assertEqual(from_triple, expected)
        self.assertEqual(params["class"], {"src": "People", "dst": "Photos"})
        for reference, other in (("src", "dst"), ("dst", "src")):
            body = {reference: 1, "class": {other: endpoints[other]},
                    "target": {other: targets[other]}, "results": {"count": True}}
            query = QueryBuilder.find_command("connection:Owns", body)
            grouped = {other: endpoints[other], "connection": "Owns"}
            self.assertEqual(query, {"FindConnection": {
                             **body, "class": grouped}})
            self.assertEqual(body["class"], {other: endpoints[other]})
            for duplicate in ({"class": {reference: endpoints[reference]}},
                              {"target": {reference: targets[reference]}}):
                with self.assertRaisesRegex(ValueError, reference + " reference"):
                    QueryBuilder.find_command(
                        "connection:Owns", {**body, **duplicate})

    def test_set_selects_descriptors_without_an_explicit_object_type(self):
        for options in ({}, {'vector': [1.0, 2.0], 'k_neighbors': 2,
                             'engine': 'Flat', 'metric': 'CS'}):
            with self.subTest(options=options):
                spec = Query.spec(set='Faces', **options)
                query, blobs = spec.query()
                self.assertEqual(spec.registry_type, '_Descriptor')
                self.assertEqual(query[0]['FindDescriptor']
                                 ['with_class'], 'Faces')
                if options:
                    self.assertEqual(
                        query[0]['FindDescriptor']['k_neighbors'], 2)
                    self.assertEqual(blobs, [struct.pack('2f', 1.0, 2.0)])
                else:
                    self.assertFalse(blobs)

    def test_typed_selector_query_and_native_descriptor_search(self):
        query, _ = Query.spec(with_class='image:Photos').query()
        self.assertEqual(query[0]['FindImage']['with_class'], 'Photos')
        spec = Query.spec(set='Faces', vector=[1.0, 2.0], k_neighbors=3)
        spec.db_object = ObjectType.DESCRIPTOR
        query, blobs = spec.query(client=Client())
        self.assertNotIn('set', query[0]['FindDescriptor'])
        self.assertEqual(query[0]['FindDescriptor']['with_class'], 'Faces')
        self.assertEqual(query[0]['FindDescriptor']['engine'], 'HNSW')
        self.assertEqual(query[0]['FindDescriptor']['metric'], 'CS')
        self.assertEqual(blobs, [struct.pack('2f', 1.0, 2.0)])

    def test_media_csv_requires_an_explicit_class(self):
        for cls, command, options in [(BlobDataCSV, 'AddBlob', {}),
                                      (ImageDataCSV, 'AddImage',
                                       {'check_image': False}),
                                      (VideoDataCSV, 'AddVideo', {'check_video': False})]:
            with self.subTest(loader=cls.__name__):
                data = self.data(cls, ['filename', 'id', 'constraint_id'], [
                                 str(self.blob), 7, 7], **options)
                with self.assertRaisesRegex(ValueError, 'class_name'):
                    data[0]
                with self.assertRaisesRegex(ValueError, 'class_name'):
                    data.get_indices()
                data.class_name = 'Assets'
                query, blobs = data[0]
                self.assertEqual(query[0][command]['class'], 'Assets')
                self.assertEqual(blobs[0], self.blob.read_bytes())
                self.assertIn(command[3:].lower() +
                              ':Assets', data.get_indices()['entity'])

    def test_roi_csv_preserves_class_and_owner_selection(self):
        boxes = self.data(BBoxDataCSV, ['image_id', 'x_pos', 'y_pos', 'width', 'height'],
                          [7, 1, 2, 3, 4], class_name='Boxes', image_class='Photos')
        query, _ = boxes[0]
        self.assertEqual(query[0]['FindImage']['with_class'], 'Photos')
        self.assertEqual(query[1]['AddBoundingBox']['class'], 'Boxes')
        polygons = self.data(PolygonDataCSV, ['image_id', 'polygons'],
                             [7, json.dumps([[[0, 0], [1, 0], [1, 1]]])],
                             class_name='Regions', image_class='Photos')
        query, _ = polygons[0]
        self.assertEqual(query[1]['AddPolygon']['class'], 'Regions')
        self.assertEqual(query[0]['FindImage']['with_class'], 'Photos')

    def test_descriptor_csv_uses_row_set_as_native_class(self):
        filename = self.root / 'vectors.npy'
        np.save(filename, np.array([[1.0, 2.0]], dtype=np.float32))
        data = self.data(DescriptorDataCSV, ['filename', 'index', 'set', 'label', 'constraint_id'],
                         [str(filename), 0, 'Faces', 'alice', 7])
        query, blobs = data[0]
        self.assertEqual(query[0]['AddDescriptor']['class'], 'Faces')
        self.assertNotIn('set', query[0]['AddDescriptor'])
        self.assertEqual(query[0]['AddDescriptor']['label'], 'alice')
        self.assertEqual(len(blobs[0]), 8)
        self.assertIn('descriptor:Faces', data.get_indices()['entity'])

    def test_descriptor_set_csv_creates_native_vector_index_and_preserves_metadata(self):
        data = self.data(DescriptorSetDataCSV, ['name', 'dimensions', 'engine', 'metric', 'model'],
                         ['Faces', 128, 'HNSW', 'CS', 'face-v1'])
        query, blobs = data[0]
        index = query[0]['CreateIndex']
        self.assertEqual(index['class'], 'Faces')
        self.assertEqual(index['params']['dimensions'], 128)
        self.assertEqual(index['kind'], 'hnsw')
        self.assertEqual(index['metadata'], {'model': 'face-v1'})
        self.assertNotIn('_ref', index)
        self.assertFalse(blobs)
        self.assertEqual(data.get_indices(), {})
        conditional = self.data(DescriptorSetDataCSV, ['name', 'dimensions', 'engine', 'metric', 'constraint_id'],
                                ['Faces', 128, 'HNSW', 'CS', 7])
        with self.assertRaisesRegex(ValueError, 'constraints'):
            conditional[0]

    def test_connection_csv_qualifies_both_native_index_endpoints(self):
        data = self.data(ConnectionDataCSV,
                         ['ConnectionClass', 'image:Photos@id',
                             'descriptor:Faces@id', 'constraint_id'],
                         ['embeds', 1, 2, 3])
        query, _ = data[0]
        self.assertEqual(query[0]['FindImage']['with_class'], 'Photos')
        self.assertEqual(query[1]['FindDescriptor']['with_class'], 'Faces')
        self.assertEqual(query[2]['AddConnection'], {
            'class': 'embeds', 'src': 1, 'dst': 2, 'if_not_found': ['$id', '==', 3]})
        index = data.get_indices()['commands'][0]['CreateIndex']
        self.assertEqual(index, {
            'target': {'src': 'image', 'dst': 'descriptor'},
            'class': {'src': 'Photos', 'connection': 'embeds', 'dst': 'Faces'},
            'property': 'id', 'kind': 'ordered'})
        untyped = self.data(ConnectionDataCSV, [
            'ConnectionClass', '_Image@id', '_Descriptor@id'], ['embeds', 1, 2])
        with self.assertRaisesRegex(ValueError, 'explicit typed classes'):
            untyped[0]

    def test_connection_and_descriptor_csv_use_server_020_selectors(self):
        db = Client()
        db.protocol_version = 1
        loader = ParallelQuery(db, dry_run=True)

        def prepare(data):
            with patch.object(loader, 'batched_run') as run:
                loader.query(data)
            return run.call_args.args[0]

        connections = prepare(self.data(ConnectionDataCSV, [
            'ConnectionClass', 'image:Photos@id', 'descriptor:Faces@id', 'constraint_id'],
            ['embeds', 1, 2, 3]))
        query, _ = connections[0]
        self.assertNotIn('with_class', query[0]['FindImage'])
        self.assertEqual(query[1]['FindDescriptor']['set'], 'Faces')
        self.assertEqual(connections.get_indices(), {'commands': [{'CreateIndex': {
            'class': 'embeds', 'target': 'connection', 'property': 'id', 'kind': 'ordered'}}]})

        sets = prepare(self.data(DescriptorSetDataCSV,
                                 ['name', 'dimensions', 'engine', 'metric',
                                     'model', 'constraint_model'],
                                 ['Faces', 2, 'HNSW', 'CS', 'example', 'example']))
        self.assertEqual(sets[0][0][0]['AddDescriptorSet'], {
            'name': 'Faces', 'dimensions': 2, 'metric': 'CS', 'engines': {'hnsw': {}},
            'properties': {'model': 'example'}, 'if_not_found': ['$model', '==', 'example']})

        filename = self.root / 'vectors.npy'
        np.save(filename, np.array([[1.0, 2.0]], dtype=np.float32))
        data = prepare(self.data(DescriptorDataCSV, ['filename', 'index', 'set', 'constraint_id'],
                                 [str(filename), 0, 'Faces', 7]))
        self.assertEqual(data[0][0][0]['AddDescriptor'], {
            'set': 'Faces', 'if_not_found': ['$id', '==', 7]})
        self.assertEqual(data.get_indices(), {
                         'entity': {'_Descriptor': {'id'}}})

    def test_sliced_generator_selects_server_per_submission_and_keeps_input_positions(self):
        from aperturedb.transformers.common_properties import CommonProperties
        source = BlobDataCSV(None, df=pd.DataFrame({
            'filename': [str(self.blob)] * 5, 'id': range(5)}), class_name='Files')
        selected = CommonProperties(source[1::2], adb_data_source='test')[::-1]
        db = Client()
        db.protocol_version = 1
        loader = ParallelQuery(db, dry_run=True)
        with patch.object(loader, 'batched_run') as run:
            loader.query(selected)
        bound = run.call_args.args[0]
        self.assertEqual(list(bound._input_indices), [3, 1])
        self.assertEqual([q[0]['AddBlob']['properties']['id']
                         for q, _ in bound], [3, 1])
        self.assertNotIn('class', bound[0][0][0]['AddBlob'])
        self.assertIn('_Blob', bound.get_indices()['entity'])
        self.assertEqual(selected[0][0][0]['AddBlob']['class'], 'Files')
        self.assertIn('blob:Files', selected.get_indices()['entity'])

    def test_parallel_query_sets_up_typed_indexes(self):
        class Probe(ParallelQuery):
            def query_setup(inner, generator):
                self.assertIn('blob:Files', generator.get_indices()['entity'])

            def batched_run(inner, generator, *args):
                inner.sample = generator[0]

        generator = self.data(BlobDataCSV, ['filename', 'constraint_id'], [
                              str(self.blob), 1], class_name='Files')
        loader = Probe(Client(), dry_run=True)
        loader.query(generator, numthreads=1)
        self.assertEqual(loader.sample[0][0]['AddBlob']['class'], 'Files')

    def test_setup_respects_disabled_connection_indexes(self):
        data = self.data(ConnectionDataCSV,
                         ['ConnectionClass', 'image:Photos@id', 'descriptor:Faces@id',
                          'constraint_id', 'constraint_rank'],
                         ['embeds', 1, 2, 3, 4])
        indexes = {command['CreateIndex']['property']: command['CreateIndex']
                   for command in data.get_indices()['commands']}
        loader = ParallelLoader(Client())
        with patch.object(loader.utils, 'get_indexes', side_effect=lambda target, name, prop, kind:
                          [{**indexes['id'], 'disabled': True}] if prop == 'id' else []) as read, \
                patch.object(loader.utils, 'execute') as execute:
            loader.query_setup(data)
        read.assert_has_calls([call(index['target'], index['class'], prop, 'ordered')
                               for prop, index in indexes.items()], any_order=True)
        execute.assert_called_once_with([{'CreateIndex': indexes['rank']}])

    def test_setup_respects_disabled_media_indexes(self):
        data = self.data(BlobDataCSV, ['filename', 'constraint_id', 'constraint_name'],
                         [str(self.blob), 1, 'example'], class_name='Files')
        loader = ParallelLoader(Client())
        with patch.object(loader.utils, 'get_indexes', side_effect=lambda target, name, prop, kind:
                          [{'disabled': True}] if prop == 'id' else []) as read, \
                patch.object(loader.utils, 'execute') as execute:
            loader.query_setup(data)
        read.assert_has_calls([call('blob', 'Files', prop, 'ordered')
                               for prop in ('id', 'name')], any_order=True)
        execute.assert_called_once_with([{'CreateIndex': {
            'target': 'blob', 'class': 'Files', 'property': 'name', 'kind': 'ordered'}}],
            success_statuses=[0, 2])

    def test_setup_can_create_an_index_without_read_access(self):
        indexes = {'entity': {'Person': ['id']}}
        data = SimpleNamespace(get_indices=lambda: indexes)
        loader = ParallelLoader(Client())
        with patch.object(loader.utils, 'get_indexes', side_effect=PermissionError), \
                patch.object(loader.utils, 'execute') as execute:
            loader.query_setup(data)
        execute.assert_called_once_with([{'CreateIndex': {
            'target': 'entity', 'class': 'Person', 'property': 'id', 'kind': 'ordered'}}],
            success_statuses=[0, 2])

    def test_setup_preserves_explicit_commands_and_errors(self):
        command = {'CreateIndex': {'target': 'entity', 'class': 'Person',
                                   'property': 'name', 'kind': 'ordered', 'disabled': False}}
        data = SimpleNamespace(get_indices=lambda: {'commands': [command]})
        loader = ParallelLoader(Client())
        with patch.object(loader.utils, 'get_indexes') as read, \
                patch.object(loader.utils, 'execute', side_effect=RuntimeError('conflict')) as execute:
            with self.assertRaisesRegex(RuntimeError, 'conflict'):
                loader.query_setup(data)
        read.assert_not_called()
        execute.assert_called_once_with([command])

    def test_csv_slices_keep_classes_and_indexes(self):
        source = self.data(BlobDataCSV, ['filename', 'constraint_id'], [
                           str(self.blob), 1], class_name='Files')
        sampled = source[:1][:1]
        self.assertEqual(sampled[0][0][0]['AddBlob']['class'], 'Files')
        self.assertIn('blob:Files', sampled.get_indices()['entity'])
        from aperturedb.Subscriptable import Subscriptable

        class Raw(Subscriptable):
            def __len__(self):
                return 1

            def getitem(self, index):
                return [{'AddImage': {}}], [b'raw']

        raw = Raw()[:1]
        self.assertEqual(raw[0], ([{'AddImage': {}}], [b'raw']))
        self.assertEqual(raw.get_indices(), {})

    def test_dask_partitions_preserve_class_and_validation_options(self):
        from aperturedb.DaskManager import DaskManager
        parent = self
        generator = self.data(BlobDataCSV, ['filename', 'id'], [str(self.blob), 1],
                              class_name='Files', strict_response_validation=True)
        frame = pd.DataFrame({'filename': [str(self.blob)] * 3, 'id': [1, 2, 3]},
                             index=pd.RangeIndex(40, 43))

        import dask.dataframe as dd
        offsets = []

        class WorkerClient(Client):
            def __init__(inner, config=None):
                super().__init__()
                inner.config = config

            def close(inner):
                pass

        class WorkerLoader:
            def __init__(inner, client, dry_run=False):
                inner.times_arr = []
                inner.error_counter = 0

            def query(inner, generator, **kwargs):
                offsets.append(inner.input_offset)
                parent.assertEqual(generator.class_name, 'Files')
                parent.assertTrue(generator.strict_response_validation)
                parent.assertEqual(
                    generator[0][0][0]['AddBlob']['class'], 'Files')

            def get_succeeded_queries(inner):
                return 1

            def get_succeeded_commands(inner):
                return 1

            def get_objects_existed(inner):
                return 0

        generator.df = dd.from_pandas(frame, npartitions=2)
        manager = object.__new__(DaskManager)
        manager._client = SimpleNamespace(close=lambda: None)
        manager._cluster = SimpleNamespace(close=lambda: None)
        results, _ = manager.run(
            WorkerLoader, WorkerClient(), generator, 2, False)
        self.assertEqual(sorted(offsets), [0, 2])
        self.assertEqual(len(results), 2)
        self.assertEqual(sum(result.total_actions for result in results), 3)
        self.assertEqual(
            sum(result.succeeded_queries for result in results), 2)

    def test_embedding_transformers_add_typed_descriptors_without_rewriting_image_commands(self):
        import copy
        import importlib
        from types import ModuleType
        payload = struct.pack('2f', 1.0, 2.0)

        class Data:
            def __len__(inner):
                return 1

            def __getitem__(inner, index):
                return copy.deepcopy(([{'AddImage': {'_ref': 1, 'class': 'Photos'}}], [b'image']))

        for package, module, name in [('clip', 'clip_pytorch_embeddings', 'CLIPPyTorchEmbeddings'),
                                      ('facenet', 'facenet_pytorch_embeddings', 'FacenetPyTorchEmbeddings')]:
            dependency = ModuleType('aperturedb.transformers.' + package)
            dependency.generate_embedding = lambda *_: payload
            dependency.descriptor_set = 'Faces'
            with patch.dict('sys.modules', {dependency.__name__: dependency}):
                target = importlib.import_module(
                    'aperturedb.transformers.' + module)
                with patch.object(target, "generate_embedding", dependency.generate_embedding):
                    for protocol, key in ((1, 'set'), (4, 'class')):
                        client = Client()
                        client.protocol_version = protocol
                        transformer = getattr(target, name)(
                            Data(), search_set_name='Faces', client=client)
                        transformer.get_utils = lambda: SimpleNamespace(
                            client=client, add_descriptorset=lambda *a, **k: True)
                        if package == 'facenet':
                            transformer._get_embedding_from_blob = lambda *_: payload
                        commands, blobs = transformer[0]
                        descriptor = commands[-1]['AddDescriptor']
                        self.assertEqual(descriptor[key], 'Faces')
                        self.assertEqual({'class', 'set'} &
                                         descriptor.keys(), {key})
                        self.assertEqual(
                            commands[0]['AddImage']['class'], 'Photos')
                        self.assertEqual(blobs[-1], payload)
                        self.assertEqual(descriptor['connect'], {
                                         'ref': 1, 'class': 'has_descriptor'})

    def test_existing_indexes_keep_native_connection_categories_distinct(self):
        loader = object.__new__(ParallelLoader)
        loader.utils = SimpleNamespace(get_indexes=lambda **kwargs: [
            {'target': {'src': 'entity', 'dst': 'image'},
             'class': {'src': 'People', 'connection': 'owns', 'dst': name},
             'property': 'id', 'disabled': name == 'Drafts'}
            for name in ['Photos', 'Diagrams', 'Drafts']])
        indexes = loader.get_existing_indices()['connection']
        self.assertEqual(len(indexes), 2)
        self.assertEqual(
            indexes[('owns', 'entity', 'People', 'image', 'Photos')], {'id'})

    @unittest.skipUnless(os.getenv('ADB_COMPAT_ENDPOINTS') or os.getenv('SDK_LIVE_NATIVE_PORTS'),
                         'Configure a disposable database to exercise live CSV loaders')
    def test_live_csv_indexing_and_ingestion(self):
        from uuid import uuid4
        from aperturedb.EntityDataCSV import EntityDataCSV
        from test_HelperCompatibility import endpoint_client

        if os.getenv('ADB_COMPAT_ENDPOINTS'):
            endpoints = json.loads(os.environ['ADB_COMPAT_ENDPOINTS'])
        else:
            endpoints = [
                {'port': int(port)} for port in os.environ['SDK_LIVE_NATIVE_PORTS'].split(',')]
        for endpoint in endpoints:
            with self.subTest(port=endpoint['port'], rest=endpoint.get('rest', False)):
                client = endpoint_client(endpoint)
                prefix = 'SDKCSV' + uuid4().hex
                prop = 'csv_' + uuid4().hex[:12]
                people, files, edge = prefix + 'People', prefix + 'Files', prefix + 'Owns'
                legacy = is_legacy(client)
                classes = edge if legacy else {'src': people,
                                               'connection': edge, 'dst': files}
                target = None if legacy else {'src': 'entity', 'dst': 'blob'}
                try:
                    loader = ParallelLoader(client)
                    entities = self.data(EntityDataCSV, [
                                         'EntityClass', prop, 'constraint_' + prop], [people, 'person', 'person'])
                    loader.ingest(entities, numthreads=1, stats=False)
                    self.assertEqual(loader.error_counter, 0)
                    blobs = self.data(BlobDataCSV, ['filename', prop, 'constraint_' + prop], [
                                      str(self.blob), 'file', 'file'], class_name=files)
                    loader.ingest(blobs, numthreads=1, stats=False)
                    self.assertEqual(loader.error_counter, 0)
                    columns = ['ConnectionClass', 'entity:' + people + '@' + prop,
                               'blob:' + files + '@' + prop, prop, 'constraint_' + prop]
                    connections = self.data(ConnectionDataCSV, columns, [
                                            edge, 'person', 'file', 'edge', 'edge'])
                    loader.ingest(connections, numthreads=1, stats=False)
                    self.assertEqual(loader.error_counter, 0)
                    answer, _ = client.query(
                        [{'FindConnection': {'with_class': edge, 'results': {'count': True}}}])
                    self.assertEqual(answer[0]['FindConnection']['count'], 1)
                    identity = edge if legacy else (
                        edge, 'entity', people, 'blob', files)
                    self.assertIn(
                        identity, loader.get_existing_indices()['connection'])
                    utils = loader.utils
                    indexes = utils.get_indexes(
                        target or 'connection', classes, prop)
                    self.assertEqual([index['class']
                                     for index in indexes], [classes])
                    self.assertIn(edge, utils.visualize_schema().source)
                    self.assertTrue(utils.remove_connection_index(
                        classes, prop, target=target))
                    self.assertTrue(utils.create_connection_index(
                        classes, prop, target=target))
                    self.assertTrue(utils.remove_connection_index(
                        classes, prop, target=target))
                    self.assertTrue(utils.remove_entity_index(people, prop))
                    self.assertTrue(utils.remove_entity_index(
                        '_Blob' if legacy else 'blob:' + files, prop))
                finally:
                    try:
                        deletion = {'constraints': ['$' + prop, '==', 'file']}
                        if not legacy:
                            deletion['with_class'] = files
                        answer, _ = client.query([
                            {'DeleteConnection': {'with_class': edge}},
                            {'DeleteEntity': {'with_class': people}},
                            {'DeleteBlob': deletion}])
                        self.assertTrue(client.last_query_ok(), answer)
                    finally:
                        client.close()

    def test_clip_model_preserves_exclusive_stop_and_subsecond_offsets(self):
        for kind, field, start, stop, expected in (
                (RangeType.FRAME, "frame_number_range", 9, 10, (9, 10)),
                (RangeType.FRACTION, "time_fraction_range", 0.25, 1.0, (0.25, 1.0)),
                (RangeType.TIME, "time_offset_range", 240.000001, 244.3441,
                 ("00:04:00.000001", "00:04:04.344100")),
                (RangeType.TIME, "time_offset_range", 3599.75, 3600,
                 ("00:59:59.750000", "01:00:00.000000"))):
            with self.subTest(kind=kind, start=start, stop=stop):
                clip = ClipDataModel(range_type=kind, start=start, stop=stop)
                commands, blobs, _ = generate_add_query(
                    clip, index=2, parent=1)
                body = commands[0]["AddClip"]
                self.assertEqual(body["video_ref"], 1)
                self.assertEqual(
                    body[field], {"start": expected[0], "stop": expected[1]})
                self.assertEqual(blobs, [])

    def test_clip_model_rejects_invalid_ranges(self):
        for kind, start, stop in (
                (RangeType.FRAME, -1, 1), (RangeType.FRAME, 0.25, 1),
                (RangeType.FRAME, 2, 2), (RangeType.FRACTION, 0, 1.5),
                (RangeType.FRACTION, 0.5, 0.25), (RangeType.TIME, 1, 1),
                (RangeType.TIME, 1, 1.0000001)):
            with self.subTest(kind=kind, start=start, stop=stop), self.assertRaises(ValueError):
                clip = ClipDataModel(range_type=kind, start=start, stop=stop)
                generate_add_query(clip, index=2, parent=1)

    def test_descriptor_model_preserves_engine_settings_and_metadata(self):
        model = DescriptorSetDataModel(name="Embeddings", dimensions=8,
                                       metric=["L2", "CS"], engines={"acorn": {"efSearch": 64}})
        commands, blobs, _ = generate_add_query(model)
        self.assertEqual(commands, [{"CreateIndex": {
            "target": "descriptor", "class": "Embeddings", "property": "_blob", "kind": "acorn",
            "params": {"dimensions": 8, "metric": ["L2", "CS"], "efSearch": 64},
            "metadata": {"id": model.id}}}])
        self.assertEqual(blobs, [])

        model = DescriptorSetDataModel(name="Embeddings", dimensions=8)
        commands, _, _ = generate_add_query(model)
        index = commands[0]["CreateIndex"]
        self.assertEqual(index["kind"], "ivf")
        self.assertEqual(index["params"], {"dimensions": 8, "metric": ["CS"]})

        empty_engines = DescriptorSetDataModel(
            name="Embeddings", dimensions=8, engines={})
        with self.assertRaisesRegex(ValueError, "at least one"):
            generate_add_query(empty_engines)

        empty_metric = DescriptorSetDataModel(
            name="Embeddings", dimensions=8, metric=[])
        commands, _, _ = generate_add_query(empty_metric)
        self.assertEqual(commands[0]["CreateIndex"]["params"]["metric"], [])

    def test_model_queries_use_model_class_and_native_descriptor_scope(self):
        class Photo(ImageDataModel):
            class_name = 'Photos'

        photo = Photo(url=str(self.blob))
        query, blobs, _ = generate_add_query(photo)
        self.assertEqual(query[0]['AddImage']['class'], 'Photos')
        self.assertEqual(blobs, [self.blob.read_bytes()])
        cached, blobs, _ = generate_add_query(photo, cached=[photo.id])
        self.assertEqual(cached[0]['FindImage']['with_class'], 'Photos')
        self.assertFalse(blobs)
        definition = DescriptorSetDataModel(name='Faces', dimensions=2)
        query, _, _ = generate_add_query(definition)
        self.assertEqual(query[0]['CreateIndex']['class'], 'Faces')
        self.assertNotIn('_ref', query[0]['CreateIndex'])
        with self.assertRaisesRegex(ValueError, 'graph objects'):
            generate_add_query(definition, parent=1)
        descriptor = DescriptorDataModel(vector=[1.0, 2.0], set=definition)
        query, _, _ = generate_add_query(descriptor)
        self.assertEqual(query[0]['AddDescriptor']['class'], 'Faces')


if __name__ == '__main__':
    unittest.main()
