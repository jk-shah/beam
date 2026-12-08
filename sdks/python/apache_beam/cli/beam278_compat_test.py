#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

"""Regression tests for running the CLI on Beam 2.76-2.78 and new JDKs."""

from __future__ import annotations

import io
import json
import os
import shutil
import sys
import tempfile
import typing
import unittest
from unittest import mock

import pyarrow as pa
import pyarrow.parquet as pq

from apache_beam.cli import check_cmd
from apache_beam.cli import enrich
from apache_beam.cli import main as cli_main

_DEBEZIUM_YAML = '''
pipeline:
  type: chain
  transforms:
    - type: ReadFromDebezium
      config:
        connector: POSTGRES
        host: pg.internal
        port: 5432
        table: public.orders
        username: replicator
        password: secret
    - type: LogForTesting
'''


class _Order(typing.NamedTuple):
  user_id: str


def _run_cli(argv, env=None):
  out_buf, err_buf = io.StringIO(), io.StringIO()
  merged = {'BEAM_NO_CONFIG': '1'}
  merged.update(env or {})
  with mock.patch.dict(os.environ, merged, clear=False):
    with mock.patch.object(sys, 'stdout', out_buf), mock.patch.object(
        sys, 'stderr', err_buf):
      try:
        ret = cli_main.main(argv)
        code = int(ret) if isinstance(ret, int) else 0
      except SystemExit as exc:
        code = int(exc.code) if isinstance(exc.code, int) else 1
  return code, out_buf.getvalue(), err_buf.getvalue()


def _no_expansion_service():
  """Fails the test if any Java/Python expansion service is started."""
  from apache_beam.utils import subprocess_server
  return mock.patch.object(
      subprocess_server.SubprocessServer,
      'start',
      side_effect=AssertionError('an expansion service was started'))


def _write_delta_table(path):
  """Writes a minimal Delta table that follows the Delta protocol."""
  log_dir = os.path.join(path, '_delta_log')
  os.makedirs(log_dir)
  data = os.path.join(path, 'part-0.parquet')
  pq.write_table(pa.Table.from_pylist([{'id': 1, 'qty': 2}]), data)
  schema = json.dumps({
      'type': 'struct',
      'fields': [
          {
              'name': 'id', 'type': 'long', 'nullable': False, 'metadata': {}
          },
          {
              'name': 'qty', 'type': 'long', 'nullable': True, 'metadata': {}
          },
      ],
  })
  actions = [
      {
          'protocol': {
              'minReaderVersion': 1, 'minWriterVersion': 2
          }
      },
      {
          'metaData': {
              'id': 't',
              'format': {
                  'provider': 'parquet', 'options': {}
              },
              'schemaString': schema,
              'partitionColumns': [],
              'configuration': {
                  'delta.enableChangeDataFeed': 'true'
              },
          }
      },
      {
          'add': {
              'path': 'part-0.parquet',
              'partitionValues': {},
              'size': os.path.getsize(data),
              'modificationTime': 1700000000000,
              'dataChange': True,
          }
      },
  ]
  with open(os.path.join(log_dir, '%020d.json' % 0), 'w',
            encoding='utf-8') as f:
    f.write('\n'.join(json.dumps(a) for a in actions) + '\n')


class ConnectsWhileBuildingTest(unittest.TestCase):
  """Beam's ReadFromDebezium samples the live database at expansion time."""
  def setUp(self):
    self.tmp = tempfile.mkdtemp()
    self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)

  def test_detects_nested_debezium_in_text_and_parsed_specs(self):
    self.assertEqual(
        check_cmd.transforms_connecting_while_building(_DEBEZIUM_YAML),
        ['ReadFromDebezium'])
    nested = {
        'pipeline': {
            'transforms': [{
                'type': 'composite',
                'transforms': [{
                    'type': 'ReadFromDebezium'
                }]
            }]
        }
    }
    self.assertEqual(
        check_cmd.transforms_connecting_while_building(nested),
        ['ReadFromDebezium'])
    self.assertEqual(
        check_cmd.transforms_connecting_while_building('a: [unclosed'), [])
    self.assertEqual(
        check_cmd.transforms_connecting_while_building({'type': 'ReadFromCsv'}),
        [])

  def test_emit_yaml_never_connects_to_the_database(self):
    with _no_expansion_service():
      rc, out, err = _run_cli([
          'pipe',
          '--from',
          'postgres://pg.internal:5432/prod?table=public.orders',
          '--to',
          f'iceberg://lake.orders?warehouse={self.tmp}/wh',
          '--cdc',
          '--primary-key',
          'order_id',
          '--emit-yaml',
          '--json',
      ],
                              env={
                                  'BEAM_POSTGRES_USER': 'replicator',
                                  'BEAM_POSTGRES_PASSWORD': 'wal-secret',
                              })
    self.assertEqual(rc, 0, err)
    self.assertNotIn('wal-secret', out)
    env = json.loads(out)
    self.assertIn('ReadFromDebezium', env['outputs']['yaml'])
    self.assertTrue(
        any('no connection was made' in w for w in env['warnings']),
        env['warnings'])

  def test_dry_run_still_rejects_invalid_yaml(self):
    with mock.patch.object(check_cmd,
                           'run_check',
                           side_effect=check_cmd.CheckError('bad spec')):
      with self.assertRaisesRegex(cli_main._CliError, 'bad spec'):
        cli_main._static_check_yaml(_DEBEZIUM_YAML)

  def test_check_plan_skips_expansion(self):
    path = os.path.join(self.tmp, 'p.yaml')
    with open(path, 'w', encoding='utf-8') as f:
      f.write(_DEBEZIUM_YAML)
    with _no_expansion_service():
      result = check_cmd.run_check(path, expand_plan=True)
    self.assertIsNone(result['expanded_top_level_transforms'])
    self.assertIn('no connection was made', result['plan_skipped_reason'])


class SpannerChangeStreamTest(unittest.TestCase):
  """Beam's YAML ReadFromSpannerCDC (2.77+) needs a table and a start time,
  and reads the table schema from Spanner while the pipeline is built."""
  def test_uri_requires_table_and_defaults_start_at(self):
    from apache_beam.cli import uris
    with self.assertRaisesRegex(uris.UriError, 'change_stream=STREAM&table'):
      uris.parse_endpoint(
          'spanner://p/i/db?change_stream=cs', is_read=True, cdc=True)
    ep = uris.parse_endpoint(
        'spanner://p/i/db?change_stream=cs&table=orders',
        is_read=True,
        cdc=True)
    self.assertEqual(ep.yaml_type, 'ReadFromSpannerCDC')
    self.assertRegex(
        ep.config['start_at'], r'^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$')
    ep = uris.parse_endpoint(
        'spanner://p/i/db?change_stream=cs&table=orders'
        '&start_at=2026-01-01T00:00:00Z',
        is_read=True,
        cdc=True)
    self.assertEqual(ep.config['start_at'], '2026-01-01T00:00:00Z')

  def test_emit_yaml_does_not_query_spanner(self):
    tmp = tempfile.mkdtemp()
    self.addCleanup(shutil.rmtree, tmp, ignore_errors=True)
    with _no_expansion_service():
      rc, out, err = _run_cli([
          'pipe',
          '--from',
          'spanner://demo-proj/prod-inst/shop-db'
          '?change_stream=orders_cs&table=orders',
          '--to',
          f'iceberg://lake.orders?warehouse={tmp}/wh',
          '--cdc',
          '--primary-key',
          'id',
          '--emit-yaml',
          '--json',
      ])
    self.assertEqual(rc, 0, err)
    env = json.loads(out)
    self.assertIn('ReadFromSpannerCDC', env['outputs']['yaml'])
    self.assertIn('start_at:', env['outputs']['yaml'])
    self.assertTrue(
        any('no connection was made' in w for w in env['warnings']),
        env['warnings'])


class ExpansionJvmTest(unittest.TestCase):
  def test_expansion_heap_is_large_enough_for_expansion_responses(self):
    # -Xmx also caps direct buffer memory; 256m made SQL, Iceberg and Delta
    # expansion fail with "Server sendMessage() failed".
    opts = cli_main._EXPANSION_JAVA_TOOL_OPTIONS
    self.assertRegex(opts, r'^-Xmx\d+[gG]$')
    self.assertGreaterEqual(int(opts[4:-1]), 1)


class EnrichTypeHintTest(unittest.TestCase):
  def test_enrich_accepts_schema_rows(self):
    # Schema'd PCollections hold generated NamedTuples, not beam.Row; Beam
    # 2.78 resolves string annotations, so a beam.Row hint would reject them.
    import apache_beam as beam
    from apache_beam.typehints import decorators
    hints = decorators.IOTypeHints.from_callable(enrich._CliEnrichDoFn.process)
    self.assertNotIn(beam.Row, hints.input_types[0])

    cfg = enrich.parse_enrich_config({
        'handler': 'file',
        'path': os.devnull,
        'key': 'user_id',
        'columns': ['tier'],
    })
    p = beam.Pipeline()
    _ = (
        p | beam.Create([_Order('u1')]).with_output_types(_Order)
        | 'Enrich' >> beam.ParDo(enrich._CliEnrichDoFn(cfg)))


class DeltaOnNewJavaTest(unittest.TestCase):
  def setUp(self):
    self.tmp = tempfile.mkdtemp()
    self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
    self.table = os.path.join(self.tmp, 'orders')
    _write_delta_table(self.table)

  def test_emit_yaml_skips_delta_expansion_on_java_24_plus(self):
    with mock.patch.object(cli_main, '_local_java_major', return_value=25), \
        _no_expansion_service():
      rc, out, err = _run_cli([
          'pipe',
          '--from',
          f'delta://{self.table}?start_version=0&end_version=0',
          '--to',
          f'iceberg://shop.orders?warehouse={self.tmp}/wh',
          '--cdc',
          '--primary-key',
          'id',
          '--emit-yaml',
          '--json',
      ])
    self.assertEqual(rc, 0, err)
    env = json.loads(out)
    self.assertIn('ReadFromDeltaCDC', env['outputs']['yaml'])
    self.assertTrue(
        any('fails on Java 25' in w for w in env['warnings']), env['warnings'])

  def test_get_subject_errors_explain_the_java_version(self):
    path = os.path.join(self.tmp, 'p.yaml')
    with open(path, 'w', encoding='utf-8') as f:
      f.write(
          'pipeline:\n  type: chain\n  transforms:\n'
          '    - type: Create\n      config: {elements: [1]}\n')
    from apache_beam.yaml import main as yaml_main
    with mock.patch.object(
        yaml_main,
        'build_pipeline_components_from_argv',
        side_effect=RuntimeError(
            'java.lang.UnsupportedOperationException: getSubject is not '
            'supported')):
      rc, _, err = _run_cli(['run', path])
    self.assertEqual(rc, cli_main.EXIT_USAGE)
    self.assertIn('Java 17 or 21', err)


if __name__ == '__main__':
  unittest.main()
