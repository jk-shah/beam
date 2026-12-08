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

"""Regression tests for behavior that only shows with Java expansion or Prism.

The CLI falls back to skipping Java expansion and to the in-process Python
runner when Java or Prism are unavailable (for example in a sandbox), which
hid each of these bugs. The tests check the emitted YAML or the Beam
constructs directly so they don't depend on Java or Prism being present.
"""

from __future__ import annotations

import io
import json
import os
import shutil
import sys
import tempfile
import unittest
from unittest import mock

import yaml

import apache_beam as beam
from apache_beam.cli import check_cmd
from apache_beam.cli import dedup
from apache_beam.cli import main as cli_main
from apache_beam.cli import pipe_sql
from apache_beam.cli import uris
from apache_beam.cli import windowing


def _run_cli(argv):
  out_buf, err_buf = io.StringIO(), io.StringIO()
  with mock.patch.dict(os.environ, {'BEAM_NO_CONFIG': '1'}, clear=False):
    with mock.patch.object(sys, 'stdout', out_buf), mock.patch.object(
        sys, 'stderr', err_buf):
      try:
        ret = cli_main.main(argv)
        code = int(ret) if isinstance(ret, int) else 0
      except SystemExit as exc:
        code = int(exc.code) if isinstance(exc.code, int) else 1
  return code, out_buf.getvalue(), err_buf.getvalue()


def _no_expansion_service():
  from apache_beam.utils import subprocess_server
  return mock.patch.object(
      subprocess_server.SubprocessServer,
      'start',
      side_effect=AssertionError('an expansion service was started'))


def _emitted_transforms(yaml_text):
  return yaml.safe_load(yaml_text)['pipeline']['transforms']


class _TmpDirTest(unittest.TestCase):
  def setUp(self):
    self.tmp = tempfile.mkdtemp()
    self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)

  def _write(self, name, text):
    path = os.path.join(self.tmp, name)
    with open(path, 'w', encoding='utf-8') as f:
      f.write(text)
    return path


class StreamJsonSchemaTest(_TmpDirTest):
  """Beam's Kafka and Pub/Sub readers refuse JSON without a schema."""
  def test_detector(self):
    spec = {
        'pipeline': {
            'transforms': [
                {
                    'name': 'A',
                    'type': 'ReadFromKafka',
                    'config': {
                        'format': 'JSON'
                    }
                },
                {
                    'type': 'ReadFromPubSub', 'config': {
                        'format': 'json'
                    }
                },
                {
                    'type': 'ReadFromKafka',
                    'config': {
                        'format': 'JSON', 'schema': '{}'
                    }
                },
                {
                    'type': 'ReadFromKafka',
                    'config': {
                        'format': 'AVRO',
                        'confluent_schema_registry_url': 'https://sr'
                    }
                },
                {
                    'type': 'ReadFromPubSub', 'config': {
                        'format': 'STRING'
                    }
                },
            ]
        }
    }
    self.assertEqual(
        check_cmd.stream_reads_missing_json_schema(spec),
        ['A', 'ReadFromPubSub'])

  def test_emit_yaml_fails_early_without_schema(self):
    with _no_expansion_service():
      rc, _, err = _run_cli([
          'pipe',
          '--from',
          'kafka://broker:9092/payments',
          '--to',
          f'{self.tmp}/out.jsonl',
          '--emit-yaml',
      ])
    self.assertEqual(rc, cli_main.EXIT_USAGE)
    self.assertIn('without a schema', err)

  def test_kafka_schema_mapping_becomes_a_json_string(self):
    ep = uris.parse_endpoint(
        'kafka://broker:9092/payments',
        is_read=True,
        options={
            'schema': {
                'type': 'object', 'properties': {
                    'id': {
                        'type': 'string'
                    }
                }
            }
        })
    self.assertIsInstance(ep.config['schema'], str)
    self.assertEqual(json.loads(ep.config['schema'])['type'], 'object')

  def test_schema_registry_defaults_the_subject(self):
    # Beam's ReadFromKafka requires a subject along with the registry URL.
    ep = uris.parse_endpoint(
        'kafka://broker:9092/orders?schema_registry=https://sr:8081',
        is_read=True)
    self.assertEqual(
        ep.config['confluent_schema_registry_subject'], 'orders-value')
    ep = uris.parse_endpoint(
        'kafka://broker:9092/orders?schema_registry=https://sr:8081'
        '&schema_registry_subject=custom',
        is_read=True)
    self.assertEqual(ep.config['confluent_schema_registry_subject'], 'custom')


class IcebergOptionsTest(unittest.TestCase):
  def test_dotted_options_become_catalog_or_hadoop_properties(self):
    # write_to_iceberg() has no `s3.region` argument; Beam rejected it.
    ep = uris.parse_endpoint(
        'iceberg://lake.t?warehouse=s3://bkt/wh',
        is_read=False,
        options={
            's3.region': 'us-east-1', 'fs.gs.project.id': 'p'
        })
    self.assertNotIn('s3.region', ep.config)
    self.assertEqual(ep.config['catalog_properties']['s3.region'], 'us-east-1')
    self.assertEqual(ep.config['config_properties'], {'fs.gs.project.id': 'p'})


class PortableSqlTest(_TmpDirTest):
  """The emitted `Sql` query must be valid Beam SQL (Calcite)."""
  def test_single_input_query_uses_pcollection(self):
    csv_path = self._write('data.csv', 'a,b\n1,2\n')
    rc, out, err = _run_cli(['pipe', '--from', csv_path, '--select', 'a',
                             '--dry-run'])
    self.assertEqual(rc, 0, err)
    sql = next(t for t in _emitted_transforms(out) if t['type'] == 'Sql')
    self.assertIsInstance(sql['input'], str)
    self.assertEqual(sql['config']['query'], 'SELECT a FROM PCOLLECTION')

  def test_single_input_rewrite_keeps_columns_named_like_the_table(self):
    csv_path = self._write('data.csv', 'data,b\n1,2\n')
    rc, out, err = _run_cli([
        'pipe', '--from', csv_path, '--sql',
        'SELECT data.data, data FROM data', '--dry-run'
    ])
    self.assertEqual(rc, 0, err)
    sql = next(t for t in _emitted_transforms(out) if t['type'] == 'Sql')
    self.assertEqual(
        sql['config']['query'],
        'SELECT PCOLLECTION.data, data FROM PCOLLECTION')

  def test_group_by_ordinals_are_resolved(self):
    resolve = pipe_sql._resolve_group_by_ordinals
    self.assertEqual(
        resolve('SELECT a, b, SUM(x) AS s FROM t GROUP BY 1, 2'),
        'SELECT a, b, SUM(x) AS s FROM t GROUP BY a, b')
    self.assertEqual(
        resolve(
            "SELECT COALESCE(c.t, 'X') AS t, COUNT(*) AS n FROM o "
            'LEFT JOIN c ON o.k = c.k GROUP BY 1 ORDER BY n DESC'),
        "SELECT COALESCE(c.t, 'X') AS t, COUNT(*) AS n FROM o "
        "LEFT JOIN c ON o.k = c.k GROUP BY COALESCE(c.t, 'X') ORDER BY n DESC")
    for unchanged in ('SELECT a FROM t GROUP BY a',
                      'SELECT * FROM t GROUP BY 1',
                      'SELECT a FROM t GROUP BY 3',
                      "SELECT 'GROUP BY 1' AS s FROM t"):
      self.assertEqual(resolve(unchanged), unchanged)

  def test_mixed_format_glob_reads_one_file_per_transform(self):
    os.makedirs(os.path.join(self.tmp, 'mixed'))
    self._write('mixed/a.csv', 'id,v\n1,2\n')
    self._write('mixed/b.csv', 'id,v\n3,4\n')
    self._write('mixed/c.jsonl', '{"id": 5, "v": 6}\n')
    rc, out, err = _run_cli([
        'pipe', '--from', f'{self.tmp}/mixed/*', '--sql',
        'SELECT * FROM PCOLLECTION', '--emit-yaml'
    ])
    self.assertEqual(rc, 0, err)
    reads = [
        t for t in _emitted_transforms(out)
        if t['type'] in ('ReadFromCsv', 'ReadFromJson')
    ]
    self.assertEqual(len(reads), 3)
    for read in reads:
      self.assertIsInstance(read['config']['path'], str)


class PipelineTempDirTest(_TmpDirTest):
  def test_dry_runs_delete_the_pipeline_temp_dir(self):
    # Beam deletes Pipeline.local_tempdir (staged Java expansion jars, hundreds
    # of MB each) only in run(); dry runs build without running.
    created = []
    orig_init = beam.Pipeline.__init__

    def tracking_init(pipeline, *args, **kwargs):
      orig_init(pipeline, *args, **kwargs)
      created.append(pipeline.local_tempdir)

    csv_path = self._write('in.csv', 'a,b\n1,2\n')
    with mock.patch.object(beam.Pipeline, '__init__', tracking_init):
      rc, _, err = _run_cli([
          'pipe', '--from', csv_path, '--to',
          os.path.join(self.tmp, 'out.jsonl'), '--dry-run'
      ])
    self.assertEqual(rc, 0, err)
    self.assertTrue(created)
    for tempdir in created:
      self.assertFalse(os.path.exists(tempdir), tempdir)


class JdbcDryRunTest(_TmpDirTest):
  def test_schema_registry_reads_are_not_built_during_dry_runs(self):
    # Expansion fetches the Avro schema from the registry.
    reg = {
        'type': 'ReadFromKafka',
        'config': {
            'confluent_schema_registry_url': 'https://sr'
        }
    }
    self.assertEqual(
        check_cmd.transforms_connecting_while_building(reg), ['ReadFromKafka'])
    self.assertEqual(
        check_cmd.transforms_connecting_while_building({
            'type': 'ReadFromKafka', 'config': {
                'schema': '{}'
            }
        }), [])

  def test_streaming_dlq_file_writes_are_windowed(self):
    from apache_beam.cli import dlq
    spec = {
        'options': {
            'streaming': True
        },
        'pipeline': {
            'transforms': [
                {
                    'name': 'WriteDlq', 'type': 'WriteToJson'
                },
                {
                    'name': 'WriteSink', 'type': 'WriteToJson'
                },
                {
                    'name': 'WriteDlqBq', 'type': 'WriteToBigQuery'
                },
            ]
        }
    }
    dlq.window_streaming_dlq_writes(spec)
    t = spec['pipeline']['transforms']
    self.assertEqual(t[0]['windowing'], {'type': 'fixed', 'size': '60s'})
    self.assertNotIn('windowing', t[1])
    self.assertNotIn('windowing', t[2])
    batch = {
        'pipeline': {
            'transforms': [{
                'name': 'WriteDlq', 'type': 'WriteToJson'
            }]
        }
    }
    dlq.window_streaming_dlq_writes(batch)
    self.assertNotIn('windowing', batch['pipeline']['transforms'][0])

  def test_jdbc_reads_are_not_built_during_dry_runs(self):
    for t in ('ReadFromPostgres',
              'ReadFromMySql',
              'ReadFromJdbc',
              'ReadFromOracle',
              'ReadFromSqlServer'):
      self.assertEqual(
          check_cmd.transforms_connecting_while_building({'type': t}), [t])
    with _no_expansion_service(), mock.patch.dict(
        os.environ, {'BEAM_POSTGRES_USER': 'u', 'BEAM_POSTGRES_PASSWORD': 'x'}):
      rc, out, err = _run_cli([
          'pipe',
          '--from',
          'postgres://db.internal:5432/prod?table=public.orders',
          '--to',
          f'{self.tmp}/out.jsonl',
          '--emit-yaml',
          '--json',
      ])
    self.assertEqual(rc, 0, err)
    env = json.loads(out)
    self.assertTrue(
        any('no connection was made' in w for w in env['warnings']),
        env['warnings'])


class DedupeTimestampTest(unittest.TestCase):
  def test_bounded_dedupe_groups_at_the_earliest_timestamp(self):
    # The winners are re-stamped to their event time after grouping; grouping
    # at the end of the window would make them droppably late downstream.
    p = beam.Pipeline()
    rows = p | beam.Create([beam.Row(event_id='a', ts=1)])
    _ = rows | dedup.cli_deduplicate(keys=['event_id'])
    from apache_beam.portability.api import beam_runner_api_pb2
    output_times = {
        ws.output_time
        for ws in p.to_runner_api().components.windowing_strategies.values()
    }
    self.assertIn(beam_runner_api_pb2.OutputTime.EARLIEST_IN_PANE, output_times)


class WatermarkLagReplayTest(_TmpDirTest):
  def test_detects_watermark_lag(self):
    yaml_text = yaml.safe_dump({
        'pipeline': {
            'transforms': [{
                'type': 'CliWindowInto',
                'config': {
                    'windowing': {
                        'type': 'fixed', 'size': '60s'
                    },
                    'watermark_lag': '5s'
                }
            }]
        }
    })
    self.assertTrue(windowing.uses_watermark_lag_replay(yaml_text))
    self.assertFalse(
        windowing.uses_watermark_lag_replay(
            yaml_text.replace('watermark_lag', 'allowed_lateness')))
    self.assertFalse(windowing.uses_watermark_lag_replay(None))

  def test_replay_runs_in_order_even_when_prism_is_available(self):
    from apache_beam.cli import pipe_spec
    src = self._write(
        'stream.jsonl',
        '{"id": 1, "ts": 10}\n{"id": 2, "ts": 90}\n'
        '{"id": 3, "ts": 20}\n')
    spec = pipe_spec.build_pipe_spec(
        src,
        os.path.join(self.tmp, 'out.jsonl'),
        dlq_sink=os.path.join(self.tmp, 'dlq.jsonl'),
        late_data_dlq=os.path.join(self.tmp, 'late.jsonl'),
        timestamp_col='ts',
        window='fixed:60s',
        allowed_lateness='10s',
        watermark_lag='5s',
        include_counters=True)
    path = self._write('p.yaml', yaml.safe_dump(spec.spec, sort_keys=False))
    with mock.patch.object(cli_main,
                           '_can_use_prism_locally',
                           return_value=True):
      rc, out, err = _run_cli(['run', path, '--json'])
    self.assertEqual(rc, 0, err)
    env = json.loads(out)
    self.assertTrue(
        any('in input order' in w for w in env['warnings']), env['warnings'])
    self.assertEqual(env['metrics']['dlq_rows'], 1)


if __name__ == '__main__':
  unittest.main()
