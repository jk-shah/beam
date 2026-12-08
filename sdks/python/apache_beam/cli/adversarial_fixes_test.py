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

"""Regression tests for data-loss, secret and sandbox bugs found in review."""

from __future__ import annotations

import io
import json
import os
import shutil
import sys
import tempfile
import time
import tokenize
import unittest
from unittest import mock

from apache_beam.cli import cdc
from apache_beam.cli import check_cmd
from apache_beam.cli import dlq
from apache_beam.cli import inspect_cmd
from apache_beam.cli import main as cli_main
from apache_beam.cli import output

try:
  import jinja2  # pylint: disable=unused-import
except ImportError:
  jinja2 = None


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


class _TempDirTest(unittest.TestCase):
  def setUp(self):
    self.tmp = tempfile.mkdtemp(prefix='beam_cli_review_')
    self.addCleanup(shutil.rmtree, self.tmp, True)
    self._old_cwd = os.getcwd()
    os.chdir(self.tmp)
    self.addCleanup(os.chdir, self._old_cwd)

  def write(self, name, text):
    with open(name, 'w', encoding='utf-8') as f:
      f.write(text)

  def read(self, name):
    with open(name, encoding='utf-8') as f:
      return f.read()


class LiteralSinkPathTest(_TempDirTest):
  """`--to` paths are literal, even with glob characters in them."""
  def test_replace_with_brackets_writes_file_and_keeps_siblings(self):
    self.write('in.csv', 'id,name\n1,a\n2,b\n')
    self.write('p[1].csv', 'old,data\n9,9\n')
    self.write('p1.csv', 'sibling\n')
    code, _, err = _run_cli(
        ['pipe', 'in.csv', '--to', 'p[1].csv', '--if-exists', 'replace'])
    self.assertEqual(code, 0, err)
    self.assertIn('1,a', self.read('p[1].csv'))
    self.assertEqual(self.read('p1.csv'), 'sibling\n')

  def test_question_mark_sink_is_written(self):
    self.write('in.csv', 'id,name\n1,a\n')
    code, _, err = _run_cli(['pipe', 'in.csv', '--to', 'q?.csv'])
    self.assertEqual(code, 0, err)
    self.assertTrue(os.path.exists('q?.csv'))

  def test_wildcard_prefix_does_not_own_other_files(self):
    self.assertFalse(cli_main._is_owned_by_prefix('/d/p1.csv', '/d/p[1].csv'))
    self.assertTrue(
        cli_main._is_owned_by_prefix(
            '/d/p[1].csv-00000-of-00002', '/d/p[1].csv'))


class DeadLetterTargetTest(_TempDirTest):
  def test_dlq_cannot_be_the_input(self):
    self.write('good.csv', 'id,v\n1,a\n2,b\n')
    code, _, err = _run_cli(['pipe', 'good.csv', 'out.csv', '--dlq', 'good.csv'])
    self.assertEqual(code, cli_main.EXIT_USAGE)
    self.assertIn('is also an input', err)
    self.assertEqual(self.read('good.csv'), 'id,v\n1,a\n2,b\n')

  def test_dlq_cannot_be_the_output(self):
    self.write('good.csv', 'id,v\n1,a\n')
    code, _, err = _run_cli(['pipe', 'good.csv', 'o.csv', '--dlq', 'o.csv'])
    self.assertEqual(code, cli_main.EXIT_USAGE)
    self.assertIn('same file as --to', err)

  def test_existing_dlq_follows_if_exists_fail(self):
    self.write('good.csv', 'id,v\n1,a\n')
    self.write('keep.jsonl', 'PRECIOUS\n')
    code, _, err = _run_cli(
        ['pipe', 'good.csv', 'out.jsonl', '--dlq', 'keep.jsonl'])
    self.assertEqual(code, cli_main.EXIT_USAGE)
    self.assertIn('already exists', err)
    self.assertEqual(self.read('keep.jsonl'), 'PRECIOUS\n')
    self.assertFalse(os.path.exists('out.jsonl'))


class ReplaceKeepsOldOutputOnFailureTest(_TempDirTest):
  def test_snapshot_removes_only_files_the_job_did_not_rewrite(self):
    self.write('o.csv-00000-of-00002', 'old0\n')
    self.write('o.csv-00001-of-00002', 'old1\n')
    self.write('o.csv.bak', 'unrelated\n')
    snap = cli_main._snapshot_outputs('o.csv')
    self.assertEqual(
        sorted(snap), ['o.csv-00000-of-00002', 'o.csv-00001-of-00002'])
    time.sleep(0.01)
    self.write('o.csv-00000-of-00002', 'rewritten\n')
    cli_main._remove_unchanged_outputs(snap)
    self.assertEqual(self.read('o.csv-00000-of-00002'), 'rewritten\n')
    self.assertFalse(os.path.exists('o.csv-00001-of-00002'))
    self.assertTrue(os.path.exists('o.csv.bak'))

  def test_failed_unstaged_replace_keeps_old_output(self):
    self.write('in.csv', 'id,name\n1,a\n2,b\n')
    self.write('o.csv-00000-of-00001', 'precious,data\n')
    code, _, _ = _run_cli([
        'pipe',
        'in.csv',
        '--to',
        'o.csv',
        '--to-opt',
        'num_shards=1',
        '--if-exists',
        'replace',
        '--where',
        'name > 5'
    ])
    self.assertNotEqual(code, 0)
    self.assertEqual(self.read('o.csv-00000-of-00001'), 'precious,data\n')


@unittest.skipIf(jinja2 is None, 'jinja2 is not installed')
class JinjaDatetimeGlobalTest(unittest.TestCase):
  def test_module_attributes_are_rejected(self):
    for bad in ('{{ datetime.sys }}',
                '{% set d = datetime %}{{ d.sys }}',
                "{{ datetime['sys'] }}",
                '{{ datetime }}'):
      with self.subTest(template=bad):
        with self.assertRaisesRegex(ValueError, 'datetime global'):
          output.validate_safe_jinja_template(bad)

  def test_datetime_types_still_work(self):
    rendered = output.safe_expand_jinja(
        "{{ datetime.datetime(2024, 1, 2).strftime('%Y') }} "
        '{{ (datetime.date(2024, 1, 2) + datetime.timedelta(days=1)) }}', {})
    self.assertEqual(rendered, '2024 2024-01-03')

  def test_render_global_exposes_no_modules(self):
    with self.assertRaises(ValueError):
      output.safe_expand_jinja('{{ datetime.sys }}', {})


class SecretRedactionTest(unittest.TestCase):
  def test_prefixed_and_camel_case_keys(self):
    text = (
        'sslmode=verify-full;sslpassword=KeyPass1;keyStorePassword=ks2;'
        'trustCertificateKeyStorePassword=ts3')
    clean = output.redact_inline_secrets(text)
    for secret in ('KeyPass1', 'ks2', 'ts3'):
      self.assertNotIn(secret, clean)
    self.assertIn('sslmode=verify-full', clean)

  def test_quoted_keys(self):
    for text in ('{"password": "hunter2"}',
                 "{'client_secret': 'hunter2'}",
                 '{db_password: hunter2}'):
      with self.subTest(text=text):
        self.assertNotIn('hunter2', output.redact_inline_secrets(text))

  def test_ordinary_keys_are_kept(self):
    text = 'max_tokens=5 tokenizer=x author=me'
    self.assertEqual(output.redact_inline_secrets(text), text)

  def test_error_messages_are_scrubbed(self):
    msg = output.scrub_error_message("bad config {'password': 'hunter2'}")
    self.assertNotIn('hunter2', msg)


class DryRunDoesNotRunFileCodeTest(_TempDirTest):
  def test_pytransform_is_not_built(self):
    marker = os.path.join(self.tmp, 'pwned')
    self.write(
        'pyt.yaml',
        'pipeline:\n'
        '  type: chain\n'
        '  transforms:\n'
        '    - type: Create\n'
        '      config:\n'
        '        elements: [1]\n'
        '    - type: PyTransform\n'
        '      config:\n'
        '        constructor: os.system\n'
        f'        args: ["touch {marker}"]\n')
    code, out, err = _run_cli(['run', 'pyt.yaml', '--dry-run'])
    self.assertFalse(os.path.exists(marker))
    self.assertEqual(code, 0, err)
    self.assertIn('--trust-providers', out + err)

  def test_detection(self):
    self.assertTrue(
        check_cmd.executes_code_while_building(
            'pipeline:\n  transforms:\n    - type: PyTransform\n'))
    self.assertTrue(
        check_cmd.executes_code_while_building(
            'providers:\n  - type: javaJar\n    config: {jar: x.jar}\n'
            '    transforms: {X: y}\n'
            'pipeline:\n  transforms:\n    - type: X\n'))
    self.assertFalse(
        check_cmd.executes_code_while_building(
            'pipeline:\n  transforms:\n    - type: Create\n'))


class PipelineOptionErrorsTest(unittest.TestCase):
  def test_bad_value_is_a_cli_error(self):
    with self.assertRaisesRegex(cli_main._CliError, 'num_workers'):
      cli_main._validate_pipeline_options(['--num_workers=abc'])

  def test_good_and_unknown_options_pass(self):
    cli_main._validate_pipeline_options(
        ['--num_workers=2', '--yaml_pipeline_file=x.yaml', '--not_a_flag=1'])


class CsvNumberInferenceTest(unittest.TestCase):
  def test_python_literal_syntax_is_text(self):
    for cell in ('2024_01', '0_7', '1_000', '\u0661\u0662', '0x10'):
      with self.subTest(cell=cell):
        self.assertFalse(dlq._is_int_cell(cell))
        self.assertFalse(dlq._is_float_cell(cell))

  def test_plain_numbers(self):
    for cell in ('0', '12', '-3', '+4', ' 12 '):
      self.assertTrue(dlq._is_int_cell(cell), cell)
    for cell in ('1.5', '-0.25', '.5', '1e5', '2.5E-3'):
      self.assertTrue(dlq._is_float_cell(cell), cell)
    self.assertFalse(dlq._is_int_cell('007'))
    self.assertFalse(dlq._is_float_cell('nan'))


class CsvHeaderPerFileTest(unittest.TestCase):
  def _records(self, text, header):
    kinds = {c: 'str' for c in header}
    return list(
        dlq.iter_csv_records(
            'f.csv', io.BytesIO(text.encode('utf-8')), header, kinds))

  def test_different_header_is_an_error_not_data(self):
    recs = self._records('name,country\nbob,france\n', ['name', 'city'])
    self.assertEqual(len(recs), 1)
    row, err = recs[0]
    self.assertIsNone(row)
    self.assertEqual(err['error_type'], 'HeaderMismatch')
    self.assertNotIn('bob', err['error'])

  def test_reordered_header_is_read_by_name(self):
    recs = self._records('city,name\nparis,ann\n', ['name', 'city'])
    self.assertEqual(recs, [({'name': 'ann', 'city': 'paris'}, None)])

  def test_leading_blank_line_before_header(self):
    recs = self._records('\nname,city\nann,paris\n', ['name', 'city'])
    self.assertEqual(recs, [({'name': 'ann', 'city': 'paris'}, None)])


class CdcSequenceOrderTest(unittest.TestCase):
  def test_int_and_float_sequences_share_one_scale(self):
    keys = [
        cdc.to_bq_hex_sequence(v)
        for v in (1700000000, 1700000000.5, 1700000001, 1700000001.25)
    ]
    self.assertEqual(keys, sorted(keys))
    self.assertEqual(
        cdc.to_bq_hex_sequence(1700000001.0),
        cdc.to_bq_hex_sequence(1700000001))

  def test_non_finite_float_uses_fallback(self):
    self.assertEqual(
        cdc.to_bq_hex_sequence(float('nan'), fallback_int=7),
        cdc.to_bq_hex_sequence(None, fallback_int=7))


class RemoteListingTimeoutTest(unittest.TestCase):
  def test_slow_listing_times_out(self):
    with mock.patch.object(inspect_cmd, '_REMOTE_LIST_TIMEOUT_SEC', 0.05):
      with self.assertRaisesRegex(TimeoutError, 'did not finish'):
        inspect_cmd._call_with_timeout(lambda: time.sleep(2), 'gs://b/x')

  def test_result_and_errors_pass_through(self):
    self.assertEqual(inspect_cmd._call_with_timeout(lambda: 3, 'gs://b'), 3)
    with self.assertRaises(KeyError):
      inspect_cmd._call_with_timeout(lambda: {}['x'], 'gs://b')


class JsonEnvelopeTest(unittest.TestCase):
  def test_non_finite_numbers_serialize(self):
    line = output._dump_json_line({'metrics': {'rtol': float('nan')}})
    self.assertEqual(json.loads(line), {'metrics': {'rtol': 'NaN'}})


@unittest.skipUnless(os.name == 'posix', 'POSIX permissions')
class OutputPermissionsTest(unittest.TestCase):
  def test_umask_limits_output_mode(self):
    old = os.umask(0o077)
    try:
      self.assertEqual(output.apply_umask(0o644), 0o600)
    finally:
      os.umask(old)


@unittest.skipIf(
    sys.version_info < (3, 12), 'needs the Python 3.12+ f-string tokenizer')
class Python311SyntaxTest(unittest.TestCase):
  """Python 3.11 (Beam's minimum) rejects backslashes and reused quotes
  inside f-string expressions; newer interpreters accept them silently."""
  def test_no_python312_only_fstrings(self):
    cli_dir = os.path.dirname(os.path.abspath(cli_main.__file__))
    problems = []
    for name in sorted(os.listdir(cli_dir)):
      if not name.endswith('.py'):
        continue
      with open(os.path.join(cli_dir, name), encoding='utf-8') as f:
        toks = list(tokenize.generate_tokens(f.readline))
      stack: list[list] = []
      for tok in toks:
        if tok.type == tokenize.FSTRING_START:
          quote = tok.string.lstrip('rRfFbBuU')[:1]
          if stack and stack[-1][1] > 0 and quote == stack[-1][0]:
            problems.append(f'{name}:{tok.start[0]} nested same-quote f-string')
          stack.append([quote, 0])
        elif tok.type == tokenize.FSTRING_END:
          stack.pop()
        elif stack and tok.type == tokenize.OP and tok.string == '{':
          stack[-1][1] += 1
        elif stack and tok.type == tokenize.OP and tok.string == '}':
          stack[-1][1] -= 1
        elif stack and stack[-1][1] > 0 and tok.type == tokenize.STRING:
          if '\\' in tok.string:
            problems.append(f'{name}:{tok.start[0]} backslash in f-string')
          if tok.string.lstrip('rRbBuU')[:1] == stack[-1][0]:
            problems.append(f'{name}:{tok.start[0]} reused quote in f-string')
    self.assertEqual(problems, [])


if __name__ == '__main__':
  unittest.main()
