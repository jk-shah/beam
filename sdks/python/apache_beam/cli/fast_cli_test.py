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

"""Subprocess isolation tests ensuring fast CLI paths skip `apache_beam`."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

_LAUNCHER = Path(__file__).resolve().parents[2] / '_apache_beam_cli.py'

_PROBE_SCRIPT = """
import importlib.util
import json
import sys

launcher_path = sys.argv[1]
status_path = sys.argv[2]
cli_argv = sys.argv[3:]

spec = importlib.util.spec_from_file_location('_apache_beam_cli', launcher_path)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

try:
  code = mod.main(cli_argv)
except SystemExit as exc:
  code = exc.code if isinstance(exc.code, int) else (0 if exc.code is None else 1)

with open(status_path, 'w', encoding='utf-8') as f:
  json.dump(
      {
          'exit_code': code,
          'beam_imported': 'apache_beam' in sys.modules,
          'yaml_imported': 'yaml' in sys.modules,
          'fast_package': '_apache_beam_cli_pkg' in sys.modules,
      },
      f)
sys.exit(code)
"""


class FastCliIsolationTest(unittest.TestCase):
  def setUp(self):
    self.assertTrue(_LAUNCHER.is_file(), f'missing launcher {_LAUNCHER}')
    self.tmp = tempfile.mkdtemp()
    self.addCleanup(shutil.rmtree, self.tmp, ignore_errors=True)
    self.beam_home = os.path.join(self.tmp, '.beam')

  def _probe(self, argv, extra_env=None):
    status_path = os.path.join(self.tmp, 'probe_status.json')
    if os.path.exists(status_path):
      os.remove(status_path)
    env = dict(os.environ)
    env['BEAM_HOME'] = self.beam_home
    env['BEAM_CONFIG'] = os.path.join(self.beam_home, 'config.yaml')
    env.pop('BEAM_NO_CONFIG', None)
    env.pop('BEAM_PROFILE', None)
    if extra_env:
      env.update(extra_env)
    proc = subprocess.run(
        [sys.executable, '-c', _PROBE_SCRIPT, str(_LAUNCHER), status_path] +
        list(argv),
        capture_output=True,
        text=True,
        env=env,
        check=False)
    with open(status_path, encoding='utf-8') as f:
      status = json.load(f)
    return proc, status

  def _no_java_env(self):
    empty_dir = os.path.join(self.tmp, 'empty_path')
    os.makedirs(empty_dir, exist_ok=True)
    return {'JAVA_HOME': os.path.join(self.tmp, 'no_jdk'), 'PATH': empty_dir}

  def test_help_paths_do_not_import_apache_beam(self):
    for argv in (
        [],
        ['--help'],
        ['run', '--help'],
        ['pipe', '--help'],
        ['sql', '--help'],
        ['config', '--help'],
    ):
      with self.subTest(argv=argv):
        proc, status = self._probe(argv)
        self.assertIn(proc.returncode, (0, 2), proc.stderr)
        self.assertTrue(status['fast_package'])
        self.assertFalse(status['beam_imported'])
        self.assertFalse(status['yaml_imported'])

  def test_sql_errors_do_not_import_apache_beam(self):
    proc, status = self._probe(['sql', '--version', '2.75.0'],
                               extra_env=self._no_java_env())
    self.assertEqual(proc.returncode, 4, proc.stderr)
    self.assertFalse(status['beam_imported'])
    self.assertFalse(status['yaml_imported'])

  def test_sql_with_a_saved_profile_does_not_import_apache_beam(self):
    # The first `config set` builds the option cache that later runs reuse.
    for argv in (['config', 'set', 'runner',
                  'DataflowRunner'], ['config',
                                      'set',
                                      'project',
                                      'my-gcp-project']):
      self.assertEqual(self._probe(argv)[0].returncode, 0)
    proc, status = self._probe(['sql', '--version', '2.75.0'],
                               extra_env=self._no_java_env())
    self.assertEqual(proc.returncode, 4, proc.stderr)
    self.assertIn('--runner=dataflow', proc.stderr)
    self.assertFalse(status['beam_imported'])

  def test_run_and_pipe_use_the_canonical_package(self):
    # Pipelines may pickle CLI objects, so these commands never use the alias.
    proc, status = self._probe(['run', os.path.join(self.tmp, 'missing.yaml')])
    self.assertEqual(proc.returncode, 2, proc.stderr)
    self.assertFalse(status['fast_package'])

  def test_warm_config_commands_do_not_import_apache_beam(self):
    # Cold `config set` populates the PipelineOptions disk cache once.
    proc, _ = self._probe(['config', 'set', 'runner', 'DataflowRunner'])
    self.assertEqual(proc.returncode, 0, proc.stderr)

    # All subsequent config operations hit the disk cache and never import
    # `apache_beam`, including rejecting an unknown option with a hint.
    for argv, expected_code in (
        (['config', 'set', 'project', 'my-gcp-project'], 0),
        (['config', 'set', 'temp_location', 'gs://my-bucket/tmp'], 0),
        (['config', 'set', 'temp-location', 'gs://my-bucket/tmp'], 2),
        (['config', 'get', 'runner'], 0),
        (['config', 'list'], 0),
        (['config', 'use', 'dev'], 0),
        (['config', 'reset', '--profile', 'dev'], 0),
        (['config', 'unset', 'temp_location', '--profile', 'default'], 0),
    ):
      with self.subTest(argv=argv):
        proc, status = self._probe(argv)
        self.assertEqual(proc.returncode, expected_code, proc.stderr)
        self.assertFalse(status['beam_imported'])
    self.assertIn(
        "did you mean 'temp_location'",
        self._probe(['config', 'set', 'temp-location', 'gs://b/tmp'])[0].stderr)

  def test_module_invocation_still_works(self):
    proc = subprocess.run(
        [sys.executable, '-m', 'apache_beam.cli.main', '--help'],
        capture_output=True,
        text=True,
        check=False)
    self.assertEqual(proc.returncode, 0, proc.stderr)
    self.assertIn('usage: beam', proc.stdout)


if __name__ == '__main__':
  unittest.main()
