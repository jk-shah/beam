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

"""Console-script entry point for the experimental `beam` command.

Importing `apache_beam.cli.main` first runs `apache_beam/__init__.py`, which
loads the whole SDK (about a second) before `beam --help`, `beam config` or
`beam sql` can respond, although none of them needs the SDK. For those
commands this shim loads the `apache_beam/cli` package under a private alias
(`_apache_beam_cli_pkg`) without running `apache_beam/__init__.py`.

`beam run` and `beam pipe` build pipelines and import the SDK anyway, so they
use the canonical `apache_beam.cli.main`: anything that may be pickled into a
pipeline must keep its real module name, or remote workers could not
unpickle it.
"""

import importlib
import importlib.util
import os
import sys

_FAST_PACKAGE = '_apache_beam_cli_pkg'
_FAST_COMMANDS = frozenset(['config', 'sql'])


def _wants_fast_path(argv):
  """True for help output and for commands that never build a pipeline."""
  if not argv or '-h' in argv or '--help' in argv:
    return True
  command = next((arg for arg in argv if not arg.startswith('-')), None)
  return command in _FAST_COMMANDS


def _cli_dir():
  """Returns the `apache_beam/cli` directory that `import apache_beam` uses.

  `find_spec` locates a top-level package without running its `__init__`. If
  that package has no `cli` subpackage (for example a development overlay that
  maps only `apache_beam.cli` onto an installed SDK), the copy installed next
  to this file is used.
  """
  candidates = []
  spec = importlib.util.find_spec('apache_beam')
  if spec is not None and spec.submodule_search_locations:
    candidates.extend(spec.submodule_search_locations)
  candidates.append(
      os.path.join(os.path.dirname(os.path.abspath(__file__)), 'apache_beam'))
  for location in candidates:
    cli_dir = os.path.join(location, 'cli')
    if os.path.isfile(os.path.join(cli_dir, '__init__.py')):
      return cli_dir
  return None


def _load_fast_package():
  """Loads `apache_beam/cli` as `_apache_beam_cli_pkg`; returns success."""
  if _FAST_PACKAGE in sys.modules:
    return True
  if 'apache_beam' in sys.modules:
    return False  # The SDK is already loaded; use the canonical modules.
  cli_dir = _cli_dir()
  if cli_dir is None:
    return False
  spec = importlib.util.spec_from_file_location(
      _FAST_PACKAGE,
      os.path.join(cli_dir, '__init__.py'),
      submodule_search_locations=[cli_dir])
  if spec is None or spec.loader is None:
    return False
  package = importlib.util.module_from_spec(spec)
  sys.modules[_FAST_PACKAGE] = package
  try:
    spec.loader.exec_module(package)
  except BaseException:
    del sys.modules[_FAST_PACKAGE]
    raise
  return True


def main(argv=None):
  """Runs the `beam` command, importing the SDK only when it is needed."""
  argv = sys.argv[1:] if argv is None else list(argv)
  target = 'apache_beam.cli.main'
  if _wants_fast_path(argv) and _load_fast_package():
    target = f'{_FAST_PACKAGE}.main'
  return importlib.import_module(target).main(argv)


if __name__ == '__main__':
  sys.exit(main())
