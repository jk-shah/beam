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

"""Offline Beam YAML validator & execution DAG planner (`beam check`).

Security guarantee:
- Default `beam check FILE.yaml` (or `-` stdin) is 100% offline: parses YAML
  with `SafeLoader` (never executing `providers:` code or Jinja SSTI) and
  computes a deterministic `plan_hash` (`sha256` of canonical pipeline spec).
- Full provider/cross-language graph expansion (`--plan`) is explicitly gated
  behind `--trust-providers` when custom `providers:` are declared in the YAML!
"""

import contextlib
import hashlib
import json
import os
import sys
import threading
from typing import Any

EXIT_OK = 0
EXIT_USAGE = 2


class CheckError(ValueError):
  """Raised when `beam check` finds a structural or schema error."""


def run_check(
    file_or_dash: str,
    *,
    expand_plan: bool = False,
    trust_providers: bool = False,
    jinja_variables_json: str | None = None,
    pipeline_args: list[str] | None = None,
    portable: bool = False,
    verbose: bool = False,
) -> dict[str, Any]:
  """Validates a Beam YAML pipeline and returns a structured validation report."""
  import yaml

  from . import output as out_mod

  if file_or_dash == '-':
    try:
      raw_text = out_mod.read_bounded_text(sys.stdin, label='<stdin> YAML')
    except ValueError as e:
      raise CheckError(str(e)) from None
    source_label = '<stdin>'
  else:
    if '://' not in file_or_dash and not os.path.isfile(file_or_dash):
      raise CheckError(f'no such file: {file_or_dash!r}')
    try:
      if '://' in file_or_dash:
        from apache_beam.io.filesystems import FileSystems
        with FileSystems.open(file_or_dash) as f:
          raw_text = out_mod.read_bounded_text(f, label=file_or_dash)
      else:
        raw_text = out_mod.read_bounded_text(file_or_dash, label=file_or_dash)
    except ValueError as e:
      raise CheckError(str(e)) from None
    source_label = file_or_dash

  if jinja_variables_json:
    try:
      raw_text = out_mod.safe_expand_jinja(raw_text, jinja_variables_json)
    except ValueError as e:
      raise CheckError(f'{source_label}: {e}') from None
  elif '{{' in raw_text or '{%' in raw_text:
    from . import package as pkg_mod
    try:
      out_mod.validate_safe_jinja_template(raw_text)
      pkg_mod.extract_jinja_parameters(raw_text)
    except (ValueError, pkg_mod.PackageError) as e:
      raise CheckError(f'Jinja2 syntax error in {source_label}: {e}') from None
  try:
    spec = out_mod.safe_yaml_load(raw_text)
  except yaml.YAMLError as e:
    if (not jinja_variables_json and '{{' in raw_text and
        'alias expansion' not in str(e) and 'maximum' not in str(e)):
      from . import package as pkg_mod
      try:
        spec = pkg_mod._validate_yaml_with_jinja_placeholders(raw_text)
      except pkg_mod.PackageError:
        raise CheckError(f'YAML syntax error in {source_label}: {e}') from None
    else:
      raise CheckError(f'YAML syntax error in {source_label}: {e}') from None

  if not isinstance(spec, dict) or 'pipeline' not in spec:
    raise CheckError(
        f'{source_label}: top-level YAML mapping must contain a "pipeline:" key'
    )

  pipeline_block = spec['pipeline']
  if not isinstance(pipeline_block, dict) or 'transforms' not in pipeline_block:
    raise CheckError(
        f'{source_label}: "pipeline:" must be a mapping containing "transforms:"'
    )
  transforms = pipeline_block['transforms']
  if not isinstance(transforms, list) or not transforms:
    raise CheckError(
        f'{source_label}: "pipeline.transforms" must be a non-empty list')

  stages: list[dict[str, Any]] = []
  _check_transform_keys(transforms, source_label)
  for extra in ('source', 'sink', 'extra_transforms'):
    if extra in pipeline_block:
      block = pipeline_block[extra]
      _check_transform_keys(
          block if isinstance(block, list) else [block], source_label)

  def _validate_single_cli_transform(t: dict[str, Any]) -> None:
    if t['type'] in ('CliIntervalJoin', 'IntervalJoin') and isinstance(
        t.get('config'), dict):
      from . import interval_join
      try:
        interval_join.parse_interval_join_config(t['config'])
      except ValueError as e:
        raise CheckError(
            f'{source_label}: invalid {t["type"]} config: {e}') from None
    if t['type'] in ('CliDeduplicate', 'Deduplicate') and isinstance(
        t.get('config'), dict):
      from . import dedup
      try:
        dedup.parse_deduplicate_config(t['config'])
      except ValueError as e:
        raise CheckError(
            f'{source_label}: invalid {t["type"]} config: {e}') from None
    if t['type'] in ('CliEnrich', 'Enrich') and isinstance(t.get('config'),
                                                           dict):
      from . import enrich
      try:
        enrich.parse_enrich_config(t['config'])
      except ValueError as e:
        raise CheckError(
            f'{source_label}: invalid {t["type"]} config: {e}') from None
    if t['type'] in ('CliInfer', 'Infer') and isinstance(t.get('config'), dict):
      from . import infer
      try:
        infer.parse_infer_config(t['config'])
      except ValueError as e:
        raise CheckError(
            f'{source_label}: invalid {t["type"]} config: {e}') from None
    if t['type'] == 'CliWindowInto' and isinstance(t.get('config'), dict):
      from . import windowing
      try:
        windowing.parse_windowing_config(t['config'])
      except ValueError as e:
        raise CheckError(
            f'{source_label}: invalid {t["type"]} config: {e}') from None
    if t['type'] in ('CliAsofJoin', 'AsofJoin') and isinstance(t.get('config'),
                                                               dict):
      from . import asof_join
      try:
        asof_join.parse_asof_join_config(t['config'])
      except ValueError as e:
        raise CheckError(
            f'{source_label}: invalid {t["type"]} config: {e}') from None
    if t['type'] in ('CliPatternMatch', 'PatternMatch') and isinstance(
        t.get('config'), dict):
      from . import cep
      try:
        cep.parse_pattern_config(t['config'])
      except ValueError as e:
        raise CheckError(
            f'{source_label}: invalid {t["type"]} config: {e}') from None
    if t['type'] == 'CliExpect' and isinstance(t.get('config'), dict):
      from . import expect
      try:
        raw_rules = t['config'].get('rules', t['config'])
        if isinstance(raw_rules, list):
          for r_item in raw_rules:
            expect.parse_expectation_rule(r_item)
        else:
          expect.parse_expectation_rule(raw_rules)
      except ValueError as e:
        raise CheckError(
            f'{source_label}: invalid {t["type"]} config: {e}') from None
    if t['type'] == 'CliLimitRows' and isinstance(t.get('config'), dict):
      lim = t['config'].get('limit')
      if isinstance(lim, bool) or not isinstance(lim, int) or lim < 0:
        raise CheckError(
            f'{source_label}: invalid CliLimitRows limit {lim!r}; expected integer >= 0'
        )
    if t['type'] in (
        'ReadFromIceberg',
        'WriteToIceberg',
        'CliWriteToIceberg',
        'ReadFromIcebergPy',
        'ReadFromIcebergCdcPy',
    ) and isinstance(t.get('config'), dict):
      cat_props = t['config'].get('catalog_properties')
      if isinstance(cat_props, dict) and cat_props.get('uri'):
        from . import lakehouse
        try:
          lakehouse._validate_rest_catalog_security(
              str(cat_props['uri']), cat_props)
        except ValueError as e:
          raise CheckError(
              f'{source_label}: invalid {t["type"]} config: {e}') from None

  def _walk_and_validate_cli_transforms(items: Any) -> None:
    if isinstance(items, dict):
      items = [items]
    if not isinstance(items, list):
      return
    for item in items:
      if not isinstance(item, dict) or 'type' not in item:
        continue
      _validate_single_cli_transform(item)
      for sub_k in ('transforms', 'extra_transforms', 'source', 'sink'):
        if sub_k in item:
          _walk_and_validate_cli_transforms(item[sub_k])

  for idx, t in enumerate(transforms):
    if not isinstance(t, dict) or 'type' not in t:
      raise CheckError(
          f'{source_label}: transform #{idx + 1} must be a mapping with "type:"'
      )
    stages.append({
        'index': idx,
        'name': t.get('name') or t['type'],
        'type': t['type'],
    })

  _walk_and_validate_cli_transforms(transforms)
  for extra in ('source', 'sink', 'extra_transforms'):
    if extra in pipeline_block:
      _walk_and_validate_cli_transforms(pipeline_block[extra])

  providers_list = spec.get('providers') or []
  has_custom_providers = bool(providers_list)
  has_untrusted_providers = _has_untrusted_providers(providers_list)
  has_untrusted_code = _has_executable_python_transforms(pipeline_block)

  canonical_json = json.dumps(spec, sort_keys=True, separators=(',', ':'))
  plan_hash = 'sha256:' + hashlib.sha256(
      canonical_json.encode('utf-8')).hexdigest()

  expanded_transforms: list[str] | None = None
  plan_skipped_reason: str | None = None
  connecting = (
      transforms_connecting_while_building(pipeline_block)
      if expand_plan else [])
  if connecting:
    plan_skipped_reason = 'check passed; ' + connects_while_building_reason(
        connecting)
    plan_skipped_detail = (
        'informational, not an error (the check passed): run the pipeline to '
        'connect')
  elif expand_plan:
    if (has_untrusted_providers or has_untrusted_code) and not trust_providers:
      raise CheckError(
          f'{source_label} declares custom "providers:" or inline Python '
          'transforms (such as PyTransform or language: python callables) '
          'which execute code during --plan expansion; re-run with '
          '--trust-providers to allow code execution')
    import apache_beam as beam
    from apache_beam.yaml import main as yaml_main
    from . import pipe_spec
    dumper = getattr(yaml, 'CSafeDumper', yaml.SafeDumper)
    clean_yaml = yaml.dump(spec, Dumper=dumper, sort_keys=False)
    options, constructor = (
        yaml_main.build_pipeline_components_from_yaml(
            clean_yaml, list(pipeline_args or []), validate_schema='generic'))
    p = beam.Pipeline(
        options=options,
        display_data={'yaml': pipe_spec.redact_yaml_text(clean_yaml)})
    try:
      with _quiet_expansion(enabled=not verbose):
        constructor(p)
        proto = p.to_runner_api()
      expanded_transforms = sorted(
          t.unique_name for t in proto.components.transforms.values()
          if t.unique_name and '/' not in t.unique_name)
    except Exception as e:  # pylint: disable=broad-except
      # Some transforms list cloud paths or read schemas while the pipeline is
      # built (e.g. ReadFromCsv globs gs://...). Without network access or
      # credentials that is not a defect in the YAML, so report the static
      # result and why the full plan was skipped rather than failing.
      if not _is_remote_access_error(e):
        raise
      plan_skipped_reason = (
          'check passed (offline static validation); full plan expansion was '
          'skipped because it needs access to remote storage or credentials '
          'that are not available here')
      plan_skipped_detail = (
          'informational, not an error (the check passed): '
          f'{str(e).splitlines()[0][:300]}')
    finally:
      # The plan is never run, and Beam only deletes the pipeline's temp dir
      # (with staged Java expansion jars) in Pipeline.run() (apache/beam#42054).
      import shutil
      shutil.rmtree(p.local_tempdir, ignore_errors=True)

  check_warnings: list[str] = _check_parquet_untyped_python_expressions(
      pipeline_block)
  non_portable: list[str] = _check_portability(pipeline_block)
  if portable and non_portable:
    raise CheckError(
        f'{source_label}: --portable rejected non-portable construct(s): ' +
        ', '.join(non_portable) +
        ' (these constructs run on local engines but fail on distributed '
        'runners Dataflow/Flink/Spark)')
  if non_portable and not portable:
    check_warnings.extend(
        [f'non-portable construct: {np}' for np in non_portable])

  result = {
      'valid': True,
      'source': source_label,
      'mode': 'expanded_plan'
      if expanded_transforms is not None else 'offline_static',
      'plan_hash': plan_hash,
      'transform_count': len(stages),
      'transforms': stages,
      'has_custom_providers': has_custom_providers,
      'expanded_top_level_transforms': expanded_transforms,
      'portable_to_runner': len(non_portable) == 0,
      'non_portable_constructs': non_portable,
      'warnings': check_warnings,
  }
  if plan_skipped_reason:
    result['plan_skipped_reason'] = plan_skipped_reason
    result['plan_skipped_detail'] = plan_skipped_detail
  return result


def _check_portability(pipeline_block: dict[str, Any]) -> list[str]:
  """Recursively checks for dialect or provider constructs non-portable to distributed Beam runners.

  Why Pre-Flight Portability Verification:
  Beam's distributed runners (DataflowRunner, FlinkRunner, SparkRunner) execute
  `type: Sql` transforms via Apache Calcite and the Beam Java SQL expansion service.
  Calcite conforms strictly to ANSI SQL rules and rejects engine-specific dialect
  functions such as `strftime`, `to_utc`, `median`, `percentile`, `qualify`, or
  single-document keyed JSON sinks (`key=`).

  Catching non-portable constructs statically in `beam check --portable` prevents
  submitting expensive distributed pipelines that would fail minutes into execution.
  """
  issues: list[str] = []
  from . import pipe_sql

  def _scan_transforms(t_list):
    for t in (t_list or []):
      if not isinstance(t, dict):
        continue
      t_type = str(t.get('type') or '')
      cfg = t.get('config') or {}

      if t_type.lower() in ('sql', 'sqltransform') or 'query' in cfg:
        q = str(cfg.get('query') or '')
        if q:
          non_port = pipe_sql.analyze_sql_portability(q)
          for item in non_port:
            issues.append(f'SQL query uses {item}')

      if 'key' in cfg and t_type.lower() in ('writeasjson', 'writetojson'):
        issues.append('keyed JSON output (key=)')

      if isinstance(t.get('transforms'), list):
        _scan_transforms(t['transforms'])
      for extra in ('source', 'sink', 'extra_transforms'):
        if extra in t:
          b = t[extra]
          _scan_transforms(b if isinstance(b, list) else [b])

  for extra in ('source', 'sink', 'extra_transforms', 'transforms'):
    if extra in pipeline_block:
      b = pipeline_block[extra]
      _scan_transforms(b if isinstance(b, list) else [b])
  return sorted(set(issues))


# Keys Beam YAML accepts on a transform (pipeline.schema.yaml). Anything else,
# such as `path:` next to `type: ReadFromCsv`, is a parameter that belongs
# under `config:`; Beam only reports it at expansion, with a schema dump.
_LEAF_TRANSFORM_KEYS = frozenset([
    'type',
    'name',
    'input',
    'output',
    'output_schema',
    'windowing',
    'resource_hints',
    'config',
    '__line__',
    '__uuid__'
])
_NESTED_TRANSFORM_KEYS = frozenset([
    'type',
    'name',
    'input',
    'output',
    'windowing',
    'resource_hints',
    'transforms',
    'extra_transforms',
    'source',
    'sink',
    '__line__',
    '__uuid__'
])


def _check_transform_keys(
    transforms, source_label: str, path: str = '') -> None:
  """Offline check that each transform only uses keys Beam YAML accepts."""
  for idx, t in enumerate(transforms or []):
    if not isinstance(t, dict) or 'type' not in t:
      continue
    label = f'{path}transform #{idx + 1} ({t.get("name") or t["type"]})'
    nested = t['type'] in ('composite', 'chain')
    allowed = _NESTED_TRANSFORM_KEYS if nested else _LEAF_TRANSFORM_KEYS
    unknown = [k for k in t if k not in allowed]
    if unknown:
      if nested:
        raise CheckError(
            f'{source_label}: {label} has unknown keys {", ".join(unknown)}; '
            f'a {t["type"]} transform takes {", ".join(sorted(allowed - {"__line__", "__uuid__"}))}'
        )
      example = unknown[0]
      raise CheckError(
          f'{source_label}: {label} has {", ".join(unknown)} outside '
          f'config:; transform parameters go under config:, for example\n'
          f'  - type: {t["type"]}\n    config:\n      {example}: ...')
    if 'config' in t and not isinstance(t['config'], dict):
      raise CheckError(f'{source_label}: {label}: config: must be a mapping')
    if nested:
      _check_transform_keys(t.get('transforms'), source_label, f'{label} > ')
      for extra in ('source', 'sink'):
        if isinstance(t.get(extra), dict):
          _check_transform_keys([t[extra]], source_label, f'{label} > ')


def _extract_untyped_python_map_fields(transform: dict[str, Any]) -> list[str]:
  """Returns field names of untyped Python expressions in MapToFields."""
  if not isinstance(transform, dict) or transform.get('type') != 'MapToFields':
    return []
  cfg = transform.get('config')
  if not isinstance(cfg, dict):
    return []
  lang = str(cfg.get('language') or '').lower()
  if lang != 'python':
    return []
  fields = cfg.get('fields')
  if not isinstance(fields, dict):
    return []
  untyped: list[str] = []
  for fname, fval in fields.items():
    if isinstance(fval, str):
      untyped.append(str(fname))
    elif isinstance(
        fval, dict) and not fval.get('output_type') and not fval.get('type'):
      c_src = str(fval.get('callable') or '')
      if '->' not in c_src.splitlines()[0] if c_src else True:
        untyped.append(str(fname))
  return untyped


def _check_parquet_untyped_python_expressions(
    pipeline_block: dict[str, Any]) -> list[str]:
  """Warns when untyped `language: python` in MapToFields feeds WriteToParquet."""
  warnings: list[str] = []
  if not isinstance(pipeline_block, dict):
    return warnings

  def _flatten_sequence(block: dict[str, Any]) -> list[dict[str, Any]]:
    seq: list[dict[str, Any]] = []
    if 'source' in block:
      src = block['source']
      seq.extend(src if isinstance(src, list) else [src])
    if 'transforms' in block and isinstance(block['transforms'], list):
      seq.extend(block['transforms'])
    if 'sink' in block:
      sink = block['sink']
      seq.extend(sink if isinstance(sink, list) else [sink])
    return [t for t in seq if isinstance(t, dict)]

  def _scan_sequence(seq: list[dict[str, Any]]):
    for idx, t in enumerate(seq):
      t_type = t.get('type')
      untyped = _extract_untyped_python_map_fields(t)
      if untyped:
        t_name = t.get('name') or f'MapToFields (stage #{idx + 1})'
        for downstream in seq[idx + 1:]:
          d_type = downstream.get('type')
          if d_type == 'WriteToParquet':
            warnings.append(
                f'{t_name} has untyped Python expression(s) for '
                f'{", ".join(repr(f) for f in untyped[:5])} preceding WriteToParquet; '
                'consider adding output_type: <type> (or using language: sql) '
                'to prevent PyArrow LogicalType Any conversion errors.')
            break
          elif d_type in ('SqlTransform',
                          'Sql',
                          'beam:transform:org.apache.beam:sql:v1'):
            break
          elif d_type in ('chain', 'composite'):
            inner = _flatten_sequence(downstream)
            if any(x.get('type') == 'WriteToParquet' for x in inner):
              warnings.append(
                  f'{t_name} has untyped Python expression(s) for '
                  f'{", ".join(repr(f) for f in untyped[:5])} preceding WriteToParquet; '
                  'consider adding output_type: <type> (or using language: sql) '
                  'to prevent PyArrow LogicalType Any conversion errors.')
              break
      elif t_type in ('chain', 'composite'):
        _scan_sequence(_flatten_sequence(t))

  root_seq = _flatten_sequence(pipeline_block)
  _scan_sequence(root_seq)

  named_transforms: dict[str, dict[str, Any]] = {}
  for t in root_seq:
    if 'name' in t and isinstance(t['name'], str):
      named_transforms[t['name']] = t

  for t in root_seq:
    if t.get('type') == 'WriteToParquet':
      inp = t.get('input')
      inputs = inp if isinstance(
          inp, list) else ([inp] if isinstance(inp, str) else [])
      for ref in inputs:
        producer = named_transforms.get(ref)
        if producer:
          untyped = _extract_untyped_python_map_fields(producer)
          if untyped:
            p_name = producer.get('name') or 'MapToFields'
            msg = (
                f'{p_name} has untyped Python expression(s) for '
                f'{", ".join(repr(f) for f in untyped[:5])} preceding WriteToParquet; '
                'consider adding output_type: <type> (or using language: sql) '
                'to prevent PyArrow LogicalType Any conversion errors.')
            if msg not in warnings:
              warnings.append(msg)

  return warnings


_SAFE_CALLABLE_IMPORTS = frozenset(
    ['json', 'math', 're', 'datetime', 'decimal', 'base64', 'hashlib'])
_DANGEROUS_CALLABLE_NAMES = frozenset([
    '__import__',
    'eval',
    'exec',
    'compile',
    'open',
    'input',
    'breakpoint',
    'globals',
    'locals',
    'vars',
    'dir',
    'delattr',
    'setattr',
    'builtins',
    'type',
    'object',
    'super',
    'classmethod',
    'staticmethod',
    'property',
    'os',
    'sys',
    'subprocess',
    'shutil',
    'socket',
    'urllib',
    'http',
    'ctypes',
    'importlib',
    'pathlib',
    'pickle',
    'marshal',
    'pow',
    'io',
    '_io',
    'codecs',
    'enum',
])
_FORBIDDEN_ATTR_NAMES = frozenset([
    'gi_frame',
    'f_globals',
    'f_builtins',
    'tb_frame',
    'cr_frame',
    'ag_frame',
    'format',
    'format_map',
])
_ALLOWED_SINGLE_UNDERSCORE_ATTRS = frozenset(['_asdict', '_replace'])
_SAFE_BUILTINS_COMBINE_FNS = frozenset([
    'sum',
    'min',
    'max',
    'count',
    'any',
    'all',
    'mean',
    'concat',
    'group',
    'apache_beam.cli.windowing.count_distinct_combine_fn',
    'apache_beam.cli.windowing.var_pop_combine_fn',
    'apache_beam.cli.windowing.stddev_pop_combine_fn',
    'apache_beam.cli.windowing.countdistinctcombinefn',
    'apache_beam.cli.windowing.varpopcombinefn',
    'apache_beam.cli.windowing.stddevpopcombinefn',
])
_ICEBERG_TRANSFORM_TYPES = frozenset([
    'ReadFromIceberg',
    'WriteToIceberg',
    'CliWriteToIceberg',
    'ReadFromIcebergPy',
    'ReadFromIcebergCdcPy',
])


def _is_official_biglake_https_uri(raw_uri: str) -> bool:
  import re
  import urllib.parse
  parsed = urllib.parse.urlsplit(raw_uri.strip())
  if (parsed.scheme or '').lower() != 'https':
    return False
  if parsed.username or parsed.password or parsed.fragment:
    return False
  host = (parsed.hostname or '').lower()
  return bool(
      host == 'biglake.googleapis.com' or
      re.fullmatch(r'[a-z0-9-]+-biglake\.googleapis\.com', host))


def _ast_within_budget(root: Any, *, max_nodes: int, max_depth: int) -> bool:
  import ast
  nodes = list(ast.walk(root))
  if len(nodes) > max_nodes:
    return False

  def _depth(n: Any, d: int) -> bool:
    if d > max_depth:
      return False
    return all(_depth(c, d + 1) for c in ast.iter_child_nodes(n))

  return _depth(root, 1)


def _is_safe_inline_expression(src: str) -> bool:
  """True only for a single side-effect-free Python expression (`mode='eval'`)."""
  import ast
  if (not isinstance(src, str) or '\r' in src or '\x00' in src or
      not src.strip() or len(src) > 8192):
    return False
  try:
    parsed = ast.parse(src, mode='eval')
  except SyntaxError:
    return False
  if not _ast_within_budget(parsed, max_nodes=128, max_depth=16):
    return False

  direct_attr_funcs: set[int] = set()
  for node in ast.walk(parsed):
    if isinstance(node,
                  (
                      ast.Lambda,
                      ast.ListComp,
                      ast.SetComp,
                      ast.DictComp,
                      ast.GeneratorExp,
                      ast.NamedExpr,
                      ast.Yield,
                      ast.YieldFrom,
                      ast.Await,
                      ast.Pow,
                      ast.LShift,
                      ast.RShift,
                      ast.JoinedStr,
                      ast.FormattedValue,
                  )):
      return False
    if isinstance(node, ast.Call) and isinstance(
        node.func, ast.Name) and node.func.id in ('getattr', 'hasattr'):
      if node.keywords or not (2 <= len(node.args) <= 3):
        return False
      attr_arg = node.args[1]
      if not (isinstance(attr_arg, ast.Constant) and
              isinstance(attr_arg.value, str)):
        return False
      if ((attr_arg.value.startswith('_') and
           attr_arg.value not in _ALLOWED_SINGLE_UNDERSCORE_ATTRS) or
          attr_arg.value in _FORBIDDEN_ATTR_NAMES):
        return False
      if not (isinstance(node.args[0], ast.Name) and
              node.args[0].id == '__row__'):
        if attr_arg.value in _DANGEROUS_CALLABLE_NAMES:
          return False
      direct_attr_funcs.add(id(node.func))

  for node in ast.walk(parsed):
    if isinstance(node, ast.Name):
      if node.id in ('getattr',
                     'hasattr') and id(node) not in direct_attr_funcs:
        return False
      if node.id in _DANGEROUS_CALLABLE_NAMES or (node.id.startswith('_') and
                                                  node.id != '__row__'):
        return False
    elif isinstance(node, ast.Attribute):
      if ((node.attr.startswith('_') and
           node.attr not in _ALLOWED_SINGLE_UNDERSCORE_ATTRS) or
          node.attr in _FORBIDDEN_ATTR_NAMES or
          node.attr in _DANGEROUS_CALLABLE_NAMES):
        return False
  return True


def _is_safe_for_iter(
    iter_node: Any, *, require_range_or_tuple: bool = False) -> bool:
  import ast
  if isinstance(iter_node, ast.Call):
    if (isinstance(iter_node.func, ast.Name) and iter_node.func.id == 'range'):
      for r_arg in iter_node.args:
        c_arg = (
            r_arg.operand if isinstance(r_arg, ast.UnaryOp) and
            isinstance(r_arg.op, (ast.USub, ast.UAdd)) else r_arg)
        if (isinstance(c_arg, ast.Constant) and isinstance(c_arg.value, int) and
            not isinstance(c_arg.value, bool) and abs(c_arg.value) > 4096):
          return False
      return True
    return not require_range_or_tuple
  if isinstance(iter_node, (ast.Tuple, ast.List)):
    return True
  if require_range_or_tuple:
    return False
  return isinstance(iter_node, (ast.Name, ast.Subscript))


def _is_safe_inline_callable(src: str) -> bool:
  """True only for pure side-effect-free `def fn(row):` or `lambda row:`."""
  import ast
  if (not isinstance(src, str) or '\r' in src or '\x00' in src or
      len(src) > 32768):
    return False
  try:
    mod = ast.parse(src)
  except SyntaxError:
    return False
  if len(mod.body) != 1 or not _ast_within_budget(
      mod, max_nodes=4096, max_depth=64):
    return False
  stmt = mod.body[0]
  if isinstance(stmt, ast.FunctionDef):
    args = stmt.args
    if (stmt.decorator_list or args.defaults or
        any(d is not None for d in args.kw_defaults)):
      return False
    if stmt.returns is not None:
      for rnode in ast.walk(stmt.returns):
        if isinstance(rnode, (ast.Load, ast.BitOr)):
          continue
        if isinstance(rnode, ast.BinOp) and isinstance(rnode.op, ast.BitOr):
          continue
        if isinstance(rnode, ast.Constant) and rnode.value is None:
          continue
        if isinstance(rnode,
                      ast.Name) and rnode.id in ('int', 'float', 'str', 'bool'):
          continue
        return False
    all_arg_nodes = (
        list(args.posonlyargs) + list(args.args) + list(args.kwonlyargs) +
        ([args.vararg] if args.vararg else []) +
        ([args.kwarg] if args.kwarg else []))
    if any(a.annotation is not None for a in all_arg_nodes):
      return False
  elif isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Lambda):
    args = stmt.value.args
    if args.defaults or any(d is not None for d in args.kw_defaults):
      return False
  else:
    return False

  direct_attr_funcs: set[int] = set()
  for node in ast.walk(stmt):
    if isinstance(node,
                  (
                      ast.While,
                      ast.AsyncFor,
                      ast.AsyncFunctionDef,
                      ast.ClassDef,
                      ast.Await,
                      ast.Yield,
                      ast.YieldFrom,
                      ast.Global,
                      ast.Nonlocal,
                      ast.Pow,
                      ast.LShift,
                      ast.RShift,
                      ast.JoinedStr,
                      ast.FormattedValue,
                  )):
      return False
    if isinstance(node, ast.For):
      if node.orelse or not _is_safe_for_iter(node.iter):
        return False
      nested_fors = [
          sub for body_stmt in node.body for sub in ast.walk(body_stmt)
          if isinstance(sub, ast.For)
      ]
      for nf in nested_fors:
        if nf.orelse or not _is_safe_for_iter(nf.iter,
                                              require_range_or_tuple=True):
          return False
        if any(isinstance(deep, ast.For) for b_s in nf.body
               for deep in ast.walk(b_s)):
          return False
    if isinstance(node, ast.Call) and isinstance(
        node.func, ast.Name) and node.func.id in ('getattr', 'hasattr'):
      if node.keywords or not (2 <= len(node.args) <= 3):
        return False
      attr_arg = node.args[1]
      if not (isinstance(attr_arg, ast.Constant) and
              isinstance(attr_arg.value, str)):
        return False
      if ((attr_arg.value.startswith('_') and
           attr_arg.value not in _ALLOWED_SINGLE_UNDERSCORE_ATTRS) or
          attr_arg.value in _FORBIDDEN_ATTR_NAMES):
        return False
      if not (isinstance(node.args[0], ast.Name) and
              node.args[0].id == '__row__'):
        if attr_arg.value in _DANGEROUS_CALLABLE_NAMES:
          return False
      direct_attr_funcs.add(id(node.func))

  for node in ast.walk(stmt):
    if isinstance(node, ast.Import):
      if any(alias.name not in _SAFE_CALLABLE_IMPORTS for alias in node.names):
        return False
    elif isinstance(node, ast.ImportFrom):
      if (node.module or '') not in _SAFE_CALLABLE_IMPORTS:
        return False
    elif isinstance(node, ast.Name):
      if node.id in ('getattr',
                     'hasattr') and id(node) not in direct_attr_funcs:
        return False
      if node.id in _DANGEROUS_CALLABLE_NAMES or (node.id.startswith('__') and
                                                  node.id != '__row__'):
        return False
    elif isinstance(node, ast.Attribute):
      if ((node.attr.startswith('_') and
           node.attr not in _ALLOWED_SINGLE_UNDERSCORE_ATTRS) or
          node.attr in _FORBIDDEN_ATTR_NAMES or
          node.attr in _DANGEROUS_CALLABLE_NAMES):
        return False
  return True


_UDF_HOOK_KEYS = frozenset([
    'preprocess',
    'postprocess',
    'inference_fn',
    'row_key_fn',
    'join_fn',
])


def _config_has_untrusted_python(obj: Any) -> bool:
  if isinstance(obj, dict):
    if 'path' in obj and isinstance(obj.get('path'), str):
      return True
    if 'callable' in obj:
      c = obj.get('callable')
      if not isinstance(c, str) or not _is_safe_inline_callable(c):
        return True
    if 'expression' in obj:
      e = obj.get('expression')
      if not isinstance(e, str) or not _is_safe_inline_expression(e):
        return True
    return any(_config_has_untrusted_python(v) for v in obj.values())
  if isinstance(obj, list):
    return any(_config_has_untrusted_python(item) for item in obj)
  return False


def _config_has_untrusted_udf_hooks(obj: Any) -> bool:
  """Detects Python callables, UDF hooks, or trust_remote_code outside `language: python`."""
  if isinstance(obj, dict):
    if 'path' in obj and ('name' in obj or
                          (isinstance(obj.get('path'), str) and
                           obj['path'].strip().lower().endswith('.py'))):
      return True
    if 'callable' in obj:
      c = obj.get('callable')
      if not isinstance(c, str) or not _is_safe_inline_callable(c):
        return True
    if 'expression' in obj:
      e = obj.get('expression')
      if not isinstance(e, str) or not _is_safe_inline_expression(e):
        return True
    if bool(obj.get('trust_remote_code')):
      return True
    for k, v in obj.items():
      if k in _UDF_HOOK_KEYS and _config_has_untrusted_python(v):
        return True
      if _config_has_untrusted_udf_hooks(v):
        return True
  elif isinstance(obj, list):
    return any(_config_has_untrusted_udf_hooks(item) for item in obj)
  return False


def _has_untrusted_providers(providers_list: Any) -> bool:
  """True unless every provider only maps names to the CLI's own transforms."""
  from . import dlq
  builtin_cli_targets = frozenset(
      dlq.cli_yaml_provider_spec()['transforms'].values())
  if not isinstance(providers_list, list):
    return bool(providers_list)
  for prov in providers_list:
    if not isinstance(prov, dict) or prov.get('type') != 'python' or prov.get(
        'config') not in ({}, None):
      return True
    t_map = prov.get('transforms')
    if not isinstance(t_map, dict) or any(val not in builtin_cli_targets
                                          for val in t_map.values()):
      return True
  return False


def executes_code_while_building(yaml_text: str) -> bool:
  """True if building `yaml_text` would run code from the file itself.

  That is custom `providers:` or inline Python transforms (PyTransform,
  `language: python` callables). `beam check --plan` asks for
  --trust-providers before building such a pipeline; dry runs skip building.
  """
  import yaml

  from . import output as out_mod
  try:
    spec = out_mod.safe_yaml_load(yaml_text)
  except (ValueError, yaml.YAMLError):
    return False
  if not isinstance(spec, dict):
    return False
  return bool(
      _has_untrusted_providers(spec.get('providers') or []) or
      _has_executable_python_transforms(spec.get('pipeline')))


def _has_executable_python_transforms(block: Any) -> bool:
  """Detects `PyTransform` or untrusted Python callables/expressions before `--plan`."""
  if isinstance(block, list):
    return any(_has_executable_python_transforms(item) for item in block)
  if not isinstance(block, dict):
    return False
  t_type = str(block.get('type') or '')
  if t_type in (
      'PyTransform',
      'PythonCallable',
      'MLTransform',
      'Enrichment',
      'RunInference',
      'AnomalyDetection',
  ):
    return True
  cfg = block.get('config')
  if isinstance(cfg, dict):
    if t_type in _ICEBERG_TRANSFORM_TYPES:
      cat_props = cfg.get('catalog_properties')
      if isinstance(cat_props, dict) and cat_props.get('uri'):
        if not _is_official_biglake_https_uri(str(cat_props['uri'])):
          return True
    lang = str(cfg.get('language') or '').lower()
    if lang == 'javascript':
      return True
    if lang in ('', 'generic', 'python'):
      is_udf_transform = (
          lang in ('python', 'generic') or t_type in (
              'MapToFields',
              'Filter',
              'Partition',
              'AssignTimestamps',
              'Combine',
              'FlatMap',
              'Explode',
          ))
      if is_udf_transform:
        if _config_has_untrusted_python(cfg):
          return True
        # Validate string shorthand expressions normalized by Beam YAML mapping/filter.
        for expr_key in ('keep', 'by', 'timestamp'):
          val = cfg.get(expr_key)
          if isinstance(val, str) and not _is_safe_inline_expression(val):
            return True
        fields_map = cfg.get('fields')
        if isinstance(fields_map, dict):
          for fv in fields_map.values():
            if isinstance(fv, str) and not _is_safe_inline_expression(fv):
              return True
        if t_type == 'Combine':
          comb_map = cfg.get('combine')
          if not isinstance(comb_map, dict):
            return True
          for spec in comb_map.values():
            if isinstance(spec, str):
              if spec.lower() not in _SAFE_BUILTINS_COMBINE_FNS:
                return True
            elif isinstance(spec, dict):
              fn_spec = spec.get('fn')
              if isinstance(fn_spec, str):
                fn_name = fn_spec
              elif isinstance(fn_spec, dict):
                if fn_spec.get('config'):
                  return True
                fn_name = str(fn_spec.get('type') or '')
              else:
                return True
              if fn_name.lower() not in _SAFE_BUILTINS_COMBINE_FNS:
                return True
              val_spec = spec.get('value')
              if isinstance(val_spec,
                            str) and not _is_safe_inline_expression(val_spec):
                return True
            else:
              return True
    if _config_has_untrusted_udf_hooks(cfg):
      return True
    if 'constructor' in cfg and t_type not in ('ReadFromCsv',
                                               'ReadFromJson',
                                               'ReadFromParquet',
                                               'ReadFromAvro',
                                               'ReadFromText'):
      return True
  for child_key in ('transforms', 'extra_transforms', 'source', 'sink'):
    if child_key in block and _has_executable_python_transforms(
        block[child_key]):
      return True
  return False


_REMOTE_ACCESS_MARKERS = (
    'gs://',
    's3://',
    'azfs://',
    'hdfs://',
    'list operation failed',
    'operation not permitted',
    'defaultcredentialserror',
    'could not automatically determine credentials',
    'name resolution',
    'nodename nor servname',
    'failed to establish a new connection',
    'connection refused',
    'maven',
    'http error 403',
    'refresherror',
    'mutualtlschannelerror',
    'reauthentication',
    'invalid_grant',
    'transporterror')


def _is_remote_access_error(exc: BaseException) -> bool:
  """True if `exc` (from --plan expansion) comes from missing network/creds."""
  text = f'{type(exc).__name__}: {exc}'.lower()
  return any(marker in text for marker in _REMOTE_ACCESS_MARKERS)


# Transforms whose expansion connects to an external system to infer the row
# schema, using the configured credentials: Beam's `ReadFromDebezium` (YAML
# since 2.76) samples a row, `ReadFromSpannerCDC` (YAML since 2.77) queries the
# database's information_schema, and the JDBC reads query the table. Dry runs,
# `--emit-yaml` and `check --plan` must not do that.
_CONNECTS_WHILE_BUILDING = frozenset([
    'ReadFromDebezium',
    'ReadFromSpannerCDC',
    # JdbcIO infers the row schema by querying the database at expansion.
    'ReadFromJdbc',
    'ReadFromMySql',
    'ReadFromOracle',
    'ReadFromPostgres',
    'ReadFromSqlServer',
])


def transforms_connecting_while_building(block: Any) -> list[str]:
  """Returns the sorted transform types in `block` that connect at build time.

  Includes `ReadFromKafka` with a Confluent schema registry, whose expansion
  fetches the Avro schema from the registry. `block` is a parsed pipeline (or
  any nested part of one), or YAML text.
  """
  return transforms_of_types(
      block, _CONNECTS_WHILE_BUILDING, extra=_reads_schema_registry)


def _reads_schema_registry(node: dict[str, Any]) -> bool:
  cfg = node.get('config')
  return (
      node.get('type') == 'ReadFromKafka' and isinstance(cfg, dict) and
      bool(cfg.get('confluent_schema_registry_url')))


# Core Beam Delta Lake transforms. Their Java expansion fails on JDK 24+
# ("getSubject is not supported" from Hadoop UserGroupInformation,
# apache/beam#42051).
DELTA_JAVA_TRANSFORMS = frozenset(['ReadFromDelta', 'ReadFromDeltaCDC'])


def transforms_of_types(block: Any,
                        types: frozenset[str],
                        extra=None) -> list[str]:
  """Returns the sorted transform types from `types` used anywhere in `block`.

  `extra(node)` may flag further transforms. `block` is a parsed pipeline (or
  any nested part of one), or YAML text.
  """
  if isinstance(block, str):
    import yaml
    try:
      block = yaml.safe_load(block)
    except yaml.YAMLError:
      return []
  found: set[str] = set()

  def walk(node: Any) -> None:
    if isinstance(node, list):
      for item in node:
        walk(item)
    elif isinstance(node, dict):
      t_type = node.get('type')
      if isinstance(t_type, str) and t_type in types:
        found.add(t_type)
      elif extra is not None and extra(node):
        found.add(str(t_type))
      for value in node.values():
        if isinstance(value, (list, dict)):
          walk(value)

  walk(block)
  return sorted(found)


def stream_reads_missing_json_schema(block: Any) -> list[str]:
  """Returns the names of Kafka/Pub/Sub reads that decode JSON without a schema.

  Beam's `ReadFromKafka` and `ReadFromPubSub` refuse `format: JSON` without a
  `schema` (or, for Kafka, a Confluent Schema Registry), but only once the
  pipeline is built. `block` is a parsed pipeline or YAML text.
  """
  if isinstance(block, str):
    import yaml
    try:
      block = yaml.safe_load(block)
    except yaml.YAMLError:
      return []
  found: list[str] = []

  def walk(node: Any) -> None:
    if isinstance(node, list):
      for item in node:
        walk(item)
    elif isinstance(node, dict):
      cfg = node.get('config')
      if (node.get('type') in ('ReadFromKafka', 'ReadFromPubSub') and
          isinstance(cfg, dict) and
          str(cfg.get('format', '')).upper() == 'JSON' and
          not cfg.get('schema') and
          not cfg.get('confluent_schema_registry_url')):
        found.append(str(node.get('name') or node['type']))
      for value in node.values():
        if isinstance(value, (list, dict)):
          walk(value)

  walk(block)
  return found


def connects_while_building_reason(types: list[str]) -> str:
  return (
      'building the full pipeline was skipped because '
      f'{", ".join(types)} connects to the source database while the pipeline '
      'is built (to read its schema); the YAML was validated offline, and '
      'no connection was made')


_QUIET_LOCK = threading.Lock()
_QUIET_REFCOUNT = 0
_QUIET_PREV_DISABLE: int = 0
_QUIET_PREV_GRPC: str | None = None
_QUIET_PREV_STDERR: Any = None
_QUIET_PREV_WARNINGS: list[Any] = []


@contextlib.contextmanager
def _quiet_expansion(enabled: bool = True):
  """Hides log records, warnings and stray stderr while --plan expands.

  Building a pipeline can log credential refresh failures and gRPC/auth
  tracebacks (RefreshError, MutualTLSChannelError) even when `beam check`
  then reports a clean result or an offline fallback. `--verbose` keeps them.
  """
  if not enabled:
    yield
    return
  import io
  import logging
  import warnings
  global _QUIET_REFCOUNT
  global _QUIET_PREV_DISABLE
  global _QUIET_PREV_GRPC
  global _QUIET_PREV_STDERR
  global _QUIET_PREV_WARNINGS
  with _QUIET_LOCK:
    if _QUIET_REFCOUNT == 0:
      _QUIET_PREV_DISABLE = logging.root.manager.disable
      _QUIET_PREV_GRPC = os.environ.get('GRPC_VERBOSITY')
      _QUIET_PREV_STDERR = sys.stderr
      _QUIET_PREV_WARNINGS = list(warnings.filters)
      os.environ['GRPC_VERBOSITY'] = 'NONE'
      logging.disable(logging.CRITICAL)
      sys.stderr = io.StringIO()
      warnings.simplefilter('ignore')
    _QUIET_REFCOUNT += 1
  try:
    yield
  finally:
    with _QUIET_LOCK:
      _QUIET_REFCOUNT = max(0, _QUIET_REFCOUNT - 1)
      if _QUIET_REFCOUNT == 0:
        if _QUIET_PREV_STDERR is not None:
          sys.stderr = _QUIET_PREV_STDERR
          _QUIET_PREV_STDERR = None
        warnings.filters[:] = _QUIET_PREV_WARNINGS
        _QUIET_PREV_WARNINGS = []
        logging.disable(_QUIET_PREV_DISABLE)
        if _QUIET_PREV_GRPC is None:
          os.environ.pop('GRPC_VERBOSITY', None)
        else:
          os.environ['GRPC_VERBOSITY'] = _QUIET_PREV_GRPC
