"""Field and counter names read from the engine's Rust sources.

The campaign builds engine documents and reads engine counters by name. A test
compares those names with what the parsed Rust declares, so a setting or counter
that the engine drops fails in Python before a paid fleet. `TH_ENGINE_SOURCE`
selects another source tree than the one this file belongs to.
"""
from __future__ import annotations

import functools
import json
import os
import re
from pathlib import Path

ENGINE_ROOT = Path(os.environ.get("TH_ENGINE_SOURCE")
                   or Path(__file__).resolve().parents[2])

ENGINE = "tidehunter/src"
DISTRIBUTED = ENGINE + "/distributed"
CLUSTER = "tidehunter/examples/support/tcp_cluster.rs"
KV = "benchmarks/kv-research/src"
PAPER = "benchmarks/paper-benchmark/src"

_COMMENT_OR_STRING = re.compile(
    r'("(?:\\.|[^"\\])*")|//[^\n]*|/\*.*?\*/', re.S)
_IDENTIFIER = re.compile(r"\b[a-z][a-z0-9_]*\b")
_LITERAL = re.compile(r'"([a-z][a-z0-9_]*)"')


class EngineSourceError(ValueError):
    """The Rust source does not have the declaration the harness mirrors."""


@functools.lru_cache(maxsize=None)
def source(relative):
    """One source file without comments."""
    path = ENGINE_ROOT / relative
    try:
        text = path.read_text()
    except OSError as error:
        raise EngineSourceError(f"engine source {path} is unreadable") from error
    return _COMMENT_OR_STRING.sub(lambda match: match.group(1) or " ", text)


def _balanced(text, start, opening="{", closing="}"):
    """Text between the delimiter at `start` and its match."""
    depth = 0
    for index in range(start, len(text)):
        if text[index] == opening:
            depth += 1
        elif text[index] == closing:
            depth -= 1
            if not depth:
                return text[start + 1:index]
    raise EngineSourceError("unbalanced delimiter in engine source")


def _split_fields(body):
    depth, last = 0, 0
    for index, char in enumerate(body):
        if char in "([{<":
            depth += 1
        elif char in ")]}>" and not (char == ">" and body[index - 1] in "-="):
            depth -= 1
        elif char == "," and not depth:
            yield body[last:index]
            last = index + 1
    yield body[last:]


def _attributes(chunk):
    """Leading `#[...]` attributes of a field and the declaration after them."""
    found = []
    chunk = chunk.strip()
    while chunk.startswith("#["):
        inner = _balanced(chunk, 1, "[", "]")
        found.append(inner)
        chunk = chunk[len(inner) + 3:].strip()
    return found, chunk


def _struct(text, name):
    match = re.search(rf"\bstruct {name}\b[^{{;(]*\{{", text)
    if match is None:
        return None
    header = text[max(text.rfind("}", 0, match.start()),
                      text.rfind(";", 0, match.start())) + 1:match.start()]
    return header, _balanced(text, match.end() - 1)


@functools.lru_cache(maxsize=None)
def struct_fields(relative, *names, flattened=()):
    """Keys serde accepts for the first of `names` that the file declares.

    A field that only exists to reject a removed key is not accepted.
    """
    text = source(relative)
    found = next((found for name in names
                  if (found := _struct(text, name)) is not None), None)
    if found is None:
        raise EngineSourceError(f"{relative} declares none of {names}")
    header, body = found
    if "rename_all" in header and 'rename_all = "snake_case"' not in header:
        raise EngineSourceError(f"{names[0]} renames its fields")
    fields = set()
    for chunk in _split_fields(body):
        attributes, declaration = _attributes(chunk)
        match = re.match(r"(?:pub(?:\([^)]*\))?\s+)?(?:r#)?([a-z_0-9]+)\s*:",
                         declaration)
        if match is None:
            continue
        key = match.group(1)
        serde = " ".join(a for a in attributes if a.startswith("serde"))
        if "flatten" in serde:
            if key not in flattened:
                raise EngineSourceError(f"{names[0]}.{key} is flattened")
            continue
        if (re.search(r"\bskip(_deserializing)?\b(?!_)", serde)
                or 'deserialize_with = "reject_removed' in serde):
            continue
        renamed = re.search(r'\brename\s*=\s*"([^"]+)"', serde)
        fields.add(renamed.group(1) if renamed else key)
    return frozenset(fields)


def cli_flags(relative, name):
    """Long flags of a clap argument struct."""
    found = _struct(source(relative), name)
    if found is None:
        raise EngineSourceError(f"{relative} declares no {name}")
    flags = set()
    for chunk in _split_fields(found[1]):
        attributes, declaration = _attributes(chunk)
        arg = " ".join(a for a in attributes if re.match(r"(arg|clap)\b", a))
        if not re.search(r"\blong\b", arg):
            continue
        renamed = re.search(r'\blong\s*=\s*"([^"]+)"', arg)
        field = re.match(r"(?:pub(?:\([^)]*\))?\s+)?(?:r#)?([a-z_0-9]+)\s*:",
                         declaration)
        flags.add("--" + (renamed.group(1) if renamed
                          else field.group(1).replace("_", "-")))
    return frozenset(flags)


def string_list(relative, constant):
    """String literals of a `const NAME: &[..] = &[..];` list."""
    match = re.search(rf"\b{constant}\b[^=]*=\s*&?\[", source(relative))
    if match is None:
        raise EngineSourceError(f"{relative} declares no list {constant}")
    text = source(relative)
    return frozenset(_LITERAL.findall(_balanced(text, match.end() - 1, "[", "]")))


def _counter_macro():
    text = source(DISTRIBUTED + "/nvmeof/live_metrics.rs")
    match = re.search(r"\bcounter_fields!\s*\(\s*sum:", text)
    if match is None:
        raise EngineSourceError("live_metrics.rs declares no counter_fields!")
    body = _balanced(text, text.index("(", match.start()), "(", ")")
    body = re.sub(r"#\[[^\]]*\]|\[[^\]]*\]", " ", body)
    return frozenset(_IDENTIFIER.findall(body)) - {"sum", "max", "hist"}


def _lock_counters():
    text = source(ENGINE + "/lock_metrics.rs")
    match = re.search(r"^lock_classes!\s*\(", text, re.M)
    if match is None:
        raise EngineSourceError("lock_metrics.rs declares no lock_classes!")
    body = _balanced(text, match.end() - 1, "(", ")")
    return frozenset(
        f"lock_{label}_{suffix}"
        for label in re.findall(r'=>\s*"([a-z_0-9]+)"', body)
        for suffix in ("acquisitions", "contended", "wait_ns", "hold_ns",
                       "hold_samples"))


@functools.lru_cache(maxsize=None)
def counters():
    """Counter names the engine and the benchmark runners export."""
    names = set(_counter_macro()) | set(_lock_counters())
    # The flattened counters come from `_counter_macro` and `_lock_counters`.
    names |= struct_fields(DISTRIBUTED + "/nvmeof/live_metrics.rs",
                           "LiveNvmeStats", flattened=("counts", "locks"))
    runner = KV + "/runner.rs"
    for constant in ("LIVE_NVMEOF_HISTOGRAM_FIELDS", "LIVE_NVMEOF_DELTA_FIELDS",
                     "LIVE_NVMEOF_PEAK_FIELDS", "MEASUREMENT_COORDINATOR_COUNTERS"):
        names |= string_list(runner, constant)
    profile = KV + "/backends/tidehunter/live_write_profile.rs"
    names |= string_list(profile, "COUNTERS") | string_list(profile, "PEAKS")
    grouped = json.loads(
        (ENGINE_ROOT / KV / "runner/read_profile_counter_fields.json").read_text())

    def walk(value):
        if isinstance(value, str):
            names.add(value)
        elif isinstance(value, (list, dict)):
            for item in (value.values() if isinstance(value, dict) else value):
                walk(item)

    walk(grouped)
    return frozenset(names)


@functools.lru_cache(maxsize=None)
def identifiers():
    """Every lower-case identifier outside the engine's test files."""
    names = set()
    for directory in ("tidehunter/src", "tidehunter/examples", "benchmarks"):
        for path in (ENGINE_ROOT / directory).rglob("*.rs"):
            relative = path.relative_to(ENGINE_ROOT)
            if "test" in path.stem or "tests" in relative.parts:
                continue
            names.update(_IDENTIFIER.findall(source(str(relative))))
    return frozenset(names | _lock_counters())


@functools.lru_cache(maxsize=None)
def read_profile_counters():
    """`read_profile_*` names the engine itself writes.

    The benchmark runners still name profile counters that the engine no
    longer writes, so `identifiers` cannot tell these apart.
    """
    names = set()
    for path in (ENGINE_ROOT / "tidehunter/src").rglob("*.rs"):
        relative = path.relative_to(ENGINE_ROOT)
        if "test" not in path.stem and "tests" not in relative.parts:
            names.update(re.findall(r'"(read_profile_[a-z_0-9]+)"', source(str(relative))))
    if not names:
        raise EngineSourceError("the engine writes no read_profile_* counter")
    return frozenset(names)


def effective_configuration_keys(section):
    """Keys the kv-research adapter records in `effective_configuration[section]`."""
    text = source(KV + "/backends/tidehunter.rs")
    start = text.index("let mut effective_configuration")
    match = re.compile(rf'"{section}": \{{').search(text, start)
    if match is None:
        raise EngineSourceError(f"the adapter records no {section} configuration")
    keys = set(re.findall(r'"([a-z_0-9]+)":', _balanced(text, match.end() - 1)))
    keys |= set(re.findall(
        rf'effective_configuration\["{section}"\]\["([a-z_0-9]+)"\]', text))
    return frozenset(keys)


def raw_line_keys():
    """Keys of the paper client's `RAW` result line."""
    text = source(PAPER + "/batch.rs")
    start = text.index("fn raw_line")
    body = _balanced(text, text.index("{", start))
    return frozenset(re.findall(r"\b([a-z][a-z0-9_]*)=\{", body))


def live_metric_names():
    """Prometheus names of the live NVMe collector."""
    text = source(DISTRIBUTED + "/nvmeof/live_prometheus.rs")
    names = set(re.findall(r'"([a-z][a-z0-9_]*)"', text))
    names |= {name + suffix for name in names
              for suffix in ("_seconds_total", "_samples_total")}
    return frozenset("tidehunter_nvmeof_live_" + name for name in names)
