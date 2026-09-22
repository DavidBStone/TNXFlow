"""Strict, safe readers reusable by paths, machine, and policy configurations."""
import json
from pathlib import Path

import yaml

from .validation import ConfigurationError


class UniqueSafeLoader(yaml.SafeLoader):
    pass


def _mapping(loader, node, deep=False):
    mapping = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if not isinstance(key, str):
            raise ConfigurationError(f"line {key_node.start_mark.line + 1}: keys must be strings")
        if key in mapping:
            raise ConfigurationError(f"line {key_node.start_mark.line + 1}: duplicate key '{key}'")
        mapping[key] = loader.construct_object(value_node, deep=deep)
    return mapping


UniqueSafeLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _mapping)


def load_yaml(path):
    path = Path(path)
    try:
        return yaml.load(path.read_text(encoding="utf-8"), Loader=UniqueSafeLoader)
    except (OSError, UnicodeError, yaml.YAMLError, ConfigurationError) as exc:
        raise ConfigurationError(f"{path}: {exc}") from exc


def load_json(path):
    def unique(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ConfigurationError(f"duplicate key '{key}'")
            result[key] = value
        return result
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"), object_pairs_hook=unique)
    except (OSError, UnicodeError, ValueError) as exc:
        raise ConfigurationError(f"{path}: {exc}") from exc
