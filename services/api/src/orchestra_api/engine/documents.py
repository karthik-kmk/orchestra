import json
from collections.abc import Hashable
from typing import Any

import yaml
from fastapi import HTTPException
from orchestra_contracts.registry import Object
from pydantic import ValidationError

from ..schemas.workflow import Graph, Import


def unique(pairs: list[tuple[str, Any]]) -> Object:
    result: Object = {}
    for key, value in pairs:
        if not isinstance(key, str) or key in result:
            raise ValueError("Invalid key")
        result[key] = value
    return result


class Loader(yaml.SafeLoader):
    def construct_mapping(
        self, node: yaml.MappingNode, deep: bool = False
    ) -> dict[Hashable, Any]:
        result = super().construct_mapping(node, deep)
        if len(result) != len(node.value) or not all(
            isinstance(k, str) for k in result
        ):
            raise ValueError("Duplicate or non-string key")
        return result


def parse(data: Import) -> Graph:
    if len(data.content.encode()) > 524288:
        raise HTTPException(413, "PAYLOAD_TOO_LARGE")
    try:
        if data.format == "json":
            obj = json.loads(data.content, object_pairs_hook=unique)
        else:
            depth = 0
            for index, event in enumerate(
                yaml.parse(data.content, Loader=yaml.SafeLoader)
            ):
                if isinstance(event, yaml.events.CollectionStartEvent):
                    depth += 1
                if isinstance(event, yaml.events.CollectionEndEvent):
                    depth -= 1
                if (
                    index > 40000
                    or depth > 24
                    or getattr(event, "anchor", None)
                    or getattr(event, "tag", None)
                ):
                    raise ValueError("Unsafe YAML")
            obj = yaml.load(data.content, Loader=Loader)
        graph = Graph.model_validate(obj)
        if len({n.id for n in graph.tasks}) != len(graph.tasks):
            raise ValueError("Duplicate IDs")
        return graph
    except (
        yaml.YAMLError,
        ValueError,
        ValidationError,
        TypeError,
        RecursionError,
        OverflowError,
    ):
        raise HTTPException(422, "INVALID_DEFINITION") from None
