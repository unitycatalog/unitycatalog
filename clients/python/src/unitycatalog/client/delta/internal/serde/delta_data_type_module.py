"""
Python counterpart of the server/client Java ``DeltaDataTypeModule``: patches
``DeltaDataType``, its subtypes, and ``DeltaStructField`` to handle Delta's
string-or-object wire form (e.g. ``"long"`` / ``"decimal(10,2)"`` as bare JSON
strings for primitives, vs. JSON objects for ``array`` / ``map`` / ``struct``).
It also patches the ``DeltaTableUpdate`` and ``DeltaTableRequirement`` subtypes
so they serialize and parse all of their fields.

This module lives under ``internal/serde/`` because it is implementation
detail -- it is auto-imported by the generated ``models/__init__.py`` via
``PythonClientPostBuild.patchDeltaDataTypeModule``. Users do not need to
import it manually.
"""

import re
from typing import Union, get_args, get_origin

from pydantic import BaseModel

from unitycatalog.client.delta.models.delta_array_type import DeltaArrayType
from unitycatalog.client.delta.models.delta_data_type import DeltaDataType
from unitycatalog.client.delta.models.delta_decimal_type import DeltaDecimalType
from unitycatalog.client.delta.models.delta_map_type import DeltaMapType
from unitycatalog.client.delta.models.delta_primitive_type import DeltaPrimitiveType
from unitycatalog.client.delta.models.delta_struct_field import DeltaStructField
from unitycatalog.client.delta.models.delta_struct_field_metadata import DeltaStructFieldMetadata
from unitycatalog.client.delta.models.delta_struct_type import DeltaStructType
from unitycatalog.client.delta.models.delta_table_requirement import DeltaTableRequirement
from unitycatalog.client.delta.models.delta_table_update import DeltaTableUpdate

_DECIMAL_PATTERN = re.compile(r"decimal\((\d+),\s*(\d+)\)")


def _parse_type(obj):
    """Parse a type value (string or dict) into a typed DeltaDataType."""
    if isinstance(obj, str):
        m = _DECIMAL_PATTERN.match(obj)
        if m:
            return DeltaDecimalType(
                type=obj,
                precision=int(m.group(1)),
                scale=int(m.group(2)))
        return DeltaPrimitiveType(type=obj)
    if isinstance(obj, dict):
        t = obj.get("type")
        if t == "array":
            return DeltaArrayType(
                type=t,
                element_type=_parse_type(obj.get("element-type")),
                contains_null=obj.get("contains-null", True))
        if t == "map":
            return DeltaMapType(
                type=t,
                key_type=_parse_type(obj.get("key-type")),
                value_type=_parse_type(obj.get("value-type")),
                value_contains_null=obj.get("value-contains-null", True))
        if t == "struct":
            fields = obj.get("fields", [])
            if not isinstance(fields, list):
                raise ValueError("Expected a list for struct 'fields', got: {}".format(obj))
            return DeltaStructType(type=t, fields=[_parse_field(f) for f in fields])
        if t:
            return DeltaPrimitiveType(type=t)
        raise ValueError("dict type value missing 'type' field: {}".format(obj))
    raise ValueError("Expected str or dict for type, got: {}".format(type(obj).__name__))


def _parse_field(obj):
    """Parse a DeltaStructField dict."""
    if obj is None:
        return None
    return DeltaStructField(
        name=obj.get("name"),
        type=_parse_type(obj.get("type")),
        nullable=obj.get("nullable", True),
        metadata=DeltaStructFieldMetadata.from_dict(obj.get("metadata", {})))


def _type_to_dict(dt):
    """Serialize a DeltaDataType to a string or dict."""
    if isinstance(dt, DeltaDecimalType):
        return "decimal({},{})".format(dt.precision, dt.scale)
    if isinstance(dt, DeltaPrimitiveType):
        return dt.type
    d = {"type": dt.type}
    if isinstance(dt, DeltaArrayType):
        d["element-type"] = _type_to_dict(dt.element_type)
        d["contains-null"] = dt.contains_null
    elif isinstance(dt, DeltaMapType):
        d["key-type"] = _type_to_dict(dt.key_type)
        d["value-type"] = _type_to_dict(dt.value_type)
        d["value-contains-null"] = dt.value_contains_null
    elif isinstance(dt, DeltaStructType):
        d["fields"] = [_field_to_dict(f) for f in dt.fields]
    return d


def _field_to_dict(sf):
    """Serialize a DeltaStructField to a dict."""
    return {
        "name": sf.name,
        "type": _type_to_dict(sf.type),
        "nullable": sf.nullable,
        "metadata": sf.metadata.to_dict() if sf.metadata is not None else {},
    }


def _value_to_dict(value):
    if isinstance(value, BaseModel):
        return value.to_dict()
    if isinstance(value, list):
        return [_value_to_dict(v) for v in value]
    if isinstance(value, dict):
        return {k: _value_to_dict(v) for k, v in value.items()}
    return value


def _model_class(annotation):
    """Return the model class of a field annotated with a model or an Optional model, else None."""
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return annotation
    if get_origin(annotation) is Union:
        models = [a for a in get_args(annotation) if isinstance(a, type) and issubclass(a, BaseModel)]
        if len(models) == 1:
            return models[0]
    return None


def _table_change_to_dict(self):
    """Serialize every field of a DeltaTableUpdate or DeltaTableRequirement subtype."""
    return {
        field.alias or name: _value_to_dict(getattr(self, name))
        for name, field in type(self).model_fields.items()
        if getattr(self, name) is not None
    }


# Patch class methods
@classmethod
def _patched_table_change_from_dict(cls, obj):
    if obj is None:
        return None
    if not isinstance(obj, dict):
        return cls.model_validate(obj)
    values = {}
    for name, field in cls.model_fields.items():
        key = field.alias or name
        if key not in obj:
            continue
        model = _model_class(field.annotation)
        values[key] = model.from_dict(obj[key]) if model is not None and obj[key] is not None else obj[key]
    return cls.model_validate(values)


@classmethod
def _patched_dt_from_dict(cls, obj):
    if obj is None:
        return None
    return _parse_type(obj)


@classmethod
def _patched_struct_from_dict(cls, obj):
    if obj is None:
        return None
    # Rejects malformed input before parsing it.
    if not isinstance(obj, dict) or not isinstance(obj.get("fields"), list):
        raise ValueError("Expected a struct type with 'fields', got: {}".format(obj))
    parsed = _parse_type(obj)
    # Rejects input that parses to another type, such as an array that also has "fields".
    if not isinstance(parsed, DeltaStructType):
        raise ValueError("Expected a struct type with 'fields', got: {}".format(obj))
    return parsed


@classmethod
def _patched_sf_from_dict(cls, obj):
    return _parse_field(obj)


DeltaDataType.from_dict = _patched_dt_from_dict
DeltaStructType.from_dict = _patched_struct_from_dict
DeltaStructField.from_dict = _patched_sf_from_dict

# Patch instance methods
DeltaDataType.to_dict = _type_to_dict
DeltaPrimitiveType.to_dict = _type_to_dict
DeltaDecimalType.to_dict = _type_to_dict
DeltaArrayType.to_dict = _type_to_dict
DeltaMapType.to_dict = _type_to_dict
DeltaStructType.to_dict = _type_to_dict
DeltaStructField.to_dict = _field_to_dict

# The generator leaves the own fields of an allOf subtype out of its to_dict and from_dict, so a
# set-columns update would be sent without the Delta type serde above, and from_dict would drop fields.
for _subtype in DeltaTableUpdate.__subclasses__() + DeltaTableRequirement.__subclasses__():
    _subtype.from_dict = _patched_table_change_from_dict
    _subtype.to_dict = _table_change_to_dict
