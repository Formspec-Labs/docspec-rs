"""Connects a Python function to DocSpec. DocSpec puts this file on the import path.

Decorate one function per program. It runs as soon as it is defined, so define
it last. Anything it prints goes to DocSpec's error output, not into the data.
"""

import base64
import json
import sys

import pyarrow as pa
import pyarrow.parquet as pq


def _request():
    with open(sys.argv[1], encoding="utf-8") as file:
        request = json.load(file)
    returns = pa.py_buffer(base64.b64decode(request["returns"]))
    return request, pa.ipc.open_stream(returns).schema


def _runs(function):
    # Importing the module, for example from a unit test, only defines the function.
    return function.__module__ == "__main__" and len(sys.argv) > 1


def _table(value, schema):
    if hasattr(value, "to_arrow"):  # Polars
        value = value.to_arrow()
    names = list(value.column_names if isinstance(value, pa.Table) else value.columns)
    if names != schema.names:
        raise ValueError(f"the function returned columns {names}, not {schema.names}")
    if isinstance(value, pa.Table):
        return value.cast(schema)
    return pa.Table.from_pandas(value, schema=schema, preserve_index=False)


def table_function(function):
    """Run ``function(tables, parameters)``: Arrow tables by name in, one table out.

    The result may be a pandas or Polars data frame or an Arrow table.
    """
    if _runs(function):
        sys.stdout = sys.stderr
        request, schema = _request()
        tables = {name: pq.read_table(path) for name, path in request["inputs"].items()}
        result = function(tables, request["parameters"])
        pq.write_table(_table(result, schema), request["output"])
    return function


def scalar_function(function):
    """Run ``function(*arrays)``: equally long Arrow arrays in, one value per row out.

    The result may be an Arrow array, a pandas or Polars series, or a list.
    """
    if _runs(function):
        replies = sys.stdout.buffer
        sys.stdout = sys.stderr
        _, schema = _request()
        kind = schema.field(0).type
        with pa.ipc.open_stream(sys.stdin.buffer) as batches:
            with pa.ipc.new_stream(replies, schema) as writer:
                for batch in batches:
                    result = function(*batch.columns)
                    if hasattr(result, "to_arrow"):  # Polars
                        result = result.to_arrow()
                    if isinstance(result, pa.ChunkedArray):
                        result = result.combine_chunks()
                    if isinstance(result, pa.Array):
                        result = result.cast(kind)
                    else:
                        result = pa.array(result, type=kind, from_pandas=True)
                    writer.write_batch(pa.record_batch([result], schema=schema))
                    replies.flush()
    return function
