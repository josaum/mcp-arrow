"""Ends with a segmentation fault after its first line while nbytes cannot measure a union without rows (Arrow C++ 27.0.0).

    python docs/upstream/repro/arrow_union_nbytes.py [sparse|dense] [file|stream]

Needs pyarrow. The union is the item of a column of lists that are all empty. Written to an Arrow file or stream and read
back, it has no buffers, and nbytes reads them all the same. When the fault is gone, the second line is "nbytes:" and a number.
"""

import io
import sys

import pyarrow as pa
import pyarrow.ipc

kind = sys.argv[1] if len(sys.argv) > 1 else "sparse"
how = sys.argv[2] if len(sys.argv) > 2 else "file"
types = pa.array([], pa.int8())
children = [pa.array([], pa.int64()), pa.array([], pa.string())]
if kind == "sparse":
    union = pa.UnionArray.from_sparse(types, children, ["a", "b"])
else:
    union = pa.UnionArray.from_dense(types, pa.array([], pa.int32()), children, ["a", "b"])
table = pa.table({"u": pa.ListArray.from_arrays(pa.array([0, 0, 0, 0], pa.int32()), union)})  # three lists, all empty
sink = io.BytesIO()
with pa.ipc.new_file(sink, table.schema) if how == "file" else pa.ipc.new_stream(sink, table.schema) as writer:
    writer.write_table(table)
back = (pa.ipc.open_file(sink.getvalue()) if how == "file" else pa.ipc.open_stream(sink.getvalue())).read_all()
items = back.column("u").chunk(0).values
print("pyarrow", pa.__version__, kind, how, "rows:", back.num_rows, "union rows:", len(items), "union buffers:", [None if buffer is None else buffer.size for buffer in items.buffers()], flush=True)
print("nbytes:", back.nbytes, flush=True)
