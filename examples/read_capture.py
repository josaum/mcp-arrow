"""Reads capture.arrows with PyArrow. It shares no code with the TypeScript side."""
import json
import sys
import pyarrow as pa

buf = pa.BufferReader(open(sys.argv[1] if len(sys.argv) > 1 else "capture.arrows", "rb").read())
while buf.tell() < buf.size():
    table = pa.ipc.open_stream(buf).read_all()
    table.validate(full=True)
    meta = {k.decode(): v.decode() for k, v in (table.schema.metadata or {}).items()}
    print(f"{meta['mcp.layout']:8} {table.num_rows:6} rows  {', '.join(f'{f.name}:{f.type}' for f in table.schema)}")
    if meta["mcp.layout"] == "table":
        print("  first row:", table.slice(0, 1).to_pylist()[0])
        print("  envelope: ", json.dumps(json.loads(meta["mcp.envelope"]))[:150])
