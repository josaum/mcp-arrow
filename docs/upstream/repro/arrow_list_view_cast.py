"""Prints "offsets buffer bytes: 16 needed: 20" while a cast from list-view to list writes one offset too few (Arrow C++ 27.0.0).

    python docs/upstream/repro/arrow_list_view_cast.py

Needs pyarrow. When the fault is gone, both numbers are 20 and the last line is "validate: ok".
"""

import pyarrow as pa

print("pyarrow", pa.__version__)
views = pa.array([[1], [2, 3], None, []], pa.list_view(pa.int32()))
made = views.cast(pa.list_(pa.int32()))
print("cast:", made.type, "offsets buffer bytes:", made.buffers()[1].size, "needed:", 4 * (len(made) + 1))
try:
    made.validate(full=True)
    print("validate: ok")
except pa.ArrowInvalid as error:
    print("validate:", error)
