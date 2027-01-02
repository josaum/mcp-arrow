"""Prints "a.equals(b): True" while two dictionary types compare equal whose values are different extension types (Arrow C++ 27.0.0).

    python docs/upstream/repro/arrow_dictionary_equality.py

Needs pyarrow. When the fault is gone, it prints False there, as it does in its last line for values that are no extension types.
"""

import pyarrow as pa

print("pyarrow", pa.__version__)
a = pa.dictionary(pa.int8(), pa.uuid())
b = pa.dictionary(pa.int32(), pa.json_(pa.string()))
print("types:", a, "|", b)
print("a.equals(b):", a.equals(b), " a == b:", a == b)
c = pa.dictionary(pa.int8(), pa.string())
d = pa.dictionary(pa.int32(), pa.binary())
print("without extension values:", c.equals(d))
