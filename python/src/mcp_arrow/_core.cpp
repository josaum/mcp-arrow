// The MCP-over-Arrow wire format, against Arrow C++. Must stay in step with src/arrow/codec.ts.
//
// One JSON-RPC message = one complete Arrow IPC stream, in one of two layouts:
//   control  one row: kind, id, method, body (JSON text)
//   table    the message's rows are native columns; the rest is in the schema metadata

#include <arrow/api.h>
#include <arrow/array/array_dict.h>
#include <arrow/io/memory.h>
#include <arrow/ipc/api.h>
#include <arrow/python/common.h>
#include <arrow/python/pyarrow.h>
#include <arrow/util/compression.h>
#include <arrow/util/float16.h>
#include <arrow/util/key_value_metadata.h>
#include <pybind11/pybind11.h>
#include <pybind11/stl.h>

#ifndef _WIN32
#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

#include <cerrno>
#include <cmath>
#include <cstring>
#include <limits>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_set>
#include <vector>

namespace py = pybind11;
using arrow::Result;
using arrow::Status;

namespace {

constexpr int64_t kMaxSafe = (int64_t{1} << 53) - 1;  // largest integer JavaScript numbers hold exactly
constexpr char kLayout[] = "mcp.layout";
constexpr char kEnvelope[] = "mcp.envelope";
constexpr char kRowsKey[] = "mcp.rows_key";
constexpr char kRowsIn[] = "mcp.rows_in";

// ---------------------------------------------------------------- errors

void Check(const Status& s) {
  if (s.ok()) return;
  if (PyErr_Occurred()) throw py::error_already_set();
  if (s.IsOutOfMemory()) {
    PyErr_SetString(PyExc_MemoryError, s.message().c_str());
    throw py::error_already_set();
  }
  throw py::value_error(s.message());
}

template <typename T>
T Get(Result<T> r) {
  Check(r.status());
  return std::move(r).ValueUnsafe();
}

py::object Own(PyObject* p) {
  if (p == nullptr) throw py::error_already_set();
  return py::reinterpret_steal<py::object>(p);
}

// ---------------------------------------------------------------- memory

/// Arrow's default pool, with a limit on how much one Decode() call may allocate. LZ4 can expand
/// about 255 times, so the limit on wire bytes does not bound memory. The pool itself is never
/// destroyed, because the buffers it hands out live as long as the tables that use them.
class DecodePool : public arrow::MemoryPool {
 public:
  static DecodePool* Instance() {
    static auto* pool = new DecodePool;
    return pool;
  }
  static inline thread_local int64_t budget = std::numeric_limits<int64_t>::max();

  using MemoryPool::Allocate;
  using MemoryPool::Free;
  using MemoryPool::Reallocate;

  Status Allocate(int64_t size, int64_t alignment, uint8_t** out) override {
    ARROW_RETURN_NOT_OK(Spend(size));
    return base_->Allocate(size, alignment, out);
  }
  Status Reallocate(int64_t old_size, int64_t new_size, int64_t alignment, uint8_t** ptr) override {
    if (new_size > old_size) {
      ARROW_RETURN_NOT_OK(Spend(new_size - old_size));
    }
    return base_->Reallocate(old_size, new_size, alignment, ptr);
  }
  void Free(uint8_t* buffer, int64_t size, int64_t alignment) override { base_->Free(buffer, size, alignment); }
  int64_t bytes_allocated() const override { return base_->bytes_allocated(); }
  int64_t max_memory() const override { return base_->max_memory(); }
  int64_t total_bytes_allocated() const override { return base_->total_bytes_allocated(); }
  int64_t num_allocations() const override { return base_->num_allocations(); }
  std::string backend_name() const override { return base_->backend_name(); }

 private:
  static Status Spend(int64_t bytes) {
    if (bytes > budget) return Status::Invalid("Arrow frame needs more memory than allowed once decompressed");
    budget -= bytes;
    return Status::OK();
  }
  arrow::MemoryPool* base_ = arrow::default_memory_pool();
};

struct BudgetScope {
  explicit BudgetScope(int64_t bytes) : saved(DecodePool::budget) { DecodePool::budget = bytes; }
  ~BudgetScope() { DecodePool::budget = saved; }
  int64_t saved;
};

// ---------------------------------------------------------------- JSON rows -> columns

enum class Kind : uint8_t {
  kNone,
  kBool,
  kInt,
  kFloat,
  kText
};

struct ColumnPlan {
  Kind kind = Kind::kNone;
  int64_t low = std::numeric_limits<int64_t>::max();
  int64_t high = std::numeric_limits<int64_t>::min();
};

/// Widens a column's plan to cover one more value. False when no lossless column exists.
bool Admit(PyObject* v, ColumnPlan* plan) {
  if (v == Py_None) return true;
  Kind kind;
  if (PyBool_Check(v)) {
    kind = Kind::kBool;
  } else if (PyLong_CheckExact(v)) {
    int overflow = 0;
    const long long n = PyLong_AsLongLongAndOverflow(v, &overflow);
    if (overflow != 0 || n > kMaxSafe || n < -kMaxSafe) return false;
    plan->low = std::min<int64_t>(plan->low, n);
    plan->high = std::max<int64_t>(plan->high, n);
    kind = plan->kind == Kind::kFloat ? Kind::kFloat : Kind::kInt;
  } else if (PyFloat_CheckExact(v)) {
    if (!std::isfinite(PyFloat_AS_DOUBLE(v))) return false;
    if (plan->kind == Kind::kInt) plan->kind = Kind::kFloat;
    kind = Kind::kFloat;
  } else if (PyUnicode_CheckExact(v)) {
    kind = Kind::kText;
  } else {
    return false;
  }
  if (plan->kind != Kind::kNone && plan->kind != kind) return false;
  plan->kind = kind;
  return true;
}

/// UTF-8 view of a str, or nullopt when it has surrogates and so is not valid Unicode text.
std::optional<std::string_view> Text(PyObject* v) {
  Py_ssize_t size;
  const char* data = PyUnicode_AsUTF8AndSize(v, &size);
  if (data == nullptr) {
    if (!PyErr_ExceptionMatches(PyExc_UnicodeEncodeError)) throw py::error_already_set();
    PyErr_Clear();
    return std::nullopt;
  }
  return std::string_view(data, static_cast<size_t>(size));
}

template <typename Builder, typename Append>
std::shared_ptr<arrow::Array> Build(Builder&& builder, PyObject** cells, size_t rows, size_t stride, Append append) {
  Check(builder.Reserve(static_cast<int64_t>(rows)));
  for (size_t r = 0; r < rows; ++r) {
    PyObject* v = cells[r * stride];
    Check(v == Py_None ? builder.AppendNull() : append(builder, v));
  }
  return Get(builder.Finish());
}

/// Null when some text is not valid Unicode.
std::shared_ptr<arrow::Array> BuildText(PyObject** cells, size_t rows, size_t stride) {
  std::vector<std::string_view> texts(rows);
  std::unordered_set<std::string_view> distinct;
  const size_t limit = rows >= 16 ? rows / 4 : 0;  // dictionary-encode repetitive text only
  for (size_t r = 0; r < rows; ++r) {
    PyObject* v = cells[r * stride];
    if (v == Py_None) continue;
    const auto text = Text(v);
    if (!text) return nullptr;
    texts[r] = *text;
    if (distinct.size() <= limit) distinct.insert(*text);
  }
  size_t next = 0;
  const auto append = [&](auto& b, PyObject*) { return b.Append(texts[next]); };
  const auto build = [&](auto&& builder) {
    Check(builder.Reserve(static_cast<int64_t>(rows)));
    for (; next < rows; ++next) {
      Check(cells[next * stride] == Py_None ? builder.AppendNull() : append(builder, nullptr));
    }
    return Get(builder.Finish());
  };
  if (!distinct.empty() && distinct.size() <= limit) return build(arrow::StringDictionary32Builder());
  return build(arrow::StringViewBuilder());
}

std::shared_ptr<arrow::Array> BuildColumn(const ColumnPlan& plan, PyObject** cells, size_t rows, size_t stride) {
  switch (plan.kind) {
    case Kind::kBool:
      return Build(arrow::BooleanBuilder(), cells, rows, stride, [](auto& b, PyObject* v) { return b.Append(v == Py_True); });
    case Kind::kInt:
      if (plan.low >= std::numeric_limits<int32_t>::min() && plan.high <= std::numeric_limits<int32_t>::max()) {
        return Build(arrow::Int32Builder(), cells, rows, stride,
                     [](auto& b, PyObject* v) { return b.Append(static_cast<int32_t>(PyLong_AsLong(v))); });
      }
      return Build(arrow::Int64Builder(), cells, rows, stride,
                   [](auto& b, PyObject* v) { return b.Append(PyLong_AsLongLong(v)); });
    case Kind::kFloat:
      return Build(arrow::DoubleBuilder(), cells, rows, stride, [](auto& b, PyObject* v) { return b.Append(PyFloat_AsDouble(v)); });
    default:
      return BuildText(cells, rows, stride);
  }
}

/// A table holding these rows exactly, or null when they are not flat, uniform records.
std::shared_ptr<arrow::Table> PlanTable(py::handle rows) {
  if (!PyList_Check(rows.ptr())) return nullptr;
  const size_t count = static_cast<size_t>(PyList_GET_SIZE(rows.ptr()));
  if (count == 0) return nullptr;
  PyObject* first = PyList_GET_ITEM(rows.ptr(), 0);
  if (!PyDict_CheckExact(first) || PyDict_GET_SIZE(first) == 0) return nullptr;

  std::vector<py::object> keys;
  std::vector<std::string> names;
  for (const auto& item : py::reinterpret_borrow<py::dict>(first)) {
    if (!PyUnicode_CheckExact(item.first.ptr())) return nullptr;
    const auto name = Text(item.first.ptr());
    if (!name || *name == "__proto__") return nullptr;
    keys.push_back(py::reinterpret_borrow<py::object>(item.first));
    names.emplace_back(*name);
  }
  const size_t width = keys.size();

  // Borrowed references. They stay valid because nothing below runs Python code.
  std::vector<PyObject*> cells(count * width);
  std::vector<ColumnPlan> plans(width);
  for (size_t r = 0; r < count; ++r) {
    PyObject* row = PyList_GET_ITEM(rows.ptr(), static_cast<Py_ssize_t>(r));
    if (!PyDict_CheckExact(row) || static_cast<size_t>(PyDict_GET_SIZE(row)) != width) return nullptr;
    for (size_t c = 0; c < width; ++c) {
      PyObject* v = PyDict_GetItemWithError(row, keys[c].ptr());
      if (v == nullptr) {
        if (PyErr_Occurred()) throw py::error_already_set();
        return nullptr;
      }
      if (!Admit(v, &plans[c])) return nullptr;
      cells[r * width + c] = v;
    }
  }

  arrow::ArrayVector columns;
  arrow::FieldVector fields;
  for (size_t c = 0; c < width; ++c) {
    auto column = BuildColumn(plans[c], cells.data() + c, count, width);
    if (!column) return nullptr;
    fields.push_back(arrow::field(names[c], column->type(), column->null_count() > 0));
    columns.push_back(std::move(column));
  }
  return arrow::Table::Make(arrow::schema(std::move(fields)), std::move(columns), static_cast<int64_t>(count));
}

// ---------------------------------------------------------------- columns -> JSON rows

using Cells = std::vector<py::object>;

/// Limits what one RowsFromTable() call may build. A few bytes of Arrow can stand for billions of rows, because null
/// and run-end encoded columns take no space per row. Python's lock serialises access.
int64_t row_budget = std::numeric_limits<int64_t>::max();
void SpendRows(int64_t count, int64_t bytes_each) {
  if (count > row_budget / bytes_each) throw py::value_error("These columns need more memory than allowed once turned into rows");
  row_budget -= count * bytes_each;
}

py::object PlainInt(int64_t v) {
  if (v >= -kMaxSafe && v <= kMaxSafe) return Own(PyLong_FromLongLong(v));
  return py::str(std::to_string(v));
}
py::object PlainFloat(double v) { return std::isfinite(v) ? Own(PyFloat_FromDouble(v)) : py::none(); }
py::object PlainText(std::string_view v) {
  return Own(PyUnicode_DecodeUTF8(v.data(), static_cast<Py_ssize_t>(v.size()), nullptr));
}
py::object Base64(std::string_view v) {
  static const char* alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  std::string out;
  out.reserve((v.size() + 2) / 3 * 4);
  for (size_t i = 0; i < v.size(); i += 3) {
    uint32_t n = static_cast<uint8_t>(v[i]) << 16;
    if (i + 1 < v.size()) n |= static_cast<uint8_t>(v[i + 1]) << 8;
    if (i + 2 < v.size()) n |= static_cast<uint8_t>(v[i + 2]);
    out += alphabet[n >> 18];
    out += alphabet[(n >> 12) & 63];
    out += i + 1 < v.size() ? alphabet[(n >> 6) & 63] : '=';
    out += i + 2 < v.size() ? alphabet[n & 63] : '=';
  }
  return PlainText(out);
}
/// Always in full, never with an exponent.
py::object PlainDecimal(std::string digits, int32_t scale) {
  if (scale > 1000 || scale < -1000) throw py::value_error("Decimal scale is out of range");  // each step is a character
  const bool negative = !digits.empty() && digits[0] == '-';
  if (negative) digits.erase(0, 1);
  if (scale > 0) {
    if (digits.size() <= static_cast<size_t>(scale)) digits.insert(0, scale + 1 - digits.size(), '0');
    digits.insert(digits.size() - scale, ".");
  } else if (scale < 0 && digits != "0") {
    digits.append(-scale, '0');
  }
  return PlainText(negative ? "-" + digits : digits);
}
int64_t FloorDiv(int64_t a, int64_t b) { return a / b - (a % b != 0 && a < 0 ? 1 : 0); }

Cells ToCells(const arrow::Array& array);

template <typename ArrayT, typename F>
Cells Map(const arrow::Array& array, F convert) {
  const auto& typed = static_cast<const ArrayT&>(array);
  Cells out;
  out.reserve(static_cast<size_t>(array.length()));
  for (int64_t i = 0; i < array.length(); ++i) {
    out.push_back(array.IsNull(i) ? py::object(py::none()) : convert(typed, i));
  }
  return out;
}

template <typename ArrayT>
Cells MapValues(const arrow::Array& array) {
  return Map<ArrayT>(array, [](const ArrayT& a, int64_t i) -> py::object {
    using T = decltype(a.Value(i));
    if constexpr (std::is_floating_point_v<T>) return PlainFloat(a.Value(i));
    else return PlainInt(static_cast<int64_t>(a.Value(i)));
  });
}

/// The stretch of child values that these lists use. A slice of a long array needs only a little of its child.
template <typename ArrayT>
std::pair<int64_t, int64_t> ChildRange(const ArrayT& lists) {
  int64_t first = std::numeric_limits<int64_t>::max(), last = 0;
  for (int64_t i = 0; i < lists.length(); ++i) {
    if (lists.IsNull(i) || lists.value_length(i) == 0) continue;
    first = std::min<int64_t>(first, lists.value_offset(i));
    last = std::max<int64_t>(last, lists.value_offset(i) + lists.value_length(i));
  }
  return last == 0 ? std::pair<int64_t, int64_t>{0, 0} : std::pair<int64_t, int64_t>{first, last - first};
}

template <typename ArrayT>
Cells MapLists(const arrow::Array& array) {
  const auto& lists = static_cast<const ArrayT&>(array);
  const auto [first, count] = ChildRange(lists);
  const Cells items = ToCells(*lists.values()->Slice(first, count));
  return Map<ArrayT>(array, [&, first = first](const ArrayT& a, int64_t i) -> py::object {
    SpendRows(a.value_length(i) + 8, 8);  // list views may overlap
    py::list out(a.value_length(i));
    for (int64_t j = 0; j < a.value_length(i); ++j) out[j] = items[static_cast<size_t>(a.value_offset(i) + j - first)];
    return out;
  });
}

template <typename ArrayT, typename F>
Cells MapViews(const arrow::Array& array, F convert) {
  return Map<ArrayT>(array, [&](const ArrayT& a, int64_t i) {
    const std::string_view v = a.GetView(i);
    SpendRows(static_cast<int64_t>(v.size()) + 50, 1);  // many rows may share one stretch of text
    return convert(v);
  });
}

/// JSON form of every value. Integers too big for a JSON number and decimals become strings,
/// dates and timestamps become milliseconds since 1970, and binary becomes base64.
Cells ToCells(const arrow::Array& array) {
  SpendRows(array.length(), 24);
  using T = arrow::Type;
  switch (array.type_id()) {
    case T::NA: return Cells(static_cast<size_t>(array.length()), py::none());
    case T::BOOL:
      return Map<arrow::BooleanArray>(array, [](const auto& a, int64_t i) -> py::object { return py::bool_(a.Value(i)); });
    case T::INT8: return MapValues<arrow::Int8Array>(array);
    case T::INT16: return MapValues<arrow::Int16Array>(array);
    case T::INT32: return MapValues<arrow::Int32Array>(array);
    case T::INT64: return MapValues<arrow::Int64Array>(array);
    case T::UINT8: return MapValues<arrow::UInt8Array>(array);
    case T::UINT16: return MapValues<arrow::UInt16Array>(array);
    case T::UINT32: return MapValues<arrow::UInt32Array>(array);
    case T::UINT64:
      return Map<arrow::UInt64Array>(array, [](const auto& a, int64_t i) -> py::object {
        const uint64_t v = a.Value(i);
        return v <= static_cast<uint64_t>(kMaxSafe) ? PlainInt(static_cast<int64_t>(v)) : py::object(py::str(std::to_string(v)));
      });
    case T::HALF_FLOAT:
      return Map<arrow::HalfFloatArray>(
          array, [](const auto& a, int64_t i) { return PlainFloat(arrow::util::Float16::FromBits(a.Value(i)).ToDouble()); });
    case T::FLOAT: return MapValues<arrow::FloatArray>(array);
    case T::DOUBLE: return MapValues<arrow::DoubleArray>(array);
    case T::STRING: return MapViews<arrow::StringArray>(array, PlainText);
    case T::LARGE_STRING: return MapViews<arrow::LargeStringArray>(array, PlainText);
    case T::STRING_VIEW: return MapViews<arrow::StringViewArray>(array, PlainText);
    case T::BINARY: return MapViews<arrow::BinaryArray>(array, Base64);
    case T::LARGE_BINARY: return MapViews<arrow::LargeBinaryArray>(array, Base64);
    case T::BINARY_VIEW: return MapViews<arrow::BinaryViewArray>(array, Base64);
    case T::FIXED_SIZE_BINARY: return MapViews<arrow::FixedSizeBinaryArray>(array, Base64);
    case T::DATE32:
      return Map<arrow::Date32Array>(array, [](const auto& a, int64_t i) { return PlainInt(int64_t{a.Value(i)} * 86400000); });
    case T::DATE64: return MapValues<arrow::Date64Array>(array);
    case T::TIMESTAMP: {
      const auto unit = static_cast<const arrow::TimestampType&>(*array.type()).unit();
      return Map<arrow::TimestampArray>(array, [unit](const auto& a, int64_t i) -> py::object {
        const int64_t v = a.Value(i);
        switch (unit) {
          case arrow::TimeUnit::SECOND:
            return v <= kMaxSafe / 1000 && v >= -kMaxSafe / 1000 ? PlainInt(v * 1000) : throw py::value_error("Timestamp is out of range");
          case arrow::TimeUnit::MILLI: return PlainInt(v);
          case arrow::TimeUnit::MICRO: return PlainInt(FloorDiv(v, 1000));
          default: return PlainInt(FloorDiv(v, 1000000));
        }
      });
    }
    case T::TIME32: return MapValues<arrow::Time32Array>(array);
    case T::TIME64: return MapValues<arrow::Time64Array>(array);
    case T::DURATION: return MapValues<arrow::DurationArray>(array);
    case T::DECIMAL128: {
      const int32_t scale = static_cast<const arrow::DecimalType&>(*array.type()).scale();
      return Map<arrow::Decimal128Array>(array, [scale](const auto& a, int64_t i) {
        return PlainDecimal(arrow::Decimal128(a.GetValue(i)).ToIntegerString(), scale);
      });
    }
    case T::DECIMAL256: {
      const int32_t scale = static_cast<const arrow::DecimalType&>(*array.type()).scale();
      return Map<arrow::Decimal256Array>(array, [scale](const auto& a, int64_t i) {
        return PlainDecimal(arrow::Decimal256(a.GetValue(i)).ToIntegerString(), scale);
      });
    }
    case T::DICTIONARY: {
      const auto& dict = static_cast<const arrow::DictionaryArray&>(array);
      const Cells values = ToCells(*dict.dictionary());  // each distinct value becomes one shared object
      return Map<arrow::DictionaryArray>(array, [&](const auto& a, int64_t i) { return values[static_cast<size_t>(a.GetValueIndex(i))]; });
    }
    case T::LIST: return MapLists<arrow::ListArray>(array);
    case T::LARGE_LIST: return MapLists<arrow::LargeListArray>(array);
    case T::FIXED_SIZE_LIST: return MapLists<arrow::FixedSizeListArray>(array);
    case T::STRUCT: {
      const auto& structs = static_cast<const arrow::StructArray&>(array);
      std::vector<Cells> children;
      Cells names;
      for (int c = 0; c < structs.num_fields(); ++c) {
        children.push_back(ToCells(*structs.field(c)));
        names.push_back(PlainText(structs.struct_type()->field(c)->name()));
      }
      SpendRows(array.length(), 200);
      return Map<arrow::StructArray>(array, [&](const auto&, int64_t i) -> py::object {
        py::dict out;
        for (size_t c = 0; c < names.size(); ++c) out[names[c]] = children[c][static_cast<size_t>(i)];
        return out;
      });
    }
    case T::DECIMAL32: {
      const int32_t scale = static_cast<const arrow::DecimalType&>(*array.type()).scale();
      return Map<arrow::Decimal32Array>(array, [scale](const auto& a, int64_t i) {
        return PlainDecimal(arrow::Decimal32(a.GetValue(i)).ToIntegerString(), scale);
      });
    }
    case T::DECIMAL64: {
      const int32_t scale = static_cast<const arrow::DecimalType&>(*array.type()).scale();
      return Map<arrow::Decimal64Array>(array, [scale](const auto& a, int64_t i) {
        return PlainDecimal(arrow::Decimal64(a.GetValue(i)).ToIntegerString(), scale);
      });
    }
    case T::LIST_VIEW: return MapLists<arrow::ListViewArray>(array);
    case T::LARGE_LIST_VIEW: return MapLists<arrow::LargeListViewArray>(array);
    case T::MAP: {  // an object, with keys as text
      const auto& maps = static_cast<const arrow::MapArray&>(array);
      const auto [first, count] = ChildRange(maps);
      const Cells keys = ToCells(*maps.keys()->Slice(first, count));
      const Cells items = ToCells(*maps.items()->Slice(first, count));
      return Map<arrow::MapArray>(array, [&, first = first](const auto& a, int64_t i) -> py::object {
        py::dict out;
        SpendRows(a.value_length(i) + 1, 100);
        for (int64_t j = a.value_offset(i) - first; j < a.value_offset(i) - first + a.value_length(i); ++j) {
          out[py::str(keys[static_cast<size_t>(j)])] = items[static_cast<size_t>(j)];
        }
        return out;
      });
    }
    case T::SPARSE_UNION:
    case T::DENSE_UNION: {
      const auto& unions = static_cast<const arrow::UnionArray&>(array);
      std::vector<Cells> children;
      for (int c = 0; c < unions.num_fields(); ++c) children.push_back(ToCells(*unions.field(c)));
      Cells out;
      for (int64_t i = 0; i < array.length(); ++i) {
        const int64_t at = array.type_id() == T::DENSE_UNION ? static_cast<const arrow::DenseUnionArray&>(array).value_offset(i) : i;
        out.push_back(children[static_cast<size_t>(unions.child_id(i))][static_cast<size_t>(at)]);
      }
      return out;
    }
    case T::INTERVAL_MONTHS:  // [years, months]
      return Map<arrow::MonthIntervalArray>(array, [](const auto& a, int64_t i) -> py::object {
        return Own(Py_BuildValue("[ii]", a.Value(i) / 12, a.Value(i) % 12));
      });
    case T::INTERVAL_DAY_TIME:  // [days, milliseconds]
      return Map<arrow::DayTimeIntervalArray>(array, [](const auto& a, int64_t i) -> py::object {
        return Own(Py_BuildValue("[ii]", a.GetValue(i).days, a.GetValue(i).milliseconds));
      });
    case T::INTERVAL_MONTH_DAY_NANO:  // [months, days, nanoseconds]
      return Map<arrow::MonthDayNanoIntervalArray>(array, [](const auto& a, int64_t i) -> py::object {
        const auto v = a.GetValue(i);
        return Own(Py_BuildValue("[iiO]", v.months, v.days, PlainInt(v.nanoseconds).ptr()));
      });
    case T::RUN_END_ENCODED: {
      const auto& runs = static_cast<const arrow::RunEndEncodedArray&>(array);
      const Cells values = ToCells(*runs.values());
      Cells ends = ToCells(*runs.run_ends());
      Cells out;
      size_t run = static_cast<size_t>(runs.FindPhysicalOffset());
      for (int64_t i = 0; i < array.length(); ++i) {
        while (run < ends.size() && PyLong_AsLongLong(ends[run].ptr()) <= array.offset() + i) ++run;
        out.push_back(values.at(run));
      }
      return out;
    }
    case T::EXTENSION: return ToCells(*static_cast<const arrow::ExtensionArray&>(array).storage());
    default:
      throw py::value_error("Columns of type " + array.type()->ToString() + " cannot be turned into JSON rows");
  }
}

py::list RowsFromTable(const arrow::Table& table, std::optional<int64_t> max_memory) {
  struct Scope {
    int64_t saved = row_budget;
    ~Scope() { row_budget = saved; }
  } scope;
  row_budget = max_memory.value_or(std::numeric_limits<int64_t>::max());
  SpendRows(table.num_rows(), 200);
  const size_t rows = static_cast<size_t>(table.num_rows());
  py::list out(rows);
  for (size_t r = 0; r < rows; ++r) out[r] = py::dict();
  for (int c = 0; c < table.num_columns(); ++c) {
    const py::object name = PlainText(table.field(c)->name());
    size_t r = 0;
    for (const auto& chunk : table.column(c)->chunks()) {
      for (const auto& cell : ToCells(*chunk)) {
        if (PyDict_SetItem(PyList_GET_ITEM(out.ptr(), static_cast<Py_ssize_t>(r++)), name.ptr(), cell.ptr()) != 0) {
          throw py::error_already_set();
        }
      }
    }
  }
  return out;
}

// ---------------------------------------------------------------- frames

py::object Dumps(py::handle value) {  // pydantic's serializer: UTF-8 bytes, with NaN written as null
  static PyObject* fn = py::object(py::module_::import("pydantic_core").attr("to_json")).release().ptr();
  return py::handle(fn)(value, py::arg("inf_nan_mode") = "null");
}
py::object Loads(std::string_view text) {
  static PyObject* fn = py::object(py::module_::import("json").attr("loads")).release().ptr();
  return py::handle(fn)(PlainText(text));
}

using Metadata = std::vector<std::pair<std::string, std::string>>;

/// The table's own metadata, without any left over from an earlier trip over the wire.
Metadata OwnMetadata(const arrow::Schema& schema) {
  Metadata out;
  if (schema.metadata()) {
    for (int64_t i = 0; i < schema.metadata()->size(); ++i) {
      if (schema.metadata()->key(i).rfind("mcp.", 0) != 0) out.emplace_back(schema.metadata()->key(i), schema.metadata()->value(i));
    }
  }
  return out;
}

std::shared_ptr<const arrow::KeyValueMetadata> MakeMetadata(const Metadata& pairs) {
  auto out = std::make_shared<arrow::KeyValueMetadata>();
  for (const auto& [k, v] : pairs) out->Append(k, v);
  return pairs.empty() ? nullptr : out;
}

Result<std::shared_ptr<arrow::Buffer>> Write(std::shared_ptr<arrow::Table> table, const Metadata& ours, arrow::Compression::type compression) {
  // One dictionary per column: not every reader handles a dictionary that changes mid-stream.
  // Nested dictionaries cannot be unified; those are written as Arrow sees fit.
  if (auto unified = arrow::DictionaryUnifier::UnifyTable(*table); unified.ok()) table = std::move(unified).ValueUnsafe();
  Metadata metadata = OwnMetadata(*table->schema());
  metadata.insert(metadata.end(), ours.begin(), ours.end());
  table = table->ReplaceSchemaMetadata(MakeMetadata(metadata));
  auto options = arrow::ipc::IpcWriteOptions::Defaults();
  if (compression != arrow::Compression::UNCOMPRESSED) {
    ARROW_ASSIGN_OR_RAISE(options.codec, arrow::util::Codec::Create(compression));
  }
  ARROW_ASSIGN_OR_RAISE(auto sink, arrow::io::BufferOutputStream::Create());
  ARROW_ASSIGN_OR_RAISE(auto writer, arrow::ipc::MakeStreamWriter(sink, table->schema(), options));
  ARROW_RETURN_NOT_OK(writer->WriteTable(*table));
  ARROW_RETURN_NOT_OK(writer->Close());
  return sink->Finish();
}

py::bytes WriteFrame(std::shared_ptr<arrow::Table> table, const Metadata& ours, arrow::Compression::type compression) {
  Result<std::shared_ptr<arrow::Buffer>> buffer;
  {
    py::gil_scoped_release release;
    buffer = Write(std::move(table), ours, compression);
  }
  const auto done = Get(std::move(buffer));
  return py::bytes(reinterpret_cast<const char*>(done->data()), static_cast<size_t>(done->size()));
}

std::shared_ptr<arrow::Table> Unwrap(py::handle table) {
  if (!arrow::py::is_table(table.ptr())) throw py::type_error("Expected a pyarrow.Table");
  return Get(arrow::py::unwrap_table(table.ptr()));
}
py::object Wrap(const std::shared_ptr<arrow::Table>& table) { return Own(arrow::py::wrap_table(table)); }

py::bytes EncodeControl(const py::dict& message) {
  const bool has_method = message.contains("method");
  const char* kind = has_method ? (message.contains("id") ? "request" : "notification") : (message.contains("error") ? "error" : "result");
  py::dict body;
  for (const auto& [k, v] : message) {
    const std::string name = py::cast<std::string>(k);
    if (name != "jsonrpc" && name != "id" && name != "method") body[k] = v;
  }
  const auto json = [&](const char* name) -> std::optional<std::string> {
    if (!message.contains(name)) return std::nullopt;
    return Dumps(message[name]).cast<std::string>();  // JSON keeps 1 and "1" distinct
  };
  const std::pair<const char*, std::optional<std::string>> cells[] = {
      {"kind", kind}, {"id", json("id")}, {"method", json("method")}, {"body", Dumps(body).cast<std::string>()}};
  arrow::FieldVector fields;
  arrow::ArrayVector columns;
  for (const auto& [name, value] : cells) {
    arrow::StringViewBuilder builder;
    Check(value ? builder.Append(*value) : builder.AppendNull());
    fields.push_back(arrow::field(name, arrow::utf8_view(), std::strcmp(name, "id") == 0 || std::strcmp(name, "method") == 0));
    columns.push_back(Get(builder.Finish()));
  }
  return WriteFrame(arrow::Table::Make(arrow::schema(fields), columns, 1), {{kLayout, "control"}}, arrow::Compression::UNCOMPRESSED);
}

py::bytes EncodeTable(const py::dict& envelope, py::handle table, const std::string& where, std::optional<std::string> key,
                      const std::optional<std::string>& compression) {
  Metadata metadata = {{kLayout, "table"}, {kEnvelope, Dumps(envelope).cast<std::string>()}, {kRowsIn, where}};
  if (key) metadata.emplace_back(kRowsKey, *key);
  auto codec = arrow::Compression::UNCOMPRESSED;
  if (compression == "lz4") codec = arrow::Compression::LZ4_FRAME;
  else if (compression == "zstd") codec = arrow::Compression::ZSTD;
  else if (compression) throw py::value_error("Unknown compression: " + *compression);
  return WriteFrame(Unwrap(table), metadata, codec);
}

Result<std::shared_ptr<arrow::Table>> Read(std::shared_ptr<arrow::Buffer> data, int64_t max_memory) {
  BudgetScope scope(max_memory);
  auto options = arrow::ipc::IpcReadOptions::Defaults();
  options.memory_pool = DecodePool::Instance();
  options.use_threads = false;  // the budget is per thread
  ARROW_ASSIGN_OR_RAISE(auto reader, arrow::ipc::RecordBatchStreamReader::Open(std::make_shared<arrow::io::BufferReader>(std::move(data)), options));
  ARROW_ASSIGN_OR_RAISE(auto table, reader->ToTable());
  ARROW_RETURN_NOT_OK(table->ValidateFull());  // the bytes come from another program
  return table;
}

/// (message, table or None, "result" | "arguments", key or None). The message has None where a table's rows go.
py::tuple Decode(py::handle data, int64_t max_memory) {
  auto buffer = Get(arrow::py::PyBuffer::FromPyObject(data.ptr()));
  Result<std::shared_ptr<arrow::Table>> read;
  {
    py::gil_scoped_release release;
    read = Read(std::move(buffer), max_memory);
  }
  const auto table = Get(std::move(read));
  const auto metadata = table->schema()->metadata();
  const auto meta = [&](const char* key) -> std::optional<std::string> {
    if (!metadata) return std::nullopt;
    const int i = metadata->FindKey(key);
    return i < 0 ? std::nullopt : std::optional(metadata->value(i));
  };
  const auto layout = meta(kLayout);
  if (layout == "control") {
    const auto cell = [&](const char* name) -> std::optional<std::string> {
      const auto column = table->GetColumnByName(name);
      if (!column || table->num_rows() != 1) throw py::value_error("Unusable control frame");
      const auto value = Get(column->GetScalar(0));
      if (!value->is_valid) return std::nullopt;
      if (!arrow::is_base_binary_like(value->type->id()) && !arrow::is_binary_view_like(value->type->id())) throw py::value_error("Unusable control frame");
      return static_cast<const arrow::BaseBinaryScalar&>(*value).value->ToString();
    };
    py::dict message;
    message["jsonrpc"] = "2.0";
    for (const char* name : {"id", "method"}) {
      if (const auto text = cell(name)) message[name] = Loads(*text);
    }
    const auto text = cell("body");
    const py::object body = text ? Loads(*text) : py::none();
    if (!py::isinstance<py::dict>(body)) throw py::value_error("Control frame has no body");
    for (const auto& [k, v] : body.cast<py::dict>()) message[k] = v;
    return py::make_tuple(message, py::none(), py::none(), py::none());
  }
  if (layout != "table") throw py::value_error("Not an MCP-over-Arrow frame");
  const bool arguments = meta(kRowsIn) == "arguments";
  const auto key = meta(kRowsKey);
  const py::object envelope = Loads(meta(kEnvelope).value_or("null"));
  const auto child = [](const py::object& parent, const char* name) -> py::object {
    return py::isinstance<py::dict>(parent) && parent.contains(name) ? parent[name].cast<py::object>() : py::none();
  };
  const py::object holder = arguments ? child(child(envelope, "params"), "arguments") : child(envelope, "result");
  if (!py::isinstance<py::dict>(holder) || (arguments && !key)) throw py::value_error("Table frame has no usable envelope");
  const auto clean = table->ReplaceSchemaMetadata(MakeMetadata(OwnMetadata(*table->schema())));
  return py::make_tuple(envelope, Wrap(clean), arguments ? "arguments" : "result", key ? py::object(PlainText(*key)) : py::none());
}

// ---------------------------------------------------------------- shared memory (the out-of-band data plane)

/// Reads an Arrow IPC *file* held in any Python buffer, such as a memory map, without copying it.
/// The arrays point into that buffer and keep it alive. Only decompression allocates, within the budget.
Result<std::shared_ptr<arrow::Table>> ReadArrowFile(std::shared_ptr<arrow::Buffer> data, int64_t max_memory, bool full) {
  BudgetScope scope(max_memory);
  auto options = arrow::ipc::IpcReadOptions::Defaults();
  options.memory_pool = DecodePool::Instance();
  options.use_threads = false;  // the budget is per thread
  ARROW_ASSIGN_OR_RAISE(auto reader, arrow::ipc::RecordBatchFileReader::Open(std::make_shared<arrow::io::BufferReader>(std::move(data)), options));
  ARROW_ASSIGN_OR_RAISE(auto table, reader->ToTable());
  ARROW_RETURN_NOT_OK(full ? table->ValidateFull() : table->Validate());
  return table;
}

py::object ReadIpcFile(py::handle data, int64_t max_memory, bool full) {
  auto buffer = Get(arrow::py::PyBuffer::FromPyObject(data.ptr()));
  Result<std::shared_ptr<arrow::Table>> read;
  {
    py::gil_scoped_release release;
    read = ReadArrowFile(std::move(buffer), max_memory, full);
  }
  return Wrap(Get(std::move(read)));
}

Result<int64_t> WriteArrowFile(const arrow::Table& table, const std::shared_ptr<arrow::io::OutputStream>& sink, int32_t alignment) {
  auto options = arrow::ipc::IpcWriteOptions::Defaults();
  options.alignment = alignment;
  ARROW_ASSIGN_OR_RAISE(auto writer, arrow::ipc::MakeFileWriter(sink, table.schema(), options));
  ARROW_RETURN_NOT_OK(writer->WriteTable(table));
  ARROW_RETURN_NOT_OK(writer->Close());
  return sink->Tell();
}

#ifndef _WIN32
[[noreturn]] void ThrowErrno() {
  PyErr_SetFromErrno(PyExc_OSError);
  throw py::error_already_set();
}

/// Writes the table as an Arrow IPC file straight into the shared pages behind `fd`: one pass to learn
/// the size, one to write through a mapping. Works for memfd and for POSIX shared memory, which on
/// macOS cannot be written with write(). The mapping is gone when this returns, so the fd can be sealed.
Result<int64_t> WriteShared(std::shared_ptr<arrow::Table> table, int fd, int32_t alignment) {
  // The file format cannot replace a dictionary between batches.
  if (auto unified = arrow::DictionaryUnifier::UnifyTable(*table); unified.ok()) table = std::move(unified).ValueUnsafe();
  ARROW_ASSIGN_OR_RAISE(const int64_t size, WriteArrowFile(*table, std::make_shared<arrow::io::MockOutputStream>(), alignment));
  if (ftruncate(fd, size) != 0) return Status::IOError("Could not size the shared memory: ", std::strerror(errno));
#ifdef __linux__
  // Reserve the pages now. Without this, a full /dev/shm (64 MiB by default in containers) would not fail
  // here but kill the process with SIGBUS at the first write into the mapping.
  if (const int error = posix_fallocate(fd, 0, size); error != 0) {
    return Status::IOError("Not enough shared memory for ", size, " bytes: ", std::strerror(error));
  }
#endif
  void* memory = mmap(nullptr, static_cast<size_t>(size), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (memory == MAP_FAILED) return Status::IOError("Could not map the shared memory: ", std::strerror(errno));
  auto buffer = std::make_shared<arrow::MutableBuffer>(static_cast<uint8_t*>(memory), size);
  auto written = WriteArrowFile(*table, std::make_shared<arrow::io::FixedSizeBufferWriter>(buffer), alignment);
  munmap(memory, static_cast<size_t>(size));
  ARROW_RETURN_NOT_OK(written.status());
  if (*written != size) return Status::Invalid("The table changed size while it was written");
  return size;
}

int64_t WriteIpcFileShared(py::handle table, int fd, int32_t alignment) {
  auto unwrapped = Unwrap(table);
  Result<int64_t> size;
  {
    py::gil_scoped_release release;
    size = WriteShared(std::move(unwrapped), fd, alignment);
  }
  return Get(std::move(size));
}

int ShmOpen(const std::string& name, bool create) {
  const int fd = ::shm_open(name.c_str(), create ? (O_CREAT | O_EXCL | O_RDWR) : O_RDONLY, 0600);
  if (fd < 0) ThrowErrno();
  return fd;
}

void ShmUnlink(const std::string& name) {
  if (::shm_unlink(name.c_str()) != 0 && errno != ENOENT) ThrowErrno();
}
#endif

#ifdef __linux__
#ifndef F_ADD_SEALS
#define F_ADD_SEALS 1033
#define F_GET_SEALS 1034
#define F_SEAL_SEAL 0x0001
#define F_SEAL_SHRINK 0x0002
#define F_SEAL_GROW 0x0004
#define F_SEAL_WRITE 0x0008
#endif
#ifndef MFD_NOEXEC_SEAL
#define MFD_NOEXEC_SEAL 0x0008U
#endif

/// An anonymous, sealable piece of RAM. It has no name, so the kernel frees it when the last holder goes.
int MemfdCreate(const std::string& name) {
  int fd = ::memfd_create(name.c_str(), MFD_CLOEXEC | MFD_ALLOW_SEALING | MFD_NOEXEC_SEAL);
  if (fd < 0 && errno == EINVAL) fd = ::memfd_create(name.c_str(), MFD_CLOEXEC | MFD_ALLOW_SEALING);  // kernels before 6.3
  if (fd < 0) ThrowErrno();
  return fd;
}

/// Makes the memory immutable for every holder, this process included, and for good.
void Seal(int fd) {
  if (::fcntl(fd, F_ADD_SEALS, F_SEAL_SHRINK | F_SEAL_GROW | F_SEAL_WRITE | F_SEAL_SEAL) != 0) ThrowErrno();
}

py::list Seals(int fd) {
  const int seals = ::fcntl(fd, F_GET_SEALS);
  if (seals < 0) ThrowErrno();  // EINVAL: this file cannot be sealed, so it is not a memfd
  py::list names;
  if (seals & F_SEAL_WRITE) names.append("F_SEAL_WRITE");
  if (seals & F_SEAL_SHRINK) names.append("F_SEAL_SHRINK");
  if (seals & F_SEAL_GROW) names.append("F_SEAL_GROW");
  if (seals & F_SEAL_SEAL) names.append("F_SEAL_SEAL");
  return names;
}
#endif

/// Splits a byte stream into complete Arrow IPC streams, whatever the chunk boundaries.
class FrameReader {
 public:
  explicit FrameReader(int64_t max_frame_bytes) : max_(max_frame_bytes) {}

  size_t pending_bytes() const { return buffer_.size(); }

  py::list Push(const py::buffer& chunk) {
    const py::buffer_info info = chunk.request();
    if (info.ndim != 1 || info.itemsize != 1 || info.strides[0] != 1) throw py::type_error("Expected bytes");
    buffer_.append(static_cast<const char*>(info.ptr), static_cast<size_t>(info.size));
    py::list frames;
    size_t start = 0;  // everything before this has been handed out
    while (buffer_.size() - start - position_ >= 8) {
      const size_t at = start + position_;
      if (Load<uint32_t>(at) != 0xFFFFFFFFu) throw py::value_error("Corrupt Arrow stream: expected the 0xFFFFFFFF continuation marker");
      const int32_t length = Load<int32_t>(at + 4);
      if (length == 0) {  // end-of-stream marker closes the frame
        if (position_ != 0) frames.append(py::bytes(buffer_.data() + start, position_ + 8));  // on its own it is a keep-alive
        start = at + 8;
        position_ = 0;
        continue;
      }
      if (length < 0) throw py::value_error("Corrupt Arrow stream: negative metadata length");
      Limit(static_cast<int64_t>(position_) + 8 + length);
      if (buffer_.size() - at - 8 < static_cast<size_t>(length)) break;
      const int64_t body = BodyLength(at + 8, static_cast<size_t>(length));
      if (body < 0 || body > max_) throw py::value_error("Arrow frame exceeds the " + std::to_string(max_) + "-byte limit");
      const size_t total = 8 + static_cast<size_t>(length) + static_cast<size_t>(body);
      Limit(static_cast<int64_t>(position_ + total));
      if (buffer_.size() - at < total) break;
      position_ += total;
    }
    buffer_.erase(0, start);
    return frames;
  }

 private:
  template <typename T>
  T Load(size_t at) const {  // Arrow IPC metadata is little-endian, as is every platform pyarrow has wheels for
    T v;
    std::memcpy(&v, buffer_.data() + at, sizeof(T));
    return v;
  }

  void Limit(int64_t size) const {
    if (size > max_) throw py::value_error("Arrow frame exceeds the " + std::to_string(max_) + "-byte limit");
  }

  /// Message.bodyLength (field 3) from the flatbuffer, with every read inside its bounds.
  int64_t BodyLength(size_t base, size_t size) const {
    const auto read = [&](auto type, int64_t offset) {
      using T = decltype(type);
      if (offset < 0 || static_cast<uint64_t>(offset) + sizeof(T) > size) throw py::value_error("Corrupt Arrow stream: unreadable metadata");
      return Load<T>(base + static_cast<size_t>(offset));
    };
    const int64_t root = read(uint32_t{}, 0);
    const int64_t vtable = root - read(int32_t{}, root);
    if (read(uint16_t{}, vtable) < 12) return 0;
    const int64_t field = read(uint16_t{}, vtable + 10);
    return field == 0 ? 0 : read(int64_t{}, root + field);
  }

  const int64_t max_;
  std::string buffer_;
  size_t position_ = 0;  // offset of the next IPC message within the frame being assembled
};

}  // namespace

PYBIND11_MODULE(_core, m) {
  if (arrow::py::import_pyarrow() != 0) throw py::error_already_set();
  m.doc() = "The MCP-over-Arrow wire format, in C++";
  m.attr("ARROW_VERSION") = arrow::GetBuildInfo().version_string;
  m.def("encode_control", &EncodeControl, py::arg("message"));
  m.def("encode_table", &EncodeTable, py::arg("envelope"), py::arg("table"), py::arg("where"), py::arg("key"), py::arg("compression"));
  m.def("decode", &Decode, py::arg("data"), py::arg("max_memory"));
  m.def("plan_table", [](py::handle rows) -> py::object { const auto t = PlanTable(rows); return t ? Wrap(t) : py::none(); }, py::arg("rows"),
        "A table holding these rows exactly, or None when they are not flat, uniform records.");
  m.def("rows_from_table", [](py::handle table, std::optional<int64_t> max_memory) { return RowsFromTable(*Unwrap(table), max_memory); },
        py::arg("table"), py::arg("max_memory") = py::none());
  m.def("read_ipc_file", &ReadIpcFile, py::arg("data"), py::arg("max_memory"), py::arg("full") = true,
        "An Arrow IPC file in any buffer, as a table that points into that buffer. Validated before it is returned.");
#ifndef _WIN32
  m.def("write_ipc_file_shared", &WriteIpcFileShared, py::arg("table"), py::arg("fd"), py::arg("alignment") = 64,
        "Sizes the shared memory behind fd and writes the table into it as an Arrow IPC file. Returns the length.");
  m.def("shm_open", &ShmOpen, py::arg("name"), py::arg("create"));
  m.def("shm_unlink", &ShmUnlink, py::arg("name"));
#endif
#ifdef __linux__
  m.def("memfd_create", &MemfdCreate, py::arg("name"));
  m.def("seal", &Seal, py::arg("fd"));
  m.def("seals", &Seals, py::arg("fd"));
#endif
  py::class_<FrameReader>(m, "FrameReader")
      .def(py::init<int64_t>(), py::arg("max_frame_bytes") = int64_t{64} * 1024 * 1024)
      .def("push", &FrameReader::Push, py::arg("chunk"),
           "Adds a chunk and returns every frame it completes. Raises ValueError if the stream is corrupt.")
      .def_property_readonly("pending_bytes", &FrameReader::pending_bytes);
}
