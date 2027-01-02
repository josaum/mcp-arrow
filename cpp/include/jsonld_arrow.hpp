// JSON text and JSON-LD 1.1 for Arrow data. Header only; needs Arrow C++, OpenSSL and simdjson.
//
//   FastJsonWriter     Appends JSON text to one string. Strings are escaped, and bytes that are not UTF-8
//                      become U+FFFD, so the output is valid JSON whatever a database returns.
//   WriteJsonValue     One cell of an Arrow array as a JSON value.
//   Rfc6570Template    A URI template ({var}, {+var}, {#var}), expanded from values and matched back to them.
//   The two layouts    A table whose schema metadata says how it reads as JSON-LD:
//
//     jsonld:layout            "framed_entities" (the default): one node per row, one property per column.
//                              "rdf_quads": one statement per row. See DecodeRdfQuads for the columns.
//     jsonld:subject_template  framed_entities. A template over column names, such as
//                              "https://example.org/customer/{id}". It gives each row its @id.
//     jsonld:context           framed_entities. The @context, as JSON text. Without one, columns become
//                              properties under kDefaultVocab: see ColumnContext.
//     jsonld:context_sha256    The SHA-256 of that context in canonical form (see CanonicalJson). When it
//                              is there, a context that does not match is refused.
//     jsonld:type              framed_entities. The @type of every row.
//
//   and on a field:
//
//     jsonld:iri_template      A template with one variable. The column holds what the variable stands
//                              for ("pet-nutrition"), and reads as a reference to the expanded IRI. In a
//                              list column, each item does.
//
// The metadata travels with the Arrow schema, in files and over every transport, so any consumer of the
// table can make the same nodes.
//
// A context can name other contexts by URL, and a JSON-LD processor fetches those. A table from somewhere
// else could use that to make whoever reads its JSON-LD send requests to an address of its choosing. So
// VerifyAndExtractContext refuses a context that refers to one this program was not told to accept.

#pragma once

#include <arrow/api.h>
#include <arrow/util/base64.h>
#include <arrow/util/decimal.h>
#include <arrow/util/float16.h>
#include <openssl/evp.h>

#include <algorithm>
#include <array>
#include <map>
#include <charconv>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "simdjson_private.hpp"

namespace mcp::jsonld_arrow {

namespace detail {

/// "00", "01", ... "ff", back to back: the two hex digits of byte b start at index 2 * b.
inline constexpr std::array<char, 512> kLowerHexPairs = [] {
  constexpr char digits[] = "0123456789abcdef";
  std::array<char, 512> table{};
  for (int byte = 0; byte < 256; ++byte) {
    table[byte * 2] = digits[byte >> 4];
    table[byte * 2 + 1] = digits[byte & 15];
  }
  return table;
}();

inline std::string HexLower(std::span<const uint8_t> bytes) {
  std::string hex(bytes.size() * 2, '\0');
  for (size_t i = 0; i < bytes.size(); ++i) {
    hex[i * 2] = kLowerHexPairs[bytes[i] * 2];
    hex[i * 2 + 1] = kLowerHexPairs[bytes[i] * 2 + 1];
  }
  return hex;
}

/// SHA-256 of `data`, as 64 lowercase hex digits.
inline std::string Sha256HexString(std::string_view data) {
  std::array<uint8_t, EVP_MAX_MD_SIZE> digest{};
  unsigned int length = 0;
  if (EVP_Digest(data.data(), data.size(), digest.data(), &length, EVP_sha256(), nullptr) != 1) return {};
  return HexLower(std::span<const uint8_t>(digest.data(), length));
}

/// How many bytes the UTF-8 sequence at s[i] takes, or 0 when there is no valid sequence there.
inline size_t Utf8SequenceLength(std::string_view s, size_t i) {
  const auto at = [&](size_t k) { return static_cast<unsigned char>(s[k]); };
  const auto continues = [&](size_t k, unsigned char low = 0x80, unsigned char high = 0xBF) {
    return k < s.size() && at(k) >= low && at(k) <= high;
  };
  const unsigned char lead = at(i);
  if (lead < 0x80) return 1;
  if (lead >= 0xC2 && lead <= 0xDF) return continues(i + 1) ? 2 : 0;
  if (lead == 0xE0) return continues(i + 1, 0xA0) && continues(i + 2) ? 3 : 0;
  if (lead == 0xED) return continues(i + 1, 0x80, 0x9F) && continues(i + 2) ? 3 : 0;  // no surrogates
  if (lead >= 0xE1 && lead <= 0xEF) return continues(i + 1) && continues(i + 2) ? 3 : 0;
  if (lead == 0xF0) return continues(i + 1, 0x90) && continues(i + 2) && continues(i + 3) ? 4 : 0;
  if (lead >= 0xF1 && lead <= 0xF3) return continues(i + 1) && continues(i + 2) && continues(i + 3) ? 4 : 0;
  if (lead == 0xF4) return continues(i + 1, 0x80, 0x8F) && continues(i + 2) && continues(i + 3) ? 4 : 0;
  return 0;
}

/// The largest integer a JSON number holds exactly in every reader (2^53 - 1).
inline constexpr int64_t kMaxSafeInteger = (int64_t{1} << 53) - 1;

}  // namespace detail

// ---------------------------------------------------------------------------------------- JSON text

class FastJsonWriter {
 public:
  explicit FastJsonWriter(size_t reserve = 256) { out_.reserve(reserve); }
  /// Goes on after `written`, in the same memory.
  explicit FastJsonWriter(std::string written) : out_(std::move(written)) {}

  void WriteRaw(std::string_view json) { out_.append(json); }
  void WriteByte(char c) { out_.push_back(c); }
  void WriteNull() { out_.append("null"); }
  void WriteBool(bool value) { out_.append(value ? "true" : "false"); }

  void WriteInt64(int64_t value) { WriteNumber(value); }
  void WriteUint64(uint64_t value) { WriteNumber(value); }

  /// The shortest text that reads back as the same double. JSON has no NaN or infinity: they become null. Beyond 2^53
  /// it has an exponent: with all its digits written out, many readers take it for an integer, and that may not fit 64 bits.
  void WriteDouble(double value) {
    if (!std::isfinite(value)) return WriteNull();
    if (std::abs(value) <= 9007199254740992.0) return WriteNumber(value);
    WriteNumber(value, std::chars_format::scientific);
  }

  /// `text` as a JSON string, quotes included.
  void WriteJsonString(std::string_view text) {
    out_.push_back('"');
    AppendEscaped(text);
    out_.push_back('"');
  }

  /// `"name":`
  void WriteKey(std::string_view name) {
    WriteJsonString(name);
    out_.push_back(':');
  }

  /// The inside of a JSON string: `text` escaped, without the quotes.
  void AppendEscaped(std::string_view text) {
    size_t i = 0;
    while (i < text.size()) {
      size_t plain = i;  // copy runs of ordinary ASCII in one go
      while (plain < text.size()) {
        const auto c = static_cast<unsigned char>(text[plain]);
        if (c < 0x20 || c >= 0x80 || c == '"' || c == '\\') break;
        ++plain;
      }
      out_.append(text, i, plain - i);
      i = plain;
      if (i == text.size()) break;
      const auto c = static_cast<unsigned char>(text[i]);
      if (c >= 0x80) {
        const size_t length = detail::Utf8SequenceLength(text, i);
        if (length == 0) {
          out_.append("\xEF\xBF\xBD");  // U+FFFD
          ++i;
        } else {
          out_.append(text, i, length);
          i += length;
        }
        continue;
      }
      switch (c) {
        case '"': out_.append("\\\""); break;
        case '\\': out_.append("\\\\"); break;
        case '\b': out_.append("\\b"); break;
        case '\f': out_.append("\\f"); break;
        case '\n': out_.append("\\n"); break;
        case '\r': out_.append("\\r"); break;
        case '\t': out_.append("\\t"); break;
        default:
          out_.append("\\u00");
          out_.push_back(detail::kLowerHexPairs[c * 2]);
          out_.push_back(detail::kLowerHexPairs[c * 2 + 1]);
      }
      ++i;
    }
  }

  [[nodiscard]] size_t size() const noexcept { return out_.size(); }
  void Reserve(size_t size) { out_.reserve(size); }
  /// Takes back everything written after the first `size` bytes.
  void Truncate(size_t size) { out_.resize(std::min(size, out_.size())); }
  [[nodiscard]] std::string Finish() { return std::move(out_); }

 private:
  template <typename T, typename... Format>
  void WriteNumber(T value, Format... format) {
    char buffer[32];
    const auto end = std::to_chars(buffer, buffer + sizeof(buffer), value, format...).ptr;
    out_.append(buffer, end);
  }

  std::string out_;
};

// ---------------------------------------------------------------------------------------- Arrow cells

struct JsonValueOptions {
  /// Longer strings are cut here and end in "...". The cut never splits a character.
  size_t max_string_bytes = std::numeric_limits<size_t>::max();
  /// Longer lists are written as the string "[N items]".
  int64_t max_list_items = std::numeric_limits<int64_t>::max();
  /// Values nested deeper than this are written as the string "...". Without a limit of one's own that never
  /// happens: Arrow reads nothing, from a file or a stream, that is nested deeper than 64.
  int max_depth = 128;
  /// Write the names of struct fields and the keys of maps so that none can be read as a JSON-LD keyword:
  /// see LooksLikeKeyword. For values that become part of a JSON-LD document.
  bool escape_keywords = false;
  /// The most the writer may hold, counting what it held before. A value that goes past it is a CapacityError,
  /// raised while the value is written and not after: how much a cell takes in Arrow says little about how
  /// much it takes as JSON. A list of a billion nulls takes nothing at all.
  size_t max_bytes = std::numeric_limits<size_t>::max();
  /// Where to count the NaNs and infinities that were written as null, for whoever has to say so.
  int64_t* not_finite = nullptr;
  /// Write them as the strings "NaN", "Infinity" and "-Infinity" and not as null: for a person, to whom null says
  /// that there is no value.
  bool name_not_finite = false;
};

/// True for a name that a JSON-LD document must not use for data: "@" and what follows, after any number
/// of "_". JSON-LD reads a key that starts with "@" as one of its own words wherever the key is - @context
/// makes every reader fetch what it names, @id and @type say what a node is - so such a name is written
/// with "_" in front. Names that already look like that get one more "_" too, and so no two names become one.
inline bool LooksLikeKeyword(std::string_view name) {
  const size_t at = name.find_first_not_of('_');
  return at != std::string_view::npos && name[at] == '@';
}

/// Names for fields that are safe as the keys of one JSON object: a repeated name gets a number ("id",
/// "id_2"), as SQL joins often select the same name twice. No field gets a name that another one has.
inline std::vector<std::string> UniqueFieldNames(const arrow::FieldVector& fields) {
  std::unordered_set<std::string> taken;
  for (const auto& field : fields) taken.insert(field->name());
  std::unordered_map<std::string, int> uses;
  std::vector<std::string> names;
  names.reserve(fields.size());
  for (const auto& field : fields) {
    std::string name = field->name();
    if (int& n = uses[name]; ++n > 1) {
      while (!taken.insert(name = field->name() + "_" + std::to_string(n)).second) ++n;
    }
    names.push_back(std::move(name));
  }
  return names;
}

namespace detail {

/// True while the text is within `budget` and stays there with `next` more bytes.
inline bool HasRoom(const FastJsonWriter& w, size_t budget, size_t next) { return w.size() <= budget && next <= budget - w.size(); }

inline arrow::Status NoRoom(size_t budget) { return arrow::Status::CapacityError("This takes more than ", budget, " bytes as JSON"); }

inline bool IsText(const arrow::DataType& type) {
  if (type.id() == arrow::Type::DICTIONARY) return IsText(*static_cast<const arrow::DictionaryType&>(type).value_type());
  return type.id() == arrow::Type::STRING || type.id() == arrow::Type::LARGE_STRING || type.id() == arrow::Type::STRING_VIEW;
}

/// The text of a cell of a text column (IsText), without a copy. The cell must not be null.
inline std::string_view TextView(const arrow::Array& array, int64_t i) {
  switch (array.type_id()) {
    case arrow::Type::STRING: return static_cast<const arrow::StringArray&>(array).GetView(i);
    case arrow::Type::LARGE_STRING: return static_cast<const arrow::LargeStringArray&>(array).GetView(i);
    case arrow::Type::STRING_VIEW: return static_cast<const arrow::StringViewArray&>(array).GetView(i);
    case arrow::Type::DICTIONARY: {
      const auto& encoded = static_cast<const arrow::DictionaryArray&>(array);
      return TextView(*encoded.dictionary(), encoded.GetValueIndex(i));
    }
    default: return {};
  }
}

/// The extension types that JSON has a better form for than for what they are stored as.
enum class OwnForm {
  kNone,
  kUuid,
  kBool8
};

inline OwnForm OwnFormOf(const arrow::DataType& type) {
  if (type.id() != arrow::Type::EXTENSION) return OwnForm::kNone;
  const auto& extension = static_cast<const arrow::ExtensionType&>(type);
  const std::string name = extension.extension_name();
  if (name == "arrow.uuid" && extension.storage_type()->id() == arrow::Type::FIXED_SIZE_BINARY && extension.storage_type()->byte_width() == 16) return OwnForm::kUuid;
  if (name == "arrow.bool8" && extension.storage_type()->id() == arrow::Type::INT8) return OwnForm::kBool8;
  return OwnForm::kNone;
}

/// Where in the values of a run-end encoded array row `i` is.
inline int64_t RunOf(const arrow::RunEndEncodedArray& runs, int64_t i) {
  const arrow::Array& ends = *runs.run_ends();
  const auto find = [&](const auto* first) -> int64_t { return std::upper_bound(first, first + ends.length(), runs.offset() + i) - first; };
  switch (ends.type_id()) {
    case arrow::Type::INT16: return find(static_cast<const arrow::Int16Array&>(ends).raw_values());
    case arrow::Type::INT32: return find(static_cast<const arrow::Int32Array&>(ends).raw_values());
    default: return find(static_cast<const arrow::Int64Array&>(ends).raw_values());
  }
}

/// The cell that holds a cell's value. Dictionary indices, run ends, unions and extension types only say
/// where to look, and there may be several of them on the way.
struct Cell {
  const arrow::Array* array = nullptr;  // null when the value is
  int64_t row = 0;
  std::shared_ptr<const arrow::Array> owner = nullptr;  // keeps the child of a union, which nothing else has to
};

inline Cell Resolve(const arrow::Array& start, int64_t row) {
  using arrow::Type;
  Cell cell{&start, row};
  while (cell.array->IsValid(cell.row)) {
    switch (cell.array->type_id()) {
      case Type::NA: return {};
      case Type::DICTIONARY: {
        const auto& encoded = static_cast<const arrow::DictionaryArray&>(*cell.array);
        cell.row = encoded.GetValueIndex(cell.row);
        cell.array = encoded.dictionary().get();
        break;
      }
      case Type::RUN_END_ENCODED: {
        const auto& runs = static_cast<const arrow::RunEndEncodedArray&>(*cell.array);
        cell.row = RunOf(runs, cell.row);
        cell.array = runs.values().get();
        break;
      }
      case Type::SPARSE_UNION:
      case Type::DENSE_UNION: {
        const auto& choice = static_cast<const arrow::UnionArray&>(*cell.array);
        auto member = choice.field(choice.child_id(cell.row));
        if (choice.type_id() == Type::DENSE_UNION) cell.row = static_cast<const arrow::DenseUnionArray&>(choice).value_offset(cell.row);
        cell.array = member.get();
        cell.owner = std::move(member);
        break;
      }
      case Type::EXTENSION:
        if (OwnFormOf(*cell.array->type()) != OwnForm::kNone) return cell;
        cell.array = static_cast<const arrow::ExtensionArray&>(*cell.array).storage().get();
        break;
      default: return cell;
    }
  }
  return {};
}

/// The items of a list of any kind, or null when the array holds no lists.
inline std::shared_ptr<arrow::Array> ListItems(const arrow::Array& array, int64_t i) {
  switch (array.type_id()) {
    case arrow::Type::LIST: return static_cast<const arrow::ListArray&>(array).value_slice(i);
    case arrow::Type::LARGE_LIST: return static_cast<const arrow::LargeListArray&>(array).value_slice(i);
    case arrow::Type::FIXED_SIZE_LIST: return static_cast<const arrow::FixedSizeListArray&>(array).value_slice(i);
    case arrow::Type::LIST_VIEW: return static_cast<const arrow::ListViewArray&>(array).value_slice(i);
    case arrow::Type::LARGE_LIST_VIEW: return static_cast<const arrow::LargeListViewArray&>(array).value_slice(i);
    default: return nullptr;
  }
}

/// `"name":` for a struct field or a map key.
inline void WriteMemberName(std::string_view name, FastJsonWriter& w, const JsonValueOptions& options) {
  if (options.escape_keywords && LooksLikeKeyword(name)) {
    w.WriteRaw("\"_");
    w.AppendEscaped(name);
    w.WriteRaw("\":");
  } else {
    w.WriteKey(name);
  }
}

/// The start of a text, at most `bytes` long and without a part of a character at its end.
inline std::string_view StartOf(std::string_view text, size_t bytes) {
  if (text.size() <= bytes) return text;
  while (bytes > 0 && (static_cast<unsigned char>(text[bytes]) & 0xC0) == 0x80) --bytes;
  return text.substr(0, bytes);
}

inline arrow::Status WriteText(std::string_view text, FastJsonWriter& w, const JsonValueOptions& options) {
  if (!HasRoom(w, options.max_bytes, std::min(text.size(), options.max_string_bytes))) return NoRoom(options.max_bytes);
  if (text.size() <= options.max_string_bytes) {
    w.WriteJsonString(text);
    return arrow::Status::OK();
  }
  w.WriteByte('"');
  w.AppendEscaped(StartOf(text, options.max_string_bytes));
  w.WriteRaw("...\"");
  return arrow::Status::OK();
}

/// Bytes as base64: four characters for every three. No more of them are encoded than will be written.
inline arrow::Status WriteBytes(std::string_view bytes, FastJsonWriter& w, const JsonValueOptions& options) {
  const size_t wanted = std::min(options.max_string_bytes, options.max_bytes) / 4 * 3 + 6;
  return WriteText(arrow::util::base64_encode(bytes.substr(0, wanted)), w, options);
}

template <typename ArrayType>
void WriteInteger(const arrow::Array& array, int64_t i, FastJsonWriter& w) {
  const auto value = static_cast<const ArrayType&>(array).Value(i);
  using Value = decltype(value);
  if constexpr (std::is_signed_v<Value>) {
    const auto wide = static_cast<int64_t>(value);
    if (wide > kMaxSafeInteger || wide < -kMaxSafeInteger) return w.WriteJsonString(std::to_string(wide));
    w.WriteInt64(wide);
  } else {
    const auto wide = static_cast<uint64_t>(value);
    if (wide > static_cast<uint64_t>(kMaxSafeInteger)) return w.WriteJsonString(std::to_string(wide));
    w.WriteUint64(wide);
  }
}

/// The value of a cell of a floating-point column. The cell must not be null.
inline double DoubleOf(const arrow::Array& array, int64_t i) {
  switch (array.type_id()) {
    case arrow::Type::HALF_FLOAT: return arrow::util::Float16::FromBits(static_cast<const arrow::HalfFloatArray&>(array).Value(i)).ToDouble();
    case arrow::Type::FLOAT: return static_cast<const arrow::FloatArray&>(array).Value(i);
    default: return static_cast<const arrow::DoubleArray&>(array).Value(i);
  }
}

/// The digits of a decimal without an exponent ("0.0000001", "1200"), given those of its unscaled value.
/// `scale` is within kPlainScale of zero.
inline constexpr int32_t kPlainScale = 100;
inline std::string PlainDecimal(std::string digits, int32_t scale) {
  const size_t sign = digits.starts_with('-') ? 1 : 0;
  if (scale <= 0) return digits.size() == sign + 1 && digits[sign] == '0' ? digits : digits.append(static_cast<size_t>(-scale), '0');
  const size_t fraction = static_cast<size_t>(scale);
  if (digits.size() - sign <= fraction) digits.insert(sign, fraction + 1 - (digits.size() - sign), '0');
  return digits.insert(digits.size() - fraction, 1, '.');
}

template <typename Decimal>
std::string DecimalText(const arrow::Array& array, int64_t i) {
  const auto& decimals = static_cast<const arrow::FixedSizeBinaryArray&>(array);
  const Decimal value(decimals.GetValue(i));
  const int32_t scale = static_cast<const arrow::DecimalType&>(*array.type()).scale();
  // A scale is any number: written out, one of a billion would be a billion zeros.
  return scale >= -kPlainScale && scale <= kPlainScale ? PlainDecimal(value.ToIntegerString(), scale) : value.ToString(scale);
}

/// A length of time as ISO 8601 writes it, in seconds: "PT86400S", "-PT0.001500S". The number alone would
/// leave out its unit.
inline std::string DurationText(int64_t value, arrow::TimeUnit::type unit) {
  const int digits = unit == arrow::TimeUnit::SECOND ? 0 : (unit == arrow::TimeUnit::MILLI ? 3 : (unit == arrow::TimeUnit::MICRO ? 6 : 9));
  std::string text = PlainDecimal(std::to_string(value), digits);
  text.insert(text.starts_with('-') ? 1 : 0, "PT");
  return text + "S";
}

/// 16 bytes as "6ba7b810-9dad-11d1-80b4-00c04fd430c8".
inline std::string UuidText(std::string_view bytes) {
  std::string text = HexLower(std::span<const uint8_t>(reinterpret_cast<const uint8_t*>(bytes.data()), bytes.size()));
  for (const size_t at : {20, 16, 12, 8}) text.insert(at, 1, '-');
  return text;
}

/// The text of a date or a timestamp beyond the year 32767, for which Arrow has none, in the form it gives the others. The
/// calendar repeats itself every 400 years. So this lets Arrow write the same day of a year close to 1970, and puts the
/// right year in front.
inline arrow::Result<std::string> FarDateText(const arrow::Scalar& scalar) {
  int64_t value = 0, cycle = 146'097;  // the days of 400 years
  if (scalar.type->id() == arrow::Type::DATE32) {
    value = static_cast<const arrow::Date32Scalar&>(scalar).value;
  } else if (scalar.type->id() == arrow::Type::DATE64) {
    value = static_cast<const arrow::Date64Scalar&>(scalar).value;
    cycle *= 86'400'000;
  } else {
    value = static_cast<const arrow::TimestampScalar&>(scalar).value;
    cycle *= 86'400;
    for (int unit = static_cast<const arrow::TimestampType&>(*scalar.type).unit(); unit > arrow::TimeUnit::SECOND; --unit) cycle *= 1000;
  }
  int64_t cycles = value / cycle, rest = value % cycle;
  if (rest < 0) {
    rest += cycle;
    --cycles;
  }
  ARROW_ASSIGN_OR_RAISE(const auto near, arrow::MakeScalar(scalar.type, rest));
  const std::string text = near->ToString();
  int64_t year = 0;
  std::from_chars(text.data(), text.data() + 4, year);  // from 1970 to 2369
  return std::to_string(year + 400 * cycles) + text.substr(4);
}

inline bool HasRepeatedName(const arrow::StructType& type) {
  return std::any_of(type.fields().begin(), type.fields().end(), [&](const auto& field) { return type.GetFieldIndex(field->name()) < 0; });
}

inline bool HasRepeatedKey(const arrow::Array& keys) {
  std::unordered_set<std::string_view> seen;
  for (int64_t k = 0; k < keys.length(); ++k) {
    if (!seen.insert(TextView(keys, k)).second) return true;
  }
  return false;
}

}  // namespace detail

/// Row `i` of `array` as one JSON value.
///
/// Numbers, booleans and text stay what they are. Integers beyond 2^53 become strings, as do decimals,
/// dates and times, so no reader loses digits. Bytes become base64, UUIDs their usual text. Lists, structs
/// and maps keep their shape. Dictionaries, runs and unions are written as the value they stand for.
inline arrow::Status WriteJsonValue(const arrow::Array& array, int64_t i, FastJsonWriter& w, const JsonValueOptions& options = {}, int depth = 0) {
  using arrow::Type;
  if (!detail::HasRoom(w, options.max_bytes, 0)) return detail::NoRoom(options.max_bytes);
  const detail::Cell cell = detail::Resolve(array, i);
  if (cell.array == nullptr) {
    w.WriteNull();
    return arrow::Status::OK();
  }
  if (depth > options.max_depth) {
    w.WriteRaw("\"...\"");
    return arrow::Status::OK();
  }
  const arrow::Array& value = *cell.array;
  const int64_t at = cell.row;
  if (const auto items = detail::ListItems(value, at)) {
    if (items->length() > options.max_list_items) {
      w.WriteJsonString("[" + std::to_string(items->length()) + " items]");
      return arrow::Status::OK();
    }
    w.WriteByte('[');
    for (int64_t k = 0; k < items->length(); ++k) {
      if (k > 0) w.WriteByte(',');
      ARROW_RETURN_NOT_OK(WriteJsonValue(*items, k, w, options, depth + 1));
    }
    w.WriteByte(']');
    return arrow::Status::OK();
  }
  switch (value.type_id()) {
    case Type::BOOL: w.WriteBool(static_cast<const arrow::BooleanArray&>(value).Value(at)); break;
    case Type::INT8: detail::WriteInteger<arrow::Int8Array>(value, at, w); break;
    case Type::INT16: detail::WriteInteger<arrow::Int16Array>(value, at, w); break;
    case Type::INT32: detail::WriteInteger<arrow::Int32Array>(value, at, w); break;
    case Type::INT64: detail::WriteInteger<arrow::Int64Array>(value, at, w); break;
    case Type::UINT8: detail::WriteInteger<arrow::UInt8Array>(value, at, w); break;
    case Type::UINT16: detail::WriteInteger<arrow::UInt16Array>(value, at, w); break;
    case Type::UINT32: detail::WriteInteger<arrow::UInt32Array>(value, at, w); break;
    case Type::UINT64: detail::WriteInteger<arrow::UInt64Array>(value, at, w); break;
    case Type::HALF_FLOAT:
    case Type::FLOAT:
    case Type::DOUBLE: {
      const double number = detail::DoubleOf(value, at);
      if (options.not_finite != nullptr && !std::isfinite(number)) ++*options.not_finite;
      if (options.name_not_finite && !std::isfinite(number)) {
        w.WriteJsonString(std::isnan(number) ? "NaN" : number > 0 ? "Infinity"
                                                                  : "-Infinity");
      } else {
        w.WriteDouble(number);
      }
      break;
    }
    case Type::DECIMAL32: w.WriteJsonString(detail::DecimalText<arrow::Decimal32>(value, at)); break;
    case Type::DECIMAL64: w.WriteJsonString(detail::DecimalText<arrow::Decimal64>(value, at)); break;
    case Type::DECIMAL128: w.WriteJsonString(detail::DecimalText<arrow::Decimal128>(value, at)); break;
    case Type::DECIMAL256: w.WriteJsonString(detail::DecimalText<arrow::Decimal256>(value, at)); break;
    case Type::DURATION:
      w.WriteJsonString(detail::DurationText(static_cast<const arrow::DurationArray&>(value).Value(at), static_cast<const arrow::DurationType&>(*value.type()).unit()));
      break;
    case Type::STRING:
    case Type::LARGE_STRING:
    case Type::STRING_VIEW: return detail::WriteText(detail::TextView(value, at), w, options);
    case Type::BINARY: return detail::WriteBytes(static_cast<const arrow::BinaryArray&>(value).GetView(at), w, options);
    case Type::LARGE_BINARY: return detail::WriteBytes(static_cast<const arrow::LargeBinaryArray&>(value).GetView(at), w, options);
    case Type::BINARY_VIEW: return detail::WriteBytes(static_cast<const arrow::BinaryViewArray&>(value).GetView(at), w, options);
    case Type::FIXED_SIZE_BINARY: return detail::WriteBytes(static_cast<const arrow::FixedSizeBinaryArray&>(value).GetView(at), w, options);
    case Type::MAP: {
      // An object when the keys are text and each is there once; otherwise a list of {"key", "value"} pairs.
      const auto entries = std::static_pointer_cast<arrow::StructArray>(static_cast<const arrow::MapArray&>(value).value_slice(at));
      const auto keys = entries->field(0), values = entries->field(1);
      if (entries->length() > options.max_list_items) {
        w.WriteJsonString("{" + std::to_string(entries->length()) + " entries}");
        break;
      }
      if (!detail::HasRoom(w, options.max_bytes, static_cast<size_t>(entries->length()))) return detail::NoRoom(options.max_bytes);
      const bool object = detail::IsText(*keys->type()) && keys->ComputeLogicalNullCount() == 0 && !detail::HasRepeatedKey(*keys);
      w.WriteByte(object ? '{' : '[');
      for (int64_t k = 0; k < entries->length(); ++k) {
        if (k > 0) w.WriteByte(',');
        if (object) {
          const std::string_view key = detail::TextView(*keys, k);
          if (!detail::HasRoom(w, options.max_bytes, key.size())) return detail::NoRoom(options.max_bytes);
          detail::WriteMemberName(key, w, options);
          ARROW_RETURN_NOT_OK(WriteJsonValue(*values, k, w, options, depth + 1));
        } else {
          w.WriteRaw("{\"key\":");
          ARROW_RETURN_NOT_OK(WriteJsonValue(*keys, k, w, options, depth + 1));
          w.WriteRaw(",\"value\":");
          ARROW_RETURN_NOT_OK(WriteJsonValue(*values, k, w, options, depth + 1));
          w.WriteByte('}');
        }
      }
      w.WriteByte(object ? '}' : ']');
      break;
    }
    case Type::STRUCT: {
      const auto& record = static_cast<const arrow::StructArray&>(value);
      const auto& type = *record.struct_type();
      const std::vector<std::string> renamed = detail::HasRepeatedName(type) ? UniqueFieldNames(type.fields()) : std::vector<std::string>();
      w.WriteByte('{');
      for (int f = 0; f < record.num_fields(); ++f) {
        if (f > 0) w.WriteByte(',');
        detail::WriteMemberName(renamed.empty() ? type.field(f)->name() : renamed[static_cast<size_t>(f)], w, options);
        ARROW_RETURN_NOT_OK(WriteJsonValue(*record.field(f), at, w, options, depth + 1));
      }
      w.WriteByte('}');
      break;
    }
    case Type::EXTENSION: {
      const arrow::Array& storage = *static_cast<const arrow::ExtensionArray&>(value).storage();
      if (detail::OwnFormOf(*value.type()) == detail::OwnForm::kUuid) {
        w.WriteJsonString(detail::UuidText(static_cast<const arrow::FixedSizeBinaryArray&>(storage).GetView(at)));
      } else {
        w.WriteBool(static_cast<const arrow::Int8Array&>(storage).Value(at) != 0);
      }
      break;
    }
    default: {
      // Dates, times, timestamps and intervals: Arrow's own text for the value, which keeps every digit.
      ARROW_ASSIGN_OR_RAISE(auto scalar, value.GetScalar(at));
      std::string text = scalar->ToString();  // "<value out of range: ...>" for a year that is too far away
      const bool timestamp = value.type_id() == Type::TIMESTAMP;
      if (text.starts_with('<') && (timestamp || arrow::is_date(value.type_id()))) ARROW_ASSIGN_OR_RAISE(text, detail::FarDateText(*scalar));
      if (timestamp) {
        if (const auto space = text.find(' '); space != std::string::npos) text[space] = 'T';  // ISO 8601
      }
      return detail::WriteText(text, w, options);
    }
  }
  return arrow::Status::OK();
}

/// Row `row` of `batch` as a JSON object. `names` comes from UniqueFieldNames.
inline arrow::Status WriteJsonRow(const arrow::RecordBatch& batch, int64_t row, const std::vector<std::string>& names, FastJsonWriter& w,
                                  const JsonValueOptions& options = {}) {
  w.WriteByte('{');
  for (int c = 0; c < batch.num_columns(); ++c) {
    if (c > 0) w.WriteByte(',');
    w.WriteKey(names[static_cast<size_t>(c)]);
    ARROW_RETURN_NOT_OK(WriteJsonValue(*batch.column(c), row, w, options));
  }
  w.WriteByte('}');
  return detail::HasRoom(w, options.max_bytes, 0) ? arrow::Status::OK() : detail::NoRoom(options.max_bytes);
}

// ---------------------------------------------------------------------------------------- JSON-LD

inline constexpr std::string_view kMetaLayout = "jsonld:layout";
inline constexpr std::string_view kLayoutFramedEntities = "framed_entities";
inline constexpr std::string_view kLayoutRdfQuads = "rdf_quads";
inline constexpr std::string_view kMetaSubjectTemplate = "jsonld:subject_template";
inline constexpr std::string_view kMetaContext = "jsonld:context";
inline constexpr std::string_view kMetaContextSha256 = "jsonld:context_sha256";
inline constexpr std::string_view kMetaType = "jsonld:type";
inline constexpr std::string_view kMetaIriTemplate = "jsonld:iri_template";
/// Where column names become properties when a table names no context of its own.
inline constexpr std::string_view kDefaultVocab = "urn:mcp:arrow:column:";
inline constexpr std::string_view kRdfType = "http://www.w3.org/1999/02/22-rdf-syntax-ns#type";
inline constexpr std::string_view kXsd = "http://www.w3.org/2001/XMLSchema#";
inline constexpr std::string_view kXsdString = "http://www.w3.org/2001/XMLSchema#string";

namespace detail {

inline constexpr uint8_t kUnreserved = 1, kReserved = 2;

/// RFC 3986 character classes, by byte.
inline constexpr std::array<uint8_t, 256> kUriClass = [] {
  std::array<uint8_t, 256> table{};
  for (int c = 'a'; c <= 'z'; ++c) table[c] = kUnreserved;
  for (int c = 'A'; c <= 'Z'; ++c) table[c] = kUnreserved;
  for (int c = '0'; c <= '9'; ++c) table[c] = kUnreserved;
  for (const char c : std::string_view("-._~")) table[static_cast<unsigned char>(c)] = kUnreserved;
  for (const char c : std::string_view(":/?#[]@!$&'()*+,;=")) table[static_cast<unsigned char>(c)] = kReserved;
  return table;
}();

/// The value of a hex digit, by byte. -1 for everything else.
inline constexpr std::array<int8_t, 256> kHexValue = [] {
  std::array<int8_t, 256> table{};
  for (auto& value : table) value = -1;
  for (int c = '0'; c <= '9'; ++c) table[c] = static_cast<int8_t>(c - '0');
  for (int c = 'a'; c <= 'f'; ++c) table[c] = static_cast<int8_t>(c - 'a' + 10);
  for (int c = 'A'; c <= 'F'; ++c) table[c] = static_cast<int8_t>(c - 'A' + 10);
  return table;
}();

inline constexpr char kUpperHex[] = "0123456789ABCDEF";

inline bool IsValidUtf8(std::string_view text) {
  for (size_t i = 0; i < text.size();) {
    const size_t length = Utf8SequenceLength(text, i);
    if (length == 0) return false;
    i += length;
  }
  return true;
}

/// How many bytes the white space at text[i] takes if it is beyond ASCII, such as a no-break or an ideographic space. 0 for
/// anything else. An IRI may have most of these (RFC 3987), but JSON-LD readers (jsonld.js, pyld) take one with any white
/// space for no IRI, and leave out what it names.
inline size_t WideSpaceLength(std::string_view text, size_t i) {
  const std::string_view two = text.substr(i, 2), three = text.substr(i, 3);
  if (two == "\xC2\x85" || two == "\xC2\xA0") return 2;  // U+0085, U+00A0
  for (const std::string_view space : {"\xE1\x9A\x80", "\xE2\x80\xA8", "\xE2\x80\xA9", "\xE2\x80\xAF", "\xE2\x81\x9F", "\xE3\x80\x80", "\xEF\xBB\xBF"}) {
    if (three == space) return 3;  // U+1680, U+2028, U+2029, U+202F, U+205F, U+3000, U+FEFF
  }
  return three >= "\xE2\x80\x80" && three <= "\xE2\x80\x8A" ? 3 : 0;  // U+2000 to U+200A
}

/// No white space, no control character, and none of <>"{}|\^`: what an IRI in N-Quads cannot hold.
inline bool HasOnlyIriCharacters(std::string_view text) {
  for (size_t i = 0; i < text.size(); ++i) {
    const char c = text[i];
    if (static_cast<unsigned char>(c) <= 0x20 || c == 0x7F || WideSpaceLength(text, i) > 0) return false;
    if (std::string_view("<>\"{}|\\^`").find(c) != std::string_view::npos) return false;
  }
  return true;
}

inline bool IsLetter(char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'); }
inline bool IsDigit(char c) { return c >= '0' && c <= '9'; }

inline bool IsAbsoluteIri(std::string_view text) {
  const size_t colon = text.find(':');
  return colon != std::string_view::npos && colon > 0 && IsLetter(text[0]) &&
         std::all_of(text.begin(), text.begin() + static_cast<ptrdiff_t>(colon), [](char c) { return IsLetter(c) || IsDigit(c) || c == '+' || c == '-' || c == '.'; }) &&
         HasOnlyIriCharacters(text);
}

inline bool IsBlankNodeLabel(std::string_view text) { return text.size() > 2 && text.starts_with("_:") && HasOnlyIriCharacters(text); }

/// Whether this can name a node. JSON-LD readers drop a node, and a reference to one, that has any other @id.
inline bool IsNodeName(std::string_view text) { return IsAbsoluteIri(text) || IsBlankNodeLabel(text); }

/// Whether this has the form of a language tag, as "en" and "en-US" do: letters, and then parts of letters and digits, of up
/// to 8 characters each.
inline bool IsLanguageTag(std::string_view text) {
  for (bool first = true;; first = false) {
    const std::string_view part = text.substr(0, text.find('-'));
    if (part.empty() || part.size() > 8 || !std::all_of(part.begin(), part.end(), [&](char c) { return IsLetter(c) || (!first && IsDigit(c)); })) return false;
    if (part.size() == text.size()) return true;
    text.remove_prefix(part.size() + 1);
  }
}

inline std::optional<std::string> FindMetadata(const std::shared_ptr<const arrow::KeyValueMetadata>& metadata, std::string_view key) {
  if (!metadata) return std::nullopt;
  const int index = metadata->FindKey(std::string(key));
  return index < 0 ? std::nullopt : std::optional<std::string>(metadata->value(index));
}

/// True for a column whose cells have a text to put in an IRI. Lists, structs, maps and unions have none.
inline bool HasIriText(const arrow::DataType& type) {
  using arrow::Type;
  switch (type.id()) {
    case Type::DICTIONARY: return HasIriText(*static_cast<const arrow::DictionaryType&>(type).value_type());
    case Type::RUN_END_ENCODED: return HasIriText(*static_cast<const arrow::RunEndEncodedType&>(type).value_type());
    case Type::EXTENSION: return HasIriText(*static_cast<const arrow::ExtensionType&>(type).storage_type());
    default: return !arrow::is_nested(type.id());
  }
}

/// The type of a list's items, whatever kind of list it is, or null for a type that is no list.
inline std::shared_ptr<arrow::DataType> ListItemType(const arrow::DataType& type) {
  switch (type.id()) {
    case arrow::Type::LIST:
    case arrow::Type::LARGE_LIST:
    case arrow::Type::FIXED_SIZE_LIST:
    case arrow::Type::LIST_VIEW:
    case arrow::Type::LARGE_LIST_VIEW: return static_cast<const arrow::BaseListType&>(type).value_type();
    default: return nullptr;
  }
}

/// What a cell contributes to an IRI: text as it is, and everything else as JSON writes it, without the
/// quotes. Nothing when the cell has no value, or one that JSON has no text for (NaN, infinity).
/// `scratch` holds the text when it is not a view of the column.
inline arrow::Result<std::optional<std::string_view>> CellText(const arrow::Array& column, int64_t row, std::string& scratch) {
  const Cell cell = Resolve(column, row);
  if (cell.array == nullptr) return std::nullopt;
  if (IsText(*cell.array->type())) return TextView(*cell.array, cell.row);  // of a buffer, which the column keeps
  FastJsonWriter w(32);
  ARROW_RETURN_NOT_OK(WriteJsonValue(*cell.array, cell.row, w));
  scratch = w.Finish();
  std::string_view text = scratch;
  if (text == "null") return std::nullopt;
  // Numbers, dates, UUIDs, base64: none of these has a character that JSON escapes.
  if (text.size() >= 2 && text.front() == '"' && text.back() == '"') text = text.substr(1, text.size() - 2);
  return text;
}

}  // namespace detail

/// Memory for strings that have to outlive the call that made them. Nothing is freed before the arena is.
class BumpArena {
 public:
  explicit BumpArena(size_t chunk_bytes = 4096) : chunk_bytes_(chunk_bytes) {}
  BumpArena(const BumpArena&) = delete;
  BumpArena& operator=(const BumpArena&) = delete;

  /// `size` bytes to write to, which stay where they are.
  char* Allocate(size_t size) {
    if (size > left_) {
      left_ = std::max(size, chunk_bytes_);
      chunks_.push_back(std::make_unique_for_overwrite<char[]>(left_));
      next_ = chunks_.back().get();
    }
    char* out = next_;
    next_ += size;
    left_ -= size;
    return out;
  }

 private:
  size_t chunk_bytes_;
  std::vector<std::unique_ptr<char[]>> chunks_;
  char* next_ = nullptr;
  size_t left_ = 0;
};

/// An RFC 6570 URI template, levels 1 and 2: {var}, {+var} and {#var}, each with one or more
/// comma-separated names. That is what naming things needs; the other operators are refused.
///
/// A name is letters, digits, "_" and single dots between them. Any other character is percent-encoded:
/// {first%20name} stands for the value of "first name", which is also how variables() gives it.
///
/// A template works both ways. Expanding turns values into an IRI. Extracting turns an IRI back into
/// the values, so that a column can hold "pet-nutrition" in place of the whole address.
class Rfc6570Template {
 public:
  /// Expressions and the texts between them. Templates come from the metadata of files.
  static constexpr size_t kMaxParts = 1000;

  static arrow::Result<Rfc6570Template> Parse(std::string_view text) {
    if (text.empty()) return arrow::Status::Invalid("URI template: it is empty");
    Rfc6570Template parsed;
    std::unordered_map<std::string, uint32_t> known;
    size_t i = 0;
    while (i < text.size()) {
      const size_t open = text.find('{', i);
      if (const auto literal = text.substr(i, open == std::string_view::npos ? open : open - i); !literal.empty()) {
        if (literal.find('}') != std::string_view::npos) return arrow::Status::Invalid("URI template: '}' without '{'");
        // What stands between expressions is copied into every IRI, so it has to be fit for one (RFC 6570, section 2.1).
        for (size_t at = 0; at < literal.size(); ++at) {
          const auto c = static_cast<unsigned char>(literal[at]);
          const bool escape = c == '%' && at + 2 < literal.size() && detail::kHexValue[static_cast<unsigned char>(literal[at + 1])] >= 0 &&
                              detail::kHexValue[static_cast<unsigned char>(literal[at + 2])] >= 0;
          if (c <= 0x20 || c == 0x7F || c == '"' || c == '\'' || c == '<' || c == '>' || c == '\\' || c == '^' || c == '`' || c == '|' || (c == '%' && !escape)) {
            return arrow::Status::Invalid("URI template: the text outside its {expressions} cannot contain ", c <= 0x20 || c == 0x7F ? "spaces or control characters" : "that character",
                                          " (at position ", i + at, "); percent-encode it");
          }
        }
        // Characters beyond ASCII are written the way a value's are (section 3.1): one letter, one spelling.
        std::string encoded;
        for (const char c : literal) {
          if (static_cast<unsigned char>(c) < 0x80) {
            encoded.push_back(c);
          } else {
            AppendEscape(static_cast<unsigned char>(c), encoded);
          }
        }
        parsed.parts_.push_back({std::move(encoded), {}, '\0'});
      }
      if (open == std::string_view::npos) break;
      const size_t close = text.find('}', open);
      if (close == std::string_view::npos) return arrow::Status::Invalid("URI template: '{' is never closed");
      std::string_view body = text.substr(open + 1, close - open - 1);
      char op = '\0';
      if (!body.empty() && (body[0] == '+' || body[0] == '#')) {
        op = body[0];
        body.remove_prefix(1);
      } else if (!body.empty() && std::string_view("./;?&=,!@|").find(body[0]) != std::string_view::npos) {
        return arrow::Status::Invalid("URI template: the '", std::string(1, body[0]), "' operator is not supported; use {name}, {+name} or {#name}");
      }
      Part part{{}, {}, op};
      while (true) {
        const size_t comma = body.find(',');
        ARROW_ASSIGN_OR_RAISE(std::string name, ParseName(body.substr(0, comma)));
        const auto [variable, is_new] = known.try_emplace(std::move(name), static_cast<uint32_t>(parsed.variables_.size()));
        if (is_new) parsed.variables_.push_back(variable->first);
        part.variables.push_back(variable->second);
        if (comma == std::string_view::npos) break;
        body.remove_prefix(comma + 1);
      }
      parsed.parts_.push_back(std::move(part));
      if (parsed.parts_.size() > kMaxParts) return arrow::Status::Invalid("URI template: it has more than ", kMaxParts, " parts");
      i = close + 1;
    }
    return parsed;
  }

  /// The variables, each once, in the order they first appear.
  [[nodiscard]] const std::vector<std::string>& variables() const { return variables_; }

  /// Appends the expansion to `out`. values[i] is the value of variables()[i].
  void ExpandIndexed(std::span<const std::string_view> values, std::string& out) const {
    for (const auto& part : parts_) {
      if (part.variables.empty()) {
        out.append(part.literal);
        continue;
      }
      if (part.op == '#') out.push_back('#');
      for (size_t k = 0; k < part.variables.size(); ++k) {
        if (k > 0) out.push_back(',');
        AppendEncoded(values[part.variables[k]], part.op != '\0', out);
      }
    }
  }

  /// An expansion with a letter for every value, or with a scheme where a value can bring one. If this is no absolute IRI,
  /// then no expansion is.
  [[nodiscard]] std::string Example() const {
    std::string out;
    for (const auto& part : parts_) {
      out.append(part.literal);
      if (part.op == '#') out.push_back('#');
      for (size_t k = 0; k < part.variables.size(); ++k) out.append(k > 0 ? "," : "").append(part.op == '+' ? "a:" : "a");
    }
    return out;
  }

  /// For a template with one variable.
  void ExpandSingle(std::string_view value, std::string& out) const { ExpandIndexed(std::span<const std::string_view>(&value, 1), out); }

  /// Values that expand to exactly `iri`, in values[i] for variables()[i]. False when there are none: the
  /// IRI does not have the template's shape, or it would not come back byte for byte (it has characters an
  /// expansion would escape, or escapes an expansion would not write).
  ///
  /// A value may contain the text that follows it in the template: "{name}.json" finds "report.json" in
  /// "report.json.json". Where that leaves several answers ("{a}-{b}" and "x-y-z"), this gives the one with
  /// the shortest values first, and the values of {+a,b} part at the first comma. Two expressions side by
  /// side leave nothing but guesses, and never match; a template and an IRI that would take more than
  /// kMaxTries attempts do not either.
  ///
  /// A value is a view of `iri` when it holds no percent-escape, and is decoded into `arena` otherwise.
  /// Under {+var} and {#var} escapes stay in the value: they can have been in it before.
  bool ExtractIndexed(std::string_view iri, std::span<std::string_view> values, BumpArena& arena) const {
    if (values.size() < variables_.size() || variables_.size() > 64) return false;
    for (size_t p = 1; p < parts_.size(); ++p) {
      if (!parts_[p - 1].variables.empty() && !parts_[p].variables.empty()) return false;
    }
    int tries = kMaxTries;
    return Match(0, iri, 0, values, arena, tries);
  }
  static constexpr int kMaxTries = 10'000;

  /// For a template with one variable.
  std::optional<std::string_view> ExtractSingle(std::string_view iri, BumpArena& arena) const {
    std::string_view value;
    if (variables_.size() != 1 || !ExtractIndexed(iri, std::span<std::string_view>(&value, 1), arena)) return std::nullopt;
    return value;
  }

 private:
  struct Part {
    std::string literal;              // used when variables is empty
    std::vector<uint32_t> variables;  // the variables of one {expression}, as indexes into variables_
    char op;                          // '\0', '+' or '#'
  };

  static bool IsEscape(std::string_view text, size_t i) {
    return text[i] == '%' && i + 2 < text.size() && detail::kHexValue[static_cast<unsigned char>(text[i + 1])] >= 0 &&
           detail::kHexValue[static_cast<unsigned char>(text[i + 2])] >= 0;
  }

  static void AppendEscape(unsigned char c, std::string& out) {
    out.push_back('%');
    out.push_back(detail::kUpperHex[c >> 4]);
    out.push_back(detail::kUpperHex[c & 15]);
  }

  /// RFC 6570 section 2.3, with the percent-escapes of the name decoded.
  static arrow::Result<std::string> ParseName(std::string_view text) {
    if (text.empty()) return arrow::Status::Invalid("URI template: an expression names no variable");
    std::string name;
    for (size_t i = 0; i < text.size(); ++i) {
      const char c = text[i];
      if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_') {
        name.push_back(c);
      } else if (c == '.' && i > 0 && i + 1 < text.size() && text[i - 1] != '.') {
        name.push_back(c);
      } else if (IsEscape(text, i)) {
        name.push_back(static_cast<char>(detail::kHexValue[static_cast<unsigned char>(text[i + 1])] * 16 + detail::kHexValue[static_cast<unsigned char>(text[i + 2])]));
        i += 2;
      } else if (c == ':' || c == '*') {
        return arrow::Status::Invalid("URI template: '", std::string(text), "' has a modifier (':3', '*'), and those are not supported");
      } else {
        return arrow::Status::Invalid("URI template: '", std::string(text), "' is not a variable name. Percent-encode what is not a letter, a digit or '_': {first%20name}");
      }
    }
    return name;
  }

  /// Matches the parts from `p` on against `rest`. `seen` has a bit for every variable that has its value:
  /// one that is used twice has to stand for the same value both times.
  bool Match(size_t p, std::string_view rest, uint64_t seen, std::span<std::string_view> values, BumpArena& arena, int& tries) const {
    if (p == parts_.size()) return rest.empty();
    const Part& part = parts_[p];
    if (part.variables.empty()) return rest.starts_with(part.literal) && Match(p + 1, rest.substr(part.literal.size()), seen, values, arena, tries);
    if (part.op == '#') {
      if (!rest.starts_with('#')) return false;
      rest.remove_prefix(1);
    }
    if (p + 1 == parts_.size()) return Take(part, rest, seen, values, arena);
    const std::string& literal = parts_[p + 1].literal;
    size_t end = p + 2 < parts_.size() ? rest.find(literal) : (rest.ends_with(literal) ? rest.size() - literal.size() : std::string_view::npos);
    for (; end != std::string_view::npos; end = rest.find(literal, end + 1)) {
      if (--tries < 0) return false;
      uint64_t now = seen;
      if (Take(part, rest.substr(0, end), now, values, arena) && Match(p + 2, rest.substr(end + literal.size()), now, values, arena, tries)) return true;
    }
    return false;
  }

  /// Reads the values of one expression from the text it expanded to.
  static bool Take(const Part& part, std::string_view run, uint64_t& seen, std::span<std::string_view> values, BumpArena& arena) {
    for (size_t k = 0; k < part.variables.size(); ++k) {
      std::string_view piece = run;
      if (k + 1 < part.variables.size()) {
        const size_t comma = run.find(',');
        if (comma == std::string_view::npos) return false;
        piece = run.substr(0, comma);
        run.remove_prefix(comma + 1);
      }
      std::string_view value;
      if (!Decode(piece, part.op != '\0', arena, &value)) return false;
      const uint32_t variable = part.variables[k];
      if ((seen >> variable) & 1) {
        if (values[variable] != value) return false;
      } else {
        values[variable] = value;
        seen |= uint64_t{1} << variable;
      }
    }
    return true;
  }

  /// RFC 6570 section 3.2.1: everything but unreserved characters is percent-encoded; the '+' and '#'
  /// operators also let reserved characters and existing percent-escapes through.
  static void AppendEncoded(std::string_view value, bool allow_reserved, std::string& out) {
    for (size_t i = 0; i < value.size(); ++i) {
      const auto c = static_cast<unsigned char>(value[i]);
      const uint8_t kind = detail::kUriClass[c];
      if (kind == detail::kUnreserved || (allow_reserved && (kind == detail::kReserved || IsEscape(value, i)))) {
        out.push_back(static_cast<char>(c));
      } else {
        AppendEscape(c, out);
      }
    }
  }

  /// The value whose encoding is exactly `piece`, if there is one.
  static bool Decode(std::string_view piece, bool allow_reserved, BumpArena& arena, std::string_view* value) {
    if (allow_reserved) {  // an escape may have been in the value already, so every one of them stays
      for (size_t i = 0; i < piece.size(); ++i) {
        if (detail::kUriClass[static_cast<unsigned char>(piece[i])] != 0) continue;
        if (!IsEscape(piece, i)) return false;
        i += 2;
      }
      *value = piece;
      return true;
    }
    size_t escapes = 0;
    for (size_t i = 0; i < piece.size(); ++i) {
      const auto c = static_cast<unsigned char>(piece[i]);
      if (detail::kUriClass[c] == detail::kUnreserved) continue;
      if (!IsEscape(piece, i)) return false;
      // Only what an expansion writes: capital hex digits, and never for a character it would leave alone.
      const auto high = static_cast<unsigned char>(piece[i + 1]), low = static_cast<unsigned char>(piece[i + 2]);
      const int byte = detail::kHexValue[high] * 16 + detail::kHexValue[low];
      if (std::islower(high) || std::islower(low) || detail::kUriClass[byte] == detail::kUnreserved) return false;
      ++escapes;
      i += 2;
    }
    if (escapes == 0) {
      *value = piece;
      return true;
    }
    const size_t size = piece.size() - 2 * escapes;
    char* decoded = arena.Allocate(size);
    for (size_t i = 0, o = 0; i < piece.size(); ++i, ++o) {
      if (piece[i] == '%') {
        decoded[o] = static_cast<char>(detail::kHexValue[static_cast<unsigned char>(piece[i + 1])] * 16 + detail::kHexValue[static_cast<unsigned char>(piece[i + 2])]);
        i += 2;
      } else {
        decoded[o] = piece[i];
      }
    }
    *value = std::string_view(decoded, size);
    return detail::IsValidUtf8(*value);  // the value goes into a text column
  }

  std::vector<Part> parts_;
  std::vector<std::string> variables_;
};

// ---------------------------------------------------------------------------------------- contexts

namespace detail {

/// Whether a comes before b when both are compared as UTF-16, which is the order RFC 8785 sorts keys in.
/// It differs from byte order only between U+E000..U+FFFF and the characters beyond U+FFFF.
inline bool Utf16Less(std::string_view a, std::string_view b) {
  const size_t shared = std::min(a.size(), b.size());
  for (size_t i = 0; i < shared; ++i) {
    const auto x = static_cast<unsigned char>(a[i]), y = static_cast<unsigned char>(b[i]);
    if (x == y) continue;
    if (x >= 0xEE && y >= 0xEE && (x >= 0xF0) != (y >= 0xF0)) return x >= 0xF0;
    return x < y;
  }
  return a.size() < b.size();
}

/// A number as ECMAScript writes it, which is how RFC 8785 writes numbers.
inline void WriteCanonicalNumber(double value, FastJsonWriter& w) {
  if (value == 0 || !std::isfinite(value)) return w.WriteByte('0');
  char buffer[40];
  const char* end = std::to_chars(buffer, buffer + sizeof(buffer), value, std::chars_format::scientific).ptr;  // d.ddde±xx, shortest
  std::string_view text(buffer, static_cast<size_t>(end - buffer));
  if (text.front() == '-') {
    w.WriteByte('-');
    text.remove_prefix(1);
  }
  const size_t e = text.find('e');
  std::string digits(1, text[0]);
  if (e > 2) digits.append(text.substr(2, e - 2));
  int exponent = 0;
  std::from_chars(text.data() + e + (text[e + 1] == '+' ? 2 : 1), text.data() + text.size(), exponent);
  const int k = static_cast<int>(digits.size()), n = exponent + 1;  // value = 0.digits * 10^n
  if (k <= n && n <= 21) {
    w.WriteRaw(digits);
    w.WriteRaw(std::string(static_cast<size_t>(n - k), '0'));
  } else if (0 < n && n <= 21) {
    w.WriteRaw(std::string_view(digits).substr(0, static_cast<size_t>(n)));
    w.WriteByte('.');
    w.WriteRaw(std::string_view(digits).substr(static_cast<size_t>(n)));
  } else if (-6 < n && n <= 0) {
    w.WriteRaw("0.");
    w.WriteRaw(std::string(static_cast<size_t>(-n), '0'));
    w.WriteRaw(digits);
  } else {
    w.WriteByte(digits[0]);
    if (k > 1) {
      w.WriteByte('.');
      w.WriteRaw(std::string_view(digits).substr(1));
    }
    w.WriteByte('e');
    w.WriteByte(n - 1 < 0 ? '-' : '+');
    w.WriteInt64(std::abs(n - 1));
  }
}

inline void WriteCanonical(simdjson::dom::element value, FastJsonWriter& w) {
  using simdjson::dom::element_type;
  switch (value.type()) {
    case element_type::OBJECT: {
      std::vector<std::pair<std::string_view, simdjson::dom::element>> members;
      for (const auto member : simdjson::dom::object(value)) members.emplace_back(member.key, member.value);
      std::stable_sort(members.begin(), members.end(), [](const auto& a, const auto& b) { return Utf16Less(a.first, b.first); });
      w.WriteByte('{');
      bool first = true;
      for (size_t i = 0; i < members.size(); ++i) {
        if (i + 1 < members.size() && members[i + 1].first == members[i].first) continue;  // of a repeated key, the last one counts
        if (!std::exchange(first, false)) w.WriteByte(',');
        w.WriteKey(members[i].first);
        WriteCanonical(members[i].second, w);
      }
      w.WriteByte('}');
      break;
    }
    case element_type::ARRAY: {
      w.WriteByte('[');
      bool first = true;
      for (const auto item : simdjson::dom::array(value)) {
        if (!std::exchange(first, false)) w.WriteByte(',');
        WriteCanonical(item, w);
      }
      w.WriteByte(']');
      break;
    }
    case element_type::STRING: w.WriteJsonString(std::string_view(value)); break;
    case element_type::INT64: {
      const int64_t number = int64_t(value);
      if (number >= -kMaxSafeInteger && number <= kMaxSafeInteger) {
        w.WriteInt64(number);
      } else {
        WriteCanonicalNumber(static_cast<double>(number), w);
      }
      break;
    }
    case element_type::UINT64: WriteCanonicalNumber(static_cast<double>(uint64_t(value)), w); break;
    case element_type::DOUBLE: WriteCanonicalNumber(double(value), w); break;
    case element_type::BOOL: w.WriteBool(bool(value)); break;
    default: w.WriteNull();
  }
}

/// Every place in a context where a JSON-LD processor would go and fetch another one: a context given
/// by address, in a list or under "@context" at any depth, and "@import". It looks everywhere, also
/// where JSON-LD would not: what a processor does with a malformed context is not for this to guess.
inline void CollectContextReferences(simdjson::dom::element node, std::vector<std::string_view>& out, bool is_context = true) {
  using simdjson::dom::element_type;
  if (node.type() == element_type::STRING) {
    if (is_context) out.push_back(std::string_view(node));
  } else if (node.type() == element_type::ARRAY) {
    for (const auto item : simdjson::dom::array(node)) CollectContextReferences(item, out, is_context);
  } else if (node.type() == element_type::OBJECT) {
    for (const auto member : simdjson::dom::object(node)) {
      if (member.key == "@import") {
        if (member.value.type() == element_type::STRING) out.push_back(std::string_view(member.value));
      } else {
        CollectContextReferences(member.value, out, member.key == "@context");
      }
    }
  }
}

}  // namespace detail

namespace detail {

inline arrow::Status ParseJson(simdjson::dom::parser& parser, const simdjson::padded_string& text, std::string_view what, simdjson::dom::element* document) {
  const auto error = parser.parse(text).get(*document);
  if (error == simdjson::SUCCESS) return arrow::Status::OK();
  if (error == simdjson::NUMBER_ERROR) return arrow::Status::Invalid(what, " holds a number that cannot be read here: an integer beyond 64 bits, or one too large for a double");
  return arrow::Status::Invalid(what, " is not valid JSON");
}

}  // namespace detail

/// `json` in the canonical form of RFC 8785 (JCS): no white space, members sorted by key, numbers and
/// strings written one way. Two contexts that mean the same JSON have the same canonical form.
inline arrow::Result<std::string> CanonicalJson(std::string_view json) {
  simdjson::dom::parser parser;
  simdjson::dom::element document;
  const simdjson::padded_string padded(json);
  ARROW_RETURN_NOT_OK(detail::ParseJson(parser, padded, "The text", &document));
  FastJsonWriter w(json.size());
  detail::WriteCanonical(document, w);
  return w.Finish();
}

struct ContextPolicy {
  /// Refuse a context that refers to another one by address, unless that address is approved.
  bool reject_remote_contexts = true;
  /// The addresses a context may refer to, exactly as written.
  std::vector<std::string> approved_contexts = {};
};

struct VerifiedContext {
  std::string json;     // in canonical form
  std::string sha256;   // of that form, as 64 hex digits
  bool pinned = false;  // a digest came with the context, and it matched
};

/// Checks a context before it is handed to anything that might act on it.
///
/// It has to be JSON: an object, a list, or a string. If a digest comes with it, the context has to
/// match it. And unless the policy says otherwise it may not refer to a context somewhere else, whether
/// as itself, in a list, through @import, or inside a term definition.
inline arrow::Result<VerifiedContext> VerifyContext(std::string_view context_json, std::optional<std::string_view> pinned_sha256 = std::nullopt,
                                                    const ContextPolicy& policy = {}) {
  using simdjson::dom::element_type;
  simdjson::dom::parser parser;
  simdjson::dom::element document;
  const simdjson::padded_string padded(context_json);
  ARROW_RETURN_NOT_OK(detail::ParseJson(parser, padded, "The JSON-LD context", &document));
  if (document.type() != element_type::OBJECT && document.type() != element_type::ARRAY && document.type() != element_type::STRING) {
    return arrow::Status::Invalid("A JSON-LD context is an object, a list or a string");
  }
  if (policy.reject_remote_contexts) {
    std::vector<std::string_view> references;
    detail::CollectContextReferences(document, references);
    for (const auto reference : references) {
      if (std::find(policy.approved_contexts.begin(), policy.approved_contexts.end(), reference) == policy.approved_contexts.end()) {
        return arrow::Status::Invalid("The JSON-LD context refers to another context at '", std::string(reference),
                                      "', which this program has not been told to accept. Write the terms into the context itself.");
      }
    }
  }
  VerifiedContext verified;
  FastJsonWriter w(context_json.size());
  detail::WriteCanonical(document, w);
  verified.json = w.Finish();
  verified.sha256 = detail::Sha256HexString(verified.json);
  if (pinned_sha256) {
    const bool same = pinned_sha256->size() == verified.sha256.size() &&
                      std::equal(pinned_sha256->begin(), pinned_sha256->end(), verified.sha256.begin(),
                                 [](unsigned char a, unsigned char b) { return std::tolower(a) == b; });
    if (!same) return arrow::Status::Invalid("The JSON-LD context is not the one its table was made with (jsonld:context_sha256 does not match)");
    verified.pinned = true;
  }
  return verified;
}

/// Whether the effective context says what a relative @id is relative to.
inline bool HasBase(const VerifiedContext& context) {
  using simdjson::dom::element_type;
  simdjson::dom::parser parser;
  simdjson::dom::element document;
  const simdjson::padded_string padded(context.json);
  if (parser.parse(padded).get(document) != simdjson::SUCCESS) return false;

  bool has_base = false;
  const auto apply = [&](const auto& self, simdjson::dom::element one) -> void {
    if (one.is_null()) {
      has_base = false;
    } else if (one.type() == element_type::ARRAY) {
      for (const auto item : simdjson::dom::array(one)) self(self, item);
    } else if (one.type() == element_type::OBJECT) {
      simdjson::dom::element base;
      if (one.at_key("@base").get(base) == simdjson::SUCCESS) has_base = base.type() == element_type::STRING;
    }
  };
  apply(apply, document);
  return has_base;
}

/// What a table's own context makes of its columns, as far as the context itself shows: for each name the keyword that it
/// is another word for ("id": "@id"), or "@id" in `iris` if its values are read as IRIs ({"@type": "@id"}).
///
/// Then the values of that column are no values any more. They name the row, or its type, or other things, and a reader
/// drops what is not a name: without a word, or with an error for the whole document.
struct ColumnTerms {
  std::vector<std::string> keywords;
  std::vector<bool> iris;
};

inline ColumnTerms TermsOfColumns(const VerifiedContext& context, const std::vector<std::string>& names) {
  using simdjson::dom::element_type;
  ColumnTerms terms{std::vector<std::string>(names.size()), std::vector<bool>(names.size(), false)};
  simdjson::dom::parser parser;
  simdjson::dom::element document;
  const simdjson::padded_string padded(context.json);
  if (parser.parse(padded).get(document) != simdjson::SUCCESS) return terms;
  // What each word of the contexts before this one came to: a keyword, or nothing. A context settles its words when it
  // is read, so one that later gives "a" another meaning does not change what "b": "a" has meant since.
  std::map<std::string, std::string, std::less<>> settled;
  const auto id_of = [](simdjson::dom::element value, std::string_view* text) {
    if (value.get_string().get(*text) == simdjson::SUCCESS) return true;
    return value.type() == element_type::OBJECT && value.at_key("@id").get_string().get(*text) == simdjson::SUCCESS;
  };
  const auto read = [&](simdjson::dom::element one) {
    if (one.type() != element_type::OBJECT) return;
    // What the words of this context stand for, as far as that is one more word: "id" may be called "identifier", and
    // that "@id". All of them first: the order in a context says nothing.
    std::map<std::string, std::string, std::less<>> here;
    for (const auto member : simdjson::dom::object(one)) {
      std::string_view text;
      if (id_of(member.value, &text)) here.insert_or_assign(std::string(member.key), std::string(text));
    }
    const auto keyword_of = [&](std::string_view text) {
      for (int step = 0; step < 8 && !text.starts_with('@'); ++step) {
        if (const auto next = here.find(text); next != here.end()) {
          text = next->second;
          continue;
        }
        const auto before = settled.find(text);
        return before == settled.end() ? std::string() : before->second;
      }
      return text.starts_with('@') ? std::string(text) : std::string();
    };
    std::vector<std::pair<std::string, std::string>> now;
    for (const auto member : simdjson::dom::object(one)) {
      std::string_view text;
      now.emplace_back(std::string(member.key), id_of(member.value, &text) ? keyword_of(text) : std::string());
    }
    for (auto& [word, keyword] : now) settled.insert_or_assign(std::move(word), std::move(keyword));
    for (const auto member : simdjson::dom::object(one)) {
      const auto name = std::find(names.begin(), names.end(), member.key);
      if (name == names.end()) continue;
      const size_t at = static_cast<size_t>(name - names.begin());
      terms.keywords[at] = settled.find(member.key)->second;  // a later definition takes the place of an earlier one
      terms.iris[at] = false;
      std::string_view text;
      if (member.value.type() == element_type::OBJECT && member.value.at_key("@type").get_string().get(text) == simdjson::SUCCESS && text == "@id") terms.iris[at] = true;
    }
  };
  if (document.type() == element_type::ARRAY) {
    for (const auto one : simdjson::dom::array(document)) {
      // A null among the contexts takes back all that the ones before it have said.
      if (one.is_null()) {
        terms = ColumnTerms{std::vector<std::string>(names.size()), std::vector<bool>(names.size(), false)};
        settled.clear();
      }
      read(one);
    }
  } else {
    read(document);
  }
  return terms;
}

/// Refuses a context that makes a keyword of a column, or of a field inside one.
inline arrow::Status NoColumnIsAKeyword(const ColumnTerms& terms, const std::vector<std::string>& names, std::string_view what = "column") {
  for (size_t c = 0; c < names.size(); ++c) {
    if (terms.keywords[c].empty()) continue;
    return arrow::Status::Invalid("The context calls ", what, " '", names[c], "' ", terms.keywords[c], ", so its values would not be values of the rows any more. ",
                                  "Leave that term out of the context, or give the ", what, " another name; a subject template names the rows");
  }
  return arrow::Status::OK();
}

/// The words under which the table's context does not say what the words inside mean: those it reads as JSON as it is
/// ({"@type": "@json"}), where nothing is read at all; those that have a context of their own, which says it instead; and
/// those whose value is a map by language, index, id or type ("@container"), whose keys are no words at all: "id" is
/// Indonesian there.
inline std::vector<std::string> JsonLiteralTerms(const VerifiedContext& context) {
  std::vector<std::string> terms;
  simdjson::dom::parser parser;
  simdjson::dom::element document;
  const simdjson::padded_string padded(context.json);
  if (parser.parse(padded).get(document) != simdjson::SUCCESS) return terms;
  const auto read = [&](simdjson::dom::element one) {
    if (one.is_null()) terms.clear();
    if (one.type() != simdjson::dom::element_type::OBJECT) return;
    for (const auto member : simdjson::dom::object(one)) {
      std::erase(terms, std::string_view(member.key));  // a later definition takes the place of an earlier one
      std::string_view type;
      if (member.value.type() != simdjson::dom::element_type::OBJECT) continue;
      const bool as_it_is = member.value.at_key("@type").get_string().get(type) == simdjson::SUCCESS && type == "@json";
      const bool own = member.value.at_key("@context").error() == simdjson::SUCCESS, keyed = member.value.at_key("@container").error() == simdjson::SUCCESS;
      if (as_it_is || own || keyed) terms.emplace_back(member.key);
    }
  };
  if (document.type() == simdjson::dom::element_type::ARRAY) {
    for (const auto one : simdjson::dom::array(document)) read(one);
  } else {
    read(document);
  }
  return terms;
}

/// The names of the fields of structs inside the columns, each once. A context says of them what it says of columns: a
/// struct is written as an object of its own, and a word of the context means in it what it means anywhere. Not those
/// inside a column or a field that is one of `literal`: they are in a value that is not read.
inline std::vector<std::string> FieldNamesInside(const arrow::Schema& schema, const std::vector<std::string>& literal = {}) {
  std::vector<std::string> names;
  const auto is_literal = [&](const std::string& name) { return std::find(literal.begin(), literal.end(), name) != literal.end(); };
  const auto written_names = [](const arrow::FieldVector& fields) {
    std::vector<std::string> out = UniqueFieldNames(fields);
    for (auto& name : out) {
      if (LooksLikeKeyword(name)) name.insert(name.begin(), '_');
    }
    return out;
  };
  const auto collect = [&](const auto& self, const arrow::DataType& type) -> void {
    switch (type.id()) {
      case arrow::Type::DICTIONARY: return self(self, *static_cast<const arrow::DictionaryType&>(type).value_type());
      case arrow::Type::EXTENSION: return self(self, *static_cast<const arrow::ExtensionType&>(type).storage_type());
      case arrow::Type::RUN_END_ENCODED: return self(self, *static_cast<const arrow::RunEndEncodedType&>(type).value_type());
      case arrow::Type::MAP: return self(self, *static_cast<const arrow::MapType&>(type).item_type());  // its keys are values
      default: break;
    }
    const auto& fields = type.fields();
    const std::vector<std::string> fields_written = type.id() == arrow::Type::STRUCT ? written_names(fields) : std::vector<std::string>();
    for (size_t i = 0; i < fields.size(); ++i) {
      const auto& field = fields[i];
      const std::string& name = type.id() == arrow::Type::STRUCT ? fields_written[i] : field->name();
      if (type.id() == arrow::Type::STRUCT && std::find(names.begin(), names.end(), name) == names.end()) names.push_back(name);
      if (type.id() != arrow::Type::STRUCT || !is_literal(name)) self(self, *field->type());
    }
  };
  const std::vector<std::string> columns_written = written_names(schema.fields());
  for (int i = 0; i < schema.num_fields(); ++i) {
    if (!is_literal(columns_written[static_cast<size_t>(i)])) collect(collect, *schema.field(i)->type());
  }
  return names;
}

/// The checked context of a table, from its schema metadata. Nothing when the table has none.
inline arrow::Result<std::optional<VerifiedContext>> VerifyAndExtractContext(const std::shared_ptr<const arrow::KeyValueMetadata>& metadata,
                                                                             const ContextPolicy& policy = {}) {
  const auto context = detail::FindMetadata(metadata, kMetaContext);
  if (!context) return std::nullopt;
  const auto pin = detail::FindMetadata(metadata, kMetaContextSha256);
  ARROW_ASSIGN_OR_RAISE(auto verified, VerifyContext(*context, pin ? std::optional<std::string_view>(*pin) : std::nullopt, policy));
  return verified;
}

// ---------------------------------------------------------------------------------------- framed entities

struct DecodeOptions {
  /// Rows to write, from the start of the table.
  int64_t max_rows = 50;
  ContextPolicy context_policy = {};
  /// The most bytes the document may have. Whole rows are written while they fit; one that alone does not is an error.
  size_t max_bytes = std::numeric_limits<size_t>::max();
};

/// What a decoder wrote.
struct DecodeReport {
  int64_t rows = 0;          // rows of the table that are in the document
  bool cut_by_size = false;  // it stopped at max_bytes, before max_rows
  int64_t not_finite = 0;    // NaNs and infinities inside lists, structs and maps, where the document has null
};

namespace detail {

/// `name` as the end of an IRI under kDefaultVocab: percent-encoded, but for what an IRI may hold as it is.
/// No two names give the same.
inline std::string IriSuffix(std::string_view name) {
  std::string out;
  for (size_t i = 0, space_end = 0; i < name.size(); ++i) {
    const char c = name[i];
    const auto byte = static_cast<unsigned char>(c);
    space_end = std::max(space_end, i + WideSpaceLength(name, i));
    if (i >= space_end && (byte >= 0x80 || (kUriClass[byte] != 0 && std::string_view(":?#[]").find(c) == std::string_view::npos))) {
      out.push_back(c);
    } else {
      out.push_back('%');
      out.push_back(kUpperHex[byte >> 4]);
      out.push_back(kUpperHex[byte & 15]);
    }
  }
  return out;
}

/// What a JSON-LD reader has to be told about the values of a column, because their JSON does not say it:
/// the datatype of what JSON writes as text, or writes the same for several types. Empty when there is
/// nothing to say.
inline std::string JsonLdType(const arrow::DataType& type) {
  using arrow::Type;
  const auto xsd = [](std::string_view name) { return std::string(kXsd).append(name); };
  if (OwnFormOf(type) != OwnForm::kNone) return {};
  if (ListItemType(type) != nullptr) return "@json";
  switch (type.id()) {
    case Type::INT64:
    case Type::UINT64: return xsd("integer");  // text beyond 2^53
    case Type::HALF_FLOAT:
    case Type::FLOAT:
    case Type::DOUBLE: return xsd("double");  // 3.0 is written 3
    case Type::DECIMAL32:
    case Type::DECIMAL64:
    case Type::DECIMAL128:
    case Type::DECIMAL256: return std::abs(static_cast<int64_t>(static_cast<const arrow::DecimalType&>(type).scale())) <= kPlainScale ? xsd("decimal") : std::string();
    case Type::DATE32:
    case Type::DATE64: return xsd("date");
    case Type::TIME32:
    case Type::TIME64: return xsd("time");
    case Type::TIMESTAMP: return xsd("dateTime");
    case Type::DURATION: return xsd("duration");
    case Type::BINARY:
    case Type::LARGE_BINARY:
    case Type::BINARY_VIEW:
    case Type::FIXED_SIZE_BINARY: return xsd("base64Binary");
    case Type::STRUCT:
    case Type::MAP: return "@json";
    case Type::DICTIONARY: return JsonLdType(*static_cast<const arrow::DictionaryType&>(type).value_type());
    case Type::RUN_END_ENCODED: return JsonLdType(*static_cast<const arrow::RunEndEncodedType&>(type).value_type());
    case Type::EXTENSION: return JsonLdType(*static_cast<const arrow::ExtensionType&>(type).storage_type());
    default: return {};
  }
}

/// The text that xsd:double has for a number that JSON cannot write: "NaN", "INF" or "-INF". Empty for every other value.
inline std::string_view NotFiniteText(const arrow::Array& array, int64_t i) {
  if (!arrow::is_floating(array.type_id())) return {};
  const double value = DoubleOf(array, i);
  return std::isfinite(value) ? "" : (std::isnan(value) ? "NaN" : (value > 0 ? "INF" : "-INF"));
}

}  // namespace detail

/// The context of a table that brings none, and the keys its columns get.
///
/// Every column is a property under kDefaultVocab, named by its own name. What JSON cannot say is said
/// here. A name with characters no IRI has ("first name") is mapped to one that is percent-encoded; readers
/// drop a property whose IRI is not valid. A column whose datatype would be lost has it: large integers,
/// decimals and dates are text in JSON. Lists, structs and maps are JSON literals (@json), as an array in
/// JSON-LD is a set: it would lose its order, its nulls, and values that are there twice.
///
/// Only a name with a ":" cannot stay the key, as JSON-LD reads "dc:title" as an IRI. It is percent-encoded
/// ("dc%3Atitle"), and so is one that looks like the outcome of that, so that no two become one.
///
/// `types` gets what the context says of each column's datatype. It is empty where that is nothing.
inline std::string ColumnContext(const arrow::Schema& schema, std::vector<std::string>* keys, std::vector<std::string>* types = nullptr) {
  FastJsonWriter w;
  w.WriteRaw("{\"@version\":1.1,\"@vocab\":");
  w.WriteJsonString(kDefaultVocab);
  for (int c = 0; c < schema.num_fields(); ++c) {
    std::string& key = (*keys)[static_cast<size_t>(c)];
    std::string suffix = detail::IriSuffix(key);
    bool escaped = false;  // the name holds something like "%3A"
    for (size_t i = 0; i + 2 < key.size() && !escaped; ++i) {
      escaped = key[i] == '%' && detail::kHexValue[static_cast<unsigned char>(key[i + 1])] >= 0 && detail::kHexValue[static_cast<unsigned char>(key[i + 2])] >= 0;
    }
    // A term with "/" in it has to mean what it reads as, so it cannot be mapped to another IRI either.
    if (escaped || key.find(':') != std::string::npos || (suffix != key && key.find('/') != std::string::npos)) key = suffix;
    const std::string type = schema.field(c)->HasMetadata() && schema.field(c)->metadata()->Contains(std::string(kMetaIriTemplate)) ? std::string()
                                                                                                                                    : detail::JsonLdType(*schema.field(c)->type());
    // "@vocab" and the name say it all, or there can be no term: not without a name, and not for one that is the
    // scheme of the IRIs around it. JSON-LD allows that one, but it sends some readers (rdflib) in circles.
    if ((suffix == key && type.empty()) || key.empty() || key == kDefaultVocab.substr(0, kDefaultVocab.find(':'))) continue;
    w.WriteByte(',');
    w.WriteKey(key);
    w.WriteByte('{');
    if (suffix != key) {
      w.WriteRaw("\"@id\":");
      w.WriteJsonString(std::string(kDefaultVocab) + suffix);
      if (!type.empty()) w.WriteByte(',');
    }
    if (!type.empty()) {
      w.WriteRaw("\"@type\":");
      w.WriteJsonString(type);
      if (types != nullptr) (*types)[static_cast<size_t>(c)] = type;
    }
    w.WriteByte('}');
  }
  w.WriteByte('}');
  return w.Finish();
}

/// The first rows of a table as one JSON-LD 1.1 document: {"@context": ..., "@graph": [one node per row]}.
///
/// A row's @id comes from the subject template in the schema metadata. Without a template, or where a
/// column the template uses has no value, the row is a blank node. Null cells are left out, since JSON-LD
/// has no null. A column with jsonld:iri_template reads as a reference: {"@id": "..."}. An @id that readers
/// would drop is refused (IsNodeName), unless the table's own context says what it is relative to.
///
/// A table with a context of its own is written for that context: its columns keep their names, structs
/// are nodes, and it says itself what its lists are. A table without one gets ColumnContext. What that cannot
/// say about a value is written with the value: {"@type": "@json", "@value": [3, 1, 3]}.
///
/// Only the schema metadata speaks JSON-LD. The name of a column, of a struct field or of a map key is
/// data, at any depth, and one that looks like a keyword is written with a leading '_': see LooksLikeKeyword.
inline arrow::Result<std::string> DecodeFramedEntities(const arrow::Schema& schema,
                                                       const std::vector<std::shared_ptr<arrow::RecordBatch>>& batches,
                                                       const DecodeOptions& options = {}, DecodeReport* report = nullptr) {
  ARROW_ASSIGN_OR_RAISE(const auto context, VerifyAndExtractContext(schema.metadata(), options.context_policy));
  const auto type = detail::FindMetadata(schema.metadata(), kMetaType);
  if (type && (LooksLikeKeyword(*type) || (!context && !detail::HasOnlyIriCharacters(*type)))) {
    return arrow::Status::Invalid("jsonld:type is '", *type, "', and that is no type");
  }

  std::optional<Rfc6570Template> subject;
  std::vector<int> subject_columns;
  if (const auto text = detail::FindMetadata(schema.metadata(), kMetaSubjectTemplate)) {
    ARROW_ASSIGN_OR_RAISE(subject, Rfc6570Template::Parse(*text));
    for (const auto& name : subject->variables()) {
      const int index = schema.GetFieldIndex(name);
      if (index < 0) return arrow::Status::Invalid("Subject template: there is no single column named '", name, "'");
      if (!detail::HasIriText(*schema.field(index)->type())) {
        return arrow::Status::Invalid("Subject template: column '", name, "' is ", schema.field(index)->type()->ToString(), ", which has no text for an IRI");
      }
      subject_columns.push_back(index);
    }
  }
  std::vector<std::optional<Rfc6570Template>> references(static_cast<size_t>(schema.num_fields()));
  for (int c = 0; c < schema.num_fields(); ++c) {
    const auto text = detail::FindMetadata(schema.field(c)->metadata(), kMetaIriTemplate);
    if (!text) continue;
    ARROW_ASSIGN_OR_RAISE(auto parsed, Rfc6570Template::Parse(*text));
    if (parsed.variables().size() != 1) {
      return arrow::Status::Invalid("The jsonld:iri_template of column '", schema.field(c)->name(), "' must use exactly one variable");
    }
    std::shared_ptr<arrow::DataType> named = schema.field(c)->type();
    if (auto items = detail::ListItemType(*named)) named = std::move(items);
    if (!detail::HasIriText(*named)) {
      return arrow::Status::Invalid("The jsonld:iri_template of column '", schema.field(c)->name(), "' has nothing to work on: ", named->ToString(), " has no text for an IRI");
    }
    references[static_cast<size_t>(c)] = std::move(parsed);
  }

  std::vector<std::string> keys = UniqueFieldNames(schema.fields());
  for (auto& key : keys) {
    if (LooksLikeKeyword(key)) key.insert(key.begin(), '_');  // after the names were told apart: this keeps them apart
  }
  ColumnTerms terms{std::vector<std::string>(keys.size()), std::vector<bool>(keys.size(), false)};
  if (context) terms = TermsOfColumns(*context, keys);
  const bool has_base = context && HasBase(*context);
  ARROW_RETURN_NOT_OK(NoColumnIsAKeyword(terms, keys));
  if (const std::vector<std::string> inside = context ? FieldNamesInside(schema, JsonLiteralTerms(*context)) : std::vector<std::string>(); !inside.empty()) {
    ARROW_RETURN_NOT_OK(NoColumnIsAKeyword(TermsOfColumns(*context, inside), inside, "field"));
  }
  std::vector<std::string> types(keys.size());  // which the context written here gives the columns
  FastJsonWriter w(4096);
  w.WriteRaw("{\"@context\":");
  w.WriteRaw(context ? context->json : ColumnContext(schema, &keys, &types));
  w.WriteRaw(",\"@graph\":[");
  constexpr std::string_view kEnd = "]}";
  const size_t head = w.size();
  if (!detail::HasRoom(w, options.max_bytes, kEnd.size())) {
    return arrow::Status::CapacityError("The JSON-LD context of the table takes ", head, " bytes by itself, and a document may have ", options.max_bytes, " here");
  }
  std::vector<std::string> headers;  // the `"name":` that starts each value of a column, written once
  for (const auto& key : keys) {
    FastJsonWriter header(key.size() + 4);
    header.WriteKey(key);
    headers.push_back(header.Finish());
  }

  int64_t written = 0, not_finite = 0;
  JsonValueOptions cells;
  cells.escape_keywords = true;
  cells.max_bytes = options.max_bytes - kEnd.size();
  cells.not_finite = &not_finite;
  std::string iri, scratch;
  std::vector<std::string> scratches(subject_columns.size());
  std::vector<std::string_view> values(subject_columns.size());
  // Keep the definitions for nested objects, including property-scoped contexts. The elements refer to
  // context_parser's document, which lives until the export is finished.
  struct NestedTerm {
    bool iri = false;
    bool json = false;
    bool by_language = false;  // a map by language: its keys are language tags and its values are texts
    bool keyed = false;        // a map by index, id or type: its keys are no words of the context, and its values are read
    std::optional<simdjson::dom::element> scoped;
  };
  struct NestedContext {
    std::map<std::string, NestedTerm, std::less<>> terms;
    bool base = false;
    const NestedContext* parent = nullptr;
  };
  simdjson::dom::parser context_parser;
  simdjson::dom::element context_document;
  NestedContext nested_context;
  const auto apply_context = [&](const auto& self, NestedContext& active, simdjson::dom::element node) -> void {
    using simdjson::dom::element_type;
    if (node.is_null()) {
      active = {};
    } else if (node.type() == element_type::ARRAY) {
      for (const auto part : simdjson::dom::array(node)) self(self, active, part);
    } else if (node.type() == element_type::OBJECT) {
      for (const auto member : simdjson::dom::object(node)) {
        if (member.key == "@base") {
          active.base = member.value.type() == element_type::STRING;
        } else if (!member.key.starts_with('@')) {
          NestedTerm term;
          if (member.value.type() == element_type::OBJECT) {
            std::string_view type;
            if (member.value.at_key("@type").get_string().get(type) == simdjson::SUCCESS) {
              term.iri = type == "@id";
              term.json = type == "@json";
            }
            simdjson::dom::element scoped;
            if (member.value.at_key("@context").get(scoped) == simdjson::SUCCESS) term.scoped = scoped;
            // "@set" and "@list" say how many values there are, and not that they have keys.
            const auto says = [&](std::string_view kind) {
              simdjson::dom::element container;
              if (member.value.at_key("@container").get(container) != simdjson::SUCCESS) return false;
              std::string_view one;
              if (container.get_string().get(one) == simdjson::SUCCESS) return one == kind;
              if (container.type() != element_type::ARRAY) return false;
              for (const auto part : simdjson::dom::array(container)) {
                if (part.get_string().get(one) == simdjson::SUCCESS && one == kind) return true;
              }
              return false;
            };
            term.by_language = says("@language");
            term.keyed = says("@index") || says("@id") || says("@type");
          }
          active.terms.insert_or_assign(std::string(member.key), term);
        }
      }
    }
  };
  if (context) {
    const simdjson::padded_string padded(context->json);
    ARROW_RETURN_NOT_OK(detail::ParseJson(context_parser, padded, "The JSON-LD context", &context_document));
    apply_context(apply_context, nested_context, context_document);
  }
  const auto find_term = [](const NestedContext& active, std::string_view name) -> const NestedTerm* {
    for (const NestedContext* current = &active; current != nullptr; current = current->parent) {
      const auto found = current->terms.find(name);
      if (found != current->terms.end()) return &found->second;
    }
    return nullptr;
  };
  std::map<std::pair<const NestedContext*, const NestedTerm*>, NestedContext> scoped_contexts;
  const auto scoped_context = [&](const NestedContext& active, const NestedTerm& term) -> const NestedContext& {
    auto [found, inserted] = scoped_contexts.try_emplace({&active, &term});
    if (inserted) {
      found->second.parent = &active;
      found->second.base = active.base;
      apply_context(apply_context, found->second, *term.scoped);
    }
    return found->second;
  };
  const auto validate_nested = [&](const auto& self, simdjson::dom::element node, const NestedContext& active,
                                   bool iri_value, std::string_view field) -> arrow::Status {
    using simdjson::dom::element_type;
    if (node.type() == element_type::STRING && iri_value && !active.base) {
      const std::string_view text(node);
      if (!detail::IsNodeName(text)) {
        return arrow::Status::Invalid("Row ", written, " of the table has '", text.substr(0, 64), "' in field '", field,
                                      "', which the context reads as an IRI (\"@type\": \"@id\"): an absolute IRI (https://example.org/7) or a blank node label (_:b0) belongs there");
      }
    } else if (node.type() == element_type::ARRAY) {
      for (const auto item : simdjson::dom::array(node)) ARROW_RETURN_NOT_OK(self(self, item, active, iri_value, field));
    } else if (node.type() == element_type::OBJECT) {
      for (const auto member : simdjson::dom::object(node)) {
        const auto* term = find_term(active, member.key);
        if (term == nullptr) {
          ARROW_RETURN_NOT_OK(self(self, member.value, active, false, member.key));
          continue;
        }
        if (term->json || term->by_language) continue;
        const NestedContext& inside = term->scoped ? scoped_context(active, *term) : active;
        if (term->keyed && member.value.type() == element_type::OBJECT) {  // what is under the keys, and not the keys
          for (const auto entry : simdjson::dom::object(member.value)) ARROW_RETURN_NOT_OK(self(self, entry.value, inside, term->iri, member.key));
          continue;
        }
        ARROW_RETURN_NOT_OK(self(self, member.value, inside, term->iri, member.key));
      }
    }
    return arrow::Status::OK();
  };
  // Writes the IRI that a template gave, if it can name something.
  const auto write_iri = [&]() -> arrow::Status {
    if (!detail::IsNodeName(iri) && !has_base) {
      return arrow::Status::Invalid("Row ", written, " of the table has '", iri.substr(0, 64),
                                    "' as an @id, where an absolute IRI (https://example.org/7) or a blank node label (_:b0) belongs");
    }
    w.WriteRaw("\"@id\":");
    w.WriteJsonString(iri);
    return arrow::Status::OK();
  };
  // A reference to what the cell names, or null when it names nothing.
  const auto write_reference = [&](const arrow::Array& array, int64_t row, const Rfc6570Template& reference) -> arrow::Status {
    ARROW_ASSIGN_OR_RAISE(const auto text, detail::CellText(array, row, scratch));
    if (!text) {
      w.WriteNull();
      return arrow::Status::OK();
    }
    if (!detail::HasRoom(w, cells.max_bytes, text->size())) return detail::NoRoom(cells.max_bytes);
    iri.clear();
    reference.ExpandSingle(*text, iri);
    w.WriteByte('{');
    ARROW_RETURN_NOT_OK(write_iri());
    w.WriteByte('}');
    return arrow::Status::OK();
  };
  const auto write_row = [&](const arrow::RecordBatch& batch, int64_t row) -> arrow::Status {
    bool first = true;
    const auto next = [&] {
      if (!std::exchange(first, false)) w.WriteByte(',');
    };
    w.WriteByte('{');
    if (subject) {
      bool named = true;
      size_t length = 0;
      for (size_t v = 0; v < subject_columns.size() && named; ++v) {
        ARROW_ASSIGN_OR_RAISE(const auto text, detail::CellText(*batch.column(subject_columns[v]), row, scratches[v]));
        named = text.has_value();
        if (named) length += (values[v] = *text).size();
      }
      if (named) {
        if (!detail::HasRoom(w, cells.max_bytes, length)) return detail::NoRoom(cells.max_bytes);
        iri.clear();
        subject->ExpandIndexed(values, iri);
        next();
        ARROW_RETURN_NOT_OK(write_iri());
      }
    }
    if (type) {
      next();
      w.WriteRaw("\"@type\":");
      w.WriteJsonString(*type);
    }
    for (int c = 0; c < batch.num_columns(); ++c) {
      const auto cell = detail::Resolve(*batch.column(c), row);
      if (cell.array == nullptr) continue;
      next();
      w.WriteRaw(headers[static_cast<size_t>(c)]);
      const auto& reference = references[static_cast<size_t>(c)];
      // A term can have a context of its own, and that a base: then a relative value is a name all the same.
      const auto* own = terms.iris[static_cast<size_t>(c)] ? find_term(nested_context, keys[static_cast<size_t>(c)]) : nullptr;
      const bool based = has_base || (own != nullptr && own->scoped && scoped_context(nested_context, *own).base);
      if (!reference && terms.iris[static_cast<size_t>(c)] && !based) {
        // The context reads these values as IRIs. A reader drops the statement of one that is none, and says nothing.
        // That is said of what is written as a text: a struct is a node of its own, and a number stays a number.
        const auto items = detail::ListItems(*cell.array, cell.row);
        // A list can say that it has more items than there are bytes for, at no cost to itself. The writer refuses such a
        // one below, and nothing is looked at here that it would not write.
        size_t validation_bytes = items ? static_cast<size_t>(items->length()) : 0;
        if (!detail::HasRoom(w, cells.max_bytes, validation_bytes)) return detail::NoRoom(cells.max_bytes);
        for (int64_t k = 0; k < (items ? items->length() : 1); ++k) {
          const auto one = items ? detail::Resolve(*items, k) : cell;
          if (one.array == nullptr) continue;
          std::string_view text;
          if (detail::IsText(*one.array->type())) {
            text = detail::TextView(*one.array, one.row);
          } else if (arrow::is_nested(one.array->type()->id())) {
            continue;  // the next item may be a text all the same, in a list of unions
          } else {  // a date or a UUID is written as a text, and a number is not
            // Within what the document has left, as the writer below: bytes of any length are written as a text too.
            FastJsonWriter value(32);
            if (!detail::HasRoom(w, cells.max_bytes, validation_bytes)) return detail::NoRoom(cells.max_bytes);
            JsonValueOptions remaining = cells;
            remaining.max_bytes -= w.size() + validation_bytes;
            remaining.not_finite = nullptr;
            ARROW_RETURN_NOT_OK(WriteJsonValue(*one.array, one.row, value, remaining));
            if (!detail::HasRoom(value, remaining.max_bytes, 0)) return detail::NoRoom(cells.max_bytes);
            scratch = value.Finish();
            if (scratch.size() < 2 || scratch.front() != '"') continue;
            text = std::string_view(scratch).substr(1, scratch.size() - 2);
          }
          if (!detail::HasRoom(w, cells.max_bytes, validation_bytes) ||
              text.size() > cells.max_bytes - w.size() - validation_bytes) {
            return detail::NoRoom(cells.max_bytes);
          }
          validation_bytes += text.size();
          if (detail::IsNodeName(text)) continue;
          return arrow::Status::Invalid("Row ", written, " of the table has '", text.substr(0, 64), "' in column '", keys[static_cast<size_t>(c)],
                                        "', which the context reads as an IRI (\"@type\": \"@id\"): an absolute IRI (https://example.org/7) or a blank node label (_:b0) belongs there");
        }
      }
      if (!reference) {
        // Where the context written here cannot say the datatype, each value says its own: that of a union depends on
        // the row, and a column named "urn" has no term. With a context of the table's own, only a number does that JSON
        // has to write as text.
        const std::string datatype = detail::JsonLdType(*cell.array->type());
        const std::string_view not_finite_text = detail::NotFiniteText(*cell.array, cell.row);
        const bool says_type = context ? !not_finite_text.empty() : datatype != types[static_cast<size_t>(c)];
        if (says_type) {
          w.WriteRaw("{\"@type\":");
          w.WriteJsonString(datatype);
          w.WriteRaw(",\"@value\":");
        }
        if (not_finite_text.empty()) {
          if (context && arrow::is_nested(cell.array->type()->id())) {
            if (!detail::HasRoom(w, cells.max_bytes, 0)) return detail::NoRoom(cells.max_bytes);
            JsonValueOptions remaining = cells;
            remaining.max_bytes -= w.size();
            FastJsonWriter value(32);
            ARROW_RETURN_NOT_OK(WriteJsonValue(*cell.array, cell.row, value, remaining));
            if (!detail::HasRoom(value, remaining.max_bytes, 0)) return detail::NoRoom(cells.max_bytes);
            const std::string json = value.Finish();
            const auto* term = find_term(nested_context, keys[static_cast<size_t>(c)]);
            if (term == nullptr || (!term->json && !term->by_language)) {
              simdjson::dom::parser value_parser;
              simdjson::dom::element document;
              const simdjson::padded_string padded(json);
              ARROW_RETURN_NOT_OK(detail::ParseJson(value_parser, padded, "The JSON value", &document));
              const NestedContext& inside = term != nullptr && term->scoped ? scoped_context(nested_context, *term) : nested_context;
              if (term != nullptr && term->keyed && document.type() == simdjson::dom::element_type::OBJECT) {
                // What is under the keys is what the term says of its values: IRIs, if it reads them as such.
                for (const auto entry : simdjson::dom::object(document)) {
                  ARROW_RETURN_NOT_OK(validate_nested(validate_nested, entry.value, inside, term->iri, keys[static_cast<size_t>(c)]));
                }
              } else {
                ARROW_RETURN_NOT_OK(validate_nested(validate_nested, document, inside, false, {}));
              }
            }
            w.WriteRaw(json);
          } else {
            ARROW_RETURN_NOT_OK(WriteJsonValue(*cell.array, cell.row, w, cells));
          }
        } else {
          w.WriteJsonString(not_finite_text);
        }
        if (says_type) w.WriteByte('}');
      } else if (const auto items = detail::ListItems(*cell.array, cell.row)) {
        w.WriteByte('[');
        for (int64_t k = 0; k < items->length(); ++k) {
          if (k > 0) w.WriteByte(',');
          if (!detail::HasRoom(w, cells.max_bytes, 0)) return detail::NoRoom(cells.max_bytes);
          ARROW_RETURN_NOT_OK(write_reference(*items, k, *reference));
        }
        w.WriteByte(']');
      } else {
        ARROW_RETURN_NOT_OK(write_reference(*cell.array, cell.row, *reference));
      }
    }
    w.WriteByte('}');
    return detail::HasRoom(w, cells.max_bytes, 0) ? arrow::Status::OK() : detail::NoRoom(cells.max_bytes);
  };

  bool full = false;
  for (const auto& batch : batches) {
    for (int64_t row = 0; row < batch->num_rows() && written < options.max_rows && !full; ++row) {
      const size_t before = w.size();
      const int64_t not_finite_before = not_finite;
      if (written > 0) w.WriteByte(',');
      const arrow::Status status = write_row(*batch, row);
      if (status.ok()) {
        ++written;
        continue;
      }
      if (!status.IsCapacityError()) return status;
      if (written == 0) {
        return arrow::Status::CapacityError("The first row alone does not fit: a document may have ", options.max_bytes, " bytes here, and the context takes ", head, " of them");
      }
      w.Truncate(before);  // this row does not fit, and is left out whole
      not_finite = not_finite_before;
      full = true;
    }
    if (full || written >= options.max_rows) break;
  }
  w.WriteRaw(kEnd);
  if (report != nullptr) *report = {written, full, not_finite};
  return w.Finish();
}

/// Every row of one batch.
inline arrow::Result<std::string> DecodeFramedEntities(const arrow::RecordBatch& batch, DecodeOptions options = {}) {
  options.max_rows = batch.num_rows();
  return DecodeFramedEntities(*batch.schema(), {batch.Slice(0)}, options);
}

// ---------------------------------------------------------------------------------------- RDF quads

/// One RDF statement, as views of the columns it came from.
struct RdfQuadView {
  std::string_view subject;    // an IRI, or a blank node label such as "_:b0"
  std::string_view predicate;  // an IRI
  std::string_view object;     // an IRI or blank node label; for a literal, its text
  std::string_view datatype;   // for a literal: its datatype IRI. Empty means xsd:string
  std::string_view language;   // for a literal: its language tag, if it has one
  std::string_view graph;      // the graph's name. Empty for the default graph
  bool object_is_literal = false;
};

/// Appends the statements of an rdf_quads batch to `out`, at most `max_quads` of them. A row that is refused is named by its
/// place in the table: the batches before this one have given a statement for each of theirs.
///
/// The batch has text columns named `subject`, `predicate` and `object`, plain or dictionary-encoded, and
/// may have `object_datatype`, `object_language` and `graph`. An object is a literal when its row has a
/// datatype or a language, and names a resource when it has neither. A null graph is the default graph.
///
/// Every term is checked to be what RDF has in its place: an IRI with its scheme, or for a subject, an
/// object or a graph a blank node label. JSON-LD readers drop a statement with anything else, and some
/// terms ("@type" as a predicate) make them refuse the whole document.
///
/// Nothing is copied: each view points into the batch, which has to stay alive while the views are used.
/// With dictionary-encoded columns every IRI is stored once, and a view is that one copy.
inline arrow::Status DecodeRdfQuads(const arrow::RecordBatch& batch, std::vector<RdfQuadView>* out,
                                    int64_t max_quads = std::numeric_limits<int64_t>::max()) {
  const auto column = [&](const char* name, bool required) -> arrow::Result<const arrow::Array*> {
    const auto places = batch.schema()->GetAllFieldIndices(name);
    if (places.size() > 1) return arrow::Status::Invalid("The rdf_quads table has ", places.size(), " columns named '", name, "'");
    if (places.empty()) {
      if (required) return arrow::Status::Invalid("An rdf_quads table needs a column named '", name, "'");
      return nullptr;
    }
    const auto found = batch.column(places[0]);
    if (!detail::IsText(*found->type())) return arrow::Status::Invalid("The rdf_quads column '", name, "' must be text, plain or dictionary-encoded");
    return found.get();
  };
  ARROW_ASSIGN_OR_RAISE(const auto subject, column("subject", true));
  ARROW_ASSIGN_OR_RAISE(const auto predicate, column("predicate", true));
  ARROW_ASSIGN_OR_RAISE(const auto object, column("object", true));
  ARROW_ASSIGN_OR_RAISE(const auto datatype, column("object_datatype", false));
  ARROW_ASSIGN_OR_RAISE(const auto language, column("object_language", false));
  ARROW_ASSIGN_OR_RAISE(const auto graph, column("graph", false));
  // The text of a cell, if there is one: a null can also be in the dictionary of a column.
  const auto text = [](const arrow::Array* terms, int64_t row, std::string_view* term) {
    if (terms == nullptr) return false;
    const detail::Cell cell = detail::Resolve(*terms, row);
    if (cell.array != nullptr) *term = detail::TextView(*cell.array, cell.row);
    return cell.array != nullptr;
  };
  for (int64_t row = 0; row < batch.num_rows() && static_cast<int64_t>(out->size()) < max_quads; ++row) {
    RdfQuadView quad;
    if (!text(subject, row, &quad.subject) || !text(predicate, row, &quad.predicate) || !text(object, row, &quad.object)) {
      return arrow::Status::Invalid("Row ", out->size(), " of the rdf_quads table has no subject, predicate or object");
    }
    if (text(datatype, row, &quad.datatype)) {
      quad.object_is_literal = true;
      if (quad.datatype == kXsdString) quad.datatype = {};
    }
    if (text(language, row, &quad.language)) quad.object_is_literal = true;
    (void)text(graph, row, &quad.graph);
    const auto check = [&](std::string_view term, const char* what, bool or_label) {
      if (detail::IsAbsoluteIri(term) || (or_label && detail::IsBlankNodeLabel(term))) return arrow::Status::OK();
      return arrow::Status::Invalid("Row ", out->size(), " of the rdf_quads table has '", term.substr(0, 64), "' as its ", what, ", where ",
                                    or_label ? "an absolute IRI or a blank node label (_:b0)" : "an absolute IRI", " belongs");
    };
    ARROW_RETURN_NOT_OK(check(quad.subject, "subject", true));
    ARROW_RETURN_NOT_OK(check(quad.predicate, "predicate", false));
    if (!quad.object_is_literal) ARROW_RETURN_NOT_OK(check(quad.object, "object", true));
    if (!quad.datatype.empty()) ARROW_RETURN_NOT_OK(check(quad.datatype, "object_datatype", false));
    if (!quad.graph.empty()) ARROW_RETURN_NOT_OK(check(quad.graph, "graph", true));
    if (!quad.language.empty() && !detail::IsLanguageTag(quad.language)) {
      return arrow::Status::Invalid("Row ", out->size(), " of the rdf_quads table has '", quad.language.substr(0, 64),
                                    "' as its object_language, where a language tag (en, en-US) belongs");
    }
    out->push_back(quad);
  }
  return arrow::Status::OK();
}

namespace detail {

struct QuadGraph {
  std::string_view name;
  size_t begin, end;  // in the sorted order
  bool written = false;
};

inline void WriteQuadObject(const RdfQuadView& quad, FastJsonWriter& w) {
  if (!quad.object_is_literal) {
    w.WriteRaw("{\"@id\":");
    w.WriteJsonString(quad.object);
  } else {
    w.WriteRaw("{\"@value\":");
    w.WriteJsonString(quad.object);
    if (!quad.language.empty()) {
      w.WriteRaw(",\"@language\":");
      w.WriteJsonString(quad.language);
    } else if (!quad.datatype.empty()) {
      w.WriteRaw(",\"@type\":");
      w.WriteJsonString(quad.datatype);
    }
  }
  w.WriteByte('}');
}

/// The nodes of one graph. In the default graph, a node that names a graph also carries that graph.
/// False if it stopped because the document got longer than `budget`.
inline bool WriteQuadNodes(std::span<const RdfQuadView> quads, const std::vector<uint32_t>& order, size_t begin, size_t end,
                           std::vector<QuadGraph>* named, FastJsonWriter& w, size_t budget) {
  for (size_t i = begin; i < end;) {
    const std::string_view subject = quads[order[i]].subject;
    size_t stop = i;
    while (stop < end && quads[order[stop]].subject == subject) ++stop;
    if (!HasRoom(w, budget, subject.size())) return false;
    if (i > begin) w.WriteByte(',');
    w.WriteRaw("{\"@id\":");
    w.WriteJsonString(subject);
    for (size_t k = i; k < stop;) {
      const std::string_view predicate = quads[order[k]].predicate;
      size_t last = k;
      while (last < stop && quads[order[last]].predicate == predicate) ++last;
      if (predicate == kRdfType) {  // resources first, by the sort: those are the node's types
        size_t types = k;
        while (types < last && !quads[order[types]].object_is_literal) ++types;
        if (types > k) {
          w.WriteRaw(",\"@type\":[");
          for (size_t t = k; t < types; ++t) {
            if (!HasRoom(w, budget, quads[order[t]].object.size())) return false;
            if (t > k) w.WriteByte(',');
            w.WriteJsonString(quads[order[t]].object);
          }
          w.WriteByte(']');
        }
        k = types;
        if (k == last) continue;
      }
      if (!HasRoom(w, budget, predicate.size())) return false;
      w.WriteByte(',');
      w.WriteKey(predicate);
      w.WriteByte('[');
      for (size_t v = k; v < last; ++v) {
        if (!HasRoom(w, budget, quads[order[v]].object.size())) return false;
        if (v > k) w.WriteByte(',');
        WriteQuadObject(quads[order[v]], w);
      }
      w.WriteByte(']');
      k = last;
    }
    if (named != nullptr) {
      const auto graph = std::lower_bound(named->begin(), named->end(), subject, [](const QuadGraph& g, std::string_view name) { return g.name < name; });
      if (graph != named->end() && graph->name == subject) {
        w.WriteRaw(",\"@graph\":[");
        if (!WriteQuadNodes(quads, order, graph->begin, graph->end, nullptr, w, budget)) return false;
        w.WriteByte(']');
        graph->written = true;
      }
    }
    w.WriteByte('}');
    i = stop;
  }
  return true;
}

}  // namespace detail

/// Statements as a JSON-LD document in expanded form: a list of nodes, each with its types and, per
/// predicate, its values. A named graph is a node that carries the graph's own nodes under @graph.
///
/// The statements are grouped by sorting one list of row numbers; no statement is copied. A statement
/// given twice is written once. rdf:first/rdf:rest chains stay as they are; they are not folded into @list.
///
/// With a `budget`, writing stops soon after the document has become longer than that, and the answer is
/// false: what `w` then holds is not a document.
inline bool QuadsToExpandedJsonLd(std::span<const RdfQuadView> quads, FastJsonWriter& w, size_t budget = std::numeric_limits<size_t>::max()) {
  std::vector<uint32_t> order(quads.size());
  std::iota(order.begin(), order.end(), uint32_t{0});
  const auto key = [&](uint32_t i) {
    const RdfQuadView& q = quads[i];
    return std::tie(q.graph, q.subject, q.predicate, q.object_is_literal, q.object, q.datatype, q.language);
  };
  std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) { return key(a) < key(b); });
  order.erase(std::unique(order.begin(), order.end(), [&](uint32_t a, uint32_t b) { return key(a) == key(b); }), order.end());

  std::vector<detail::QuadGraph> named;
  size_t default_end = 0;
  for (size_t i = 0; i < order.size();) {
    const std::string_view graph = quads[order[i]].graph;
    size_t stop = i;
    while (stop < order.size() && quads[order[stop]].graph == graph) ++stop;
    if (graph.empty()) {
      default_end = stop;
    } else {
      named.push_back({graph, i, stop});
    }
    i = stop;
  }
  w.WriteByte('[');
  if (!detail::WriteQuadNodes(quads, order, 0, default_end, &named, w, budget)) return false;
  bool first = default_end == 0;
  for (const auto& graph : named) {
    if (graph.written) continue;
    if (!detail::HasRoom(w, budget, graph.name.size())) return false;
    if (!std::exchange(first, false)) w.WriteByte(',');
    w.WriteRaw("{\"@id\":");
    w.WriteJsonString(graph.name);
    w.WriteRaw(",\"@graph\":[");
    if (!detail::WriteQuadNodes(quads, order, graph.begin, graph.end, nullptr, w, budget)) return false;
    w.WriteRaw("]}");
  }
  w.WriteByte(']');
  return w.size() <= budget;
}

// ---------------------------------------------------------------------------------------- either layout

/// The start of a table as JSON-LD text, in the layout its schema metadata names.
inline arrow::Result<std::string> DecodeJsonLd(const arrow::Schema& schema, const std::vector<std::shared_ptr<arrow::RecordBatch>>& batches,
                                               const DecodeOptions& options = {}, DecodeReport* report = nullptr) {
  const auto layout = detail::FindMetadata(schema.metadata(), kMetaLayout);
  if (!layout || *layout == kLayoutFramedEntities) return DecodeFramedEntities(schema, batches, options, report);
  if (*layout != kLayoutRdfQuads) return arrow::Status::Invalid("Unknown jsonld:layout '", *layout, "'. It is framed_entities or rdf_quads.");
  std::vector<RdfQuadView> quads;
  for (const auto& batch : batches) {
    if (static_cast<int64_t>(quads.size()) >= options.max_rows) break;
    ARROW_RETURN_NOT_OK(DecodeRdfQuads(*batch, &quads, options.max_rows));
  }
  // The document is measured as it is written: a term can be several times as long in JSON as in the
  // table, and a subject that many statements share is written once. Adding a statement never makes the
  // document shorter, so the longest run of statements that fits can be searched for.
  const auto written = [&](size_t count) -> std::optional<std::string> {
    FastJsonWriter w(std::min<size_t>(count * 96 + 16, size_t{1} << 20));
    if (!QuadsToExpandedJsonLd(std::span<const RdfQuadView>(quads.data(), count), w, options.max_bytes)) return std::nullopt;
    return w.Finish();
  };
  size_t fit = quads.size();
  std::optional<std::string> document = written(fit);
  if (!document) {
    size_t too_many = fit;
    fit = 0;
    for (size_t count = 1; count < too_many; count *= 2) {  // doubling, so that little more than what fits is ever written
      if (auto shorter = written(count)) {
        fit = count;
        document = std::move(shorter);
      } else {
        too_many = count;
      }
    }
    while (too_many - fit > 1) {
      const size_t middle = fit + (too_many - fit) / 2;
      if (auto shorter = written(middle)) {
        fit = middle;
        document = std::move(shorter);
      } else {
        too_many = middle;
      }
    }
    if (fit == 0) {
      return arrow::Status::CapacityError("The first statement alone is more than the ", options.max_bytes, " bytes of JSON-LD a document may be here");
    }
  }
  if (report != nullptr) *report = {static_cast<int64_t>(fit), fit < quads.size()};
  return std::move(*document);
}

}  // namespace mcp::jsonld_arrow
