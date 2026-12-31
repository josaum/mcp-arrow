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
//                              properties under kDefaultVocab.
//     jsonld:context_sha256    The SHA-256 of that context in canonical form (see CanonicalJson). When it
//                              is there, a context that does not match is refused.
//     jsonld:type              framed_entities. The @type of every row.
//
//   and on a field:
//
//     jsonld:iri_template      A template with one variable. The column holds what the variable stands
//                              for ("pet-nutrition"), and reads as a reference to the expanded IRI.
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
#include <arrow/util/float16.h>
#include <openssl/evp.h>

#include <algorithm>
#include <array>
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

  void WriteRaw(std::string_view json) { out_.append(json); }
  void WriteByte(char c) { out_.push_back(c); }
  void WriteNull() { out_.append("null"); }
  void WriteBool(bool value) { out_.append(value ? "true" : "false"); }

  void WriteInt64(int64_t value) { WriteNumber(value); }
  void WriteUint64(uint64_t value) { WriteNumber(value); }

  /// The shortest text that reads back as the same double. JSON has no NaN or infinity: they become null.
  void WriteDouble(double value) {
    if (!std::isfinite(value)) return WriteNull();
    WriteNumber(value);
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
  /// Takes back everything written after the first `size` bytes.
  void Truncate(size_t size) { out_.resize(std::min(size, out_.size())); }
  [[nodiscard]] std::string Finish() { return std::move(out_); }

 private:
  template <typename T>
  void WriteNumber(T value) {
    char buffer[32];
    const auto end = std::to_chars(buffer, buffer + sizeof(buffer), value).ptr;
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
  /// Values nested deeper than this are written as the string "...".
  int max_depth = 32;
  /// Write the names of struct fields and the keys of maps so that none can be read as a JSON-LD keyword:
  /// see LooksLikeKeyword. For values that become part of a JSON-LD document.
  bool escape_keywords = false;
};

/// True for a name that a JSON-LD document must not use for data: "@" and what follows, after any number
/// of "_". JSON-LD reads a key that starts with "@" as one of its own words wherever the key is - @context
/// makes every reader fetch what it names, @id and @type say what a node is - so such a name is written
/// with "_" in front. Names that already look like that get one more "_" too, and so no two names become one.
inline bool LooksLikeKeyword(std::string_view name) {
  const size_t at = name.find_first_not_of('_');
  return at != std::string_view::npos && name[at] == '@';
}

namespace detail {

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

inline void WriteText(std::string_view text, FastJsonWriter& w, const JsonValueOptions& options) {
  if (text.size() <= options.max_string_bytes) return w.WriteJsonString(text);
  size_t cut = options.max_string_bytes;
  while (cut > 0 && (static_cast<unsigned char>(text[cut]) & 0xC0) == 0x80) --cut;  // back to a character start
  w.WriteByte('"');
  w.AppendEscaped(text.substr(0, cut));
  w.WriteRaw("...\"");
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

}  // namespace detail

/// Row `i` of `array` as one JSON value.
///
/// Numbers, booleans and text stay what they are. Integers beyond 2^53 become strings, as do decimals,
/// dates and times, so no reader loses digits. Bytes become base64. Lists, structs and maps keep their shape.
inline arrow::Status WriteJsonValue(const arrow::Array& array, int64_t i, FastJsonWriter& w,
                                    const JsonValueOptions& options = {}, int depth = 0) {
  using arrow::Type;
  if (array.IsNull(i)) {
    w.WriteNull();
    return arrow::Status::OK();
  }
  if (depth > options.max_depth) {
    w.WriteRaw("\"...\"");
    return arrow::Status::OK();
  }
  const auto write_list = [&](const std::shared_ptr<arrow::Array>& items) -> arrow::Status {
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
  };
  switch (array.type_id()) {
    case Type::NA: w.WriteNull(); break;
    case Type::BOOL: w.WriteBool(static_cast<const arrow::BooleanArray&>(array).Value(i)); break;
    case Type::INT8: detail::WriteInteger<arrow::Int8Array>(array, i, w); break;
    case Type::INT16: detail::WriteInteger<arrow::Int16Array>(array, i, w); break;
    case Type::INT32: detail::WriteInteger<arrow::Int32Array>(array, i, w); break;
    case Type::INT64: detail::WriteInteger<arrow::Int64Array>(array, i, w); break;
    case Type::UINT8: detail::WriteInteger<arrow::UInt8Array>(array, i, w); break;
    case Type::UINT16: detail::WriteInteger<arrow::UInt16Array>(array, i, w); break;
    case Type::UINT32: detail::WriteInteger<arrow::UInt32Array>(array, i, w); break;
    case Type::UINT64: detail::WriteInteger<arrow::UInt64Array>(array, i, w); break;
    case Type::HALF_FLOAT:
      w.WriteDouble(arrow::util::Float16::FromBits(static_cast<const arrow::HalfFloatArray&>(array).Value(i)).ToDouble());
      break;
    case Type::FLOAT: w.WriteDouble(static_cast<const arrow::FloatArray&>(array).Value(i)); break;
    case Type::DOUBLE: w.WriteDouble(static_cast<const arrow::DoubleArray&>(array).Value(i)); break;
    case Type::STRING:
      detail::WriteText(static_cast<const arrow::StringArray&>(array).GetView(i), w, options);
      break;
    case Type::LARGE_STRING:
      detail::WriteText(static_cast<const arrow::LargeStringArray&>(array).GetView(i), w, options);
      break;
    case Type::STRING_VIEW:
      detail::WriteText(static_cast<const arrow::StringViewArray&>(array).GetView(i), w, options);
      break;
    case Type::BINARY:
      detail::WriteText(arrow::util::base64_encode(static_cast<const arrow::BinaryArray&>(array).GetView(i)), w, options);
      break;
    case Type::LARGE_BINARY:
      detail::WriteText(arrow::util::base64_encode(static_cast<const arrow::LargeBinaryArray&>(array).GetView(i)), w, options);
      break;
    case Type::BINARY_VIEW:
      detail::WriteText(arrow::util::base64_encode(static_cast<const arrow::BinaryViewArray&>(array).GetView(i)), w, options);
      break;
    case Type::FIXED_SIZE_BINARY:
      detail::WriteText(arrow::util::base64_encode(static_cast<const arrow::FixedSizeBinaryArray&>(array).GetView(i)), w, options);
      break;
    case Type::LIST: return write_list(static_cast<const arrow::ListArray&>(array).value_slice(i));
    case Type::LARGE_LIST: return write_list(static_cast<const arrow::LargeListArray&>(array).value_slice(i));
    case Type::FIXED_SIZE_LIST: return write_list(static_cast<const arrow::FixedSizeListArray&>(array).value_slice(i));
    case Type::LIST_VIEW: return write_list(static_cast<const arrow::ListViewArray&>(array).value_slice(i));
    case Type::LARGE_LIST_VIEW: return write_list(static_cast<const arrow::LargeListViewArray&>(array).value_slice(i));
    case Type::MAP: {
      // An object when the keys are text; otherwise a list of {"key", "value"} pairs.
      const auto entries = std::static_pointer_cast<arrow::StructArray>(static_cast<const arrow::MapArray&>(array).value_slice(i));
      const auto keys = entries->field(0), values = entries->field(1);
      const bool text_keys = arrow::is_base_binary_like(keys->type_id()) && arrow::is_string(keys->type_id());
      if (entries->length() > options.max_list_items) {
        w.WriteJsonString("{" + std::to_string(entries->length()) + " entries}");
        break;
      }
      w.WriteByte(text_keys ? '{' : '[');
      for (int64_t k = 0; k < entries->length(); ++k) {
        if (k > 0) w.WriteByte(',');
        if (text_keys) {
          detail::WriteMemberName(keys->type_id() == Type::STRING ? static_cast<const arrow::StringArray&>(*keys).GetView(k)
                                                                  : static_cast<const arrow::LargeStringArray&>(*keys).GetView(k),
                                  w, options);
          ARROW_RETURN_NOT_OK(WriteJsonValue(*values, k, w, options, depth + 1));
        } else {
          w.WriteRaw("{\"key\":");
          ARROW_RETURN_NOT_OK(WriteJsonValue(*keys, k, w, options, depth + 1));
          w.WriteRaw(",\"value\":");
          ARROW_RETURN_NOT_OK(WriteJsonValue(*values, k, w, options, depth + 1));
          w.WriteByte('}');
        }
      }
      w.WriteByte(text_keys ? '}' : ']');
      break;
    }
    case Type::STRUCT: {
      const auto& record = static_cast<const arrow::StructArray&>(array);
      w.WriteByte('{');
      for (int f = 0; f < record.num_fields(); ++f) {
        if (f > 0) w.WriteByte(',');
        detail::WriteMemberName(record.struct_type()->field(f)->name(), w, options);
        ARROW_RETURN_NOT_OK(WriteJsonValue(*record.field(f), i, w, options, depth + 1));
      }
      w.WriteByte('}');
      break;
    }
    case Type::DICTIONARY: {
      const auto& coded = static_cast<const arrow::DictionaryArray&>(array);
      return WriteJsonValue(*coded.dictionary(), coded.GetValueIndex(i), w, options, depth);
    }
    case Type::EXTENSION:
      return WriteJsonValue(*static_cast<const arrow::ExtensionArray&>(array).storage(), i, w, options, depth);
    default: {
      // Decimals, dates, times, timestamps, durations, intervals, unions and run-end encoded values:
      // Arrow's own text for the value, which keeps every digit.
      ARROW_ASSIGN_OR_RAISE(auto scalar, array.GetScalar(i));
      std::string text = scalar->ToString();
      if (array.type_id() == Type::TIMESTAMP) {
        if (const auto space = text.find(' '); space != std::string::npos) text[space] = 'T';  // ISO 8601
      }
      detail::WriteText(text, w, options);
    }
  }
  return arrow::Status::OK();
}

/// Names for a schema's columns that are safe as the keys of one JSON object: a repeated name gets a
/// number ("id", "id_2"), as SQL joins often select the same name twice.
inline std::vector<std::string> UniqueFieldNames(const arrow::Schema& schema) {
  std::vector<std::string> names;
  std::unordered_map<std::string, int> seen;
  for (const auto& field : schema.fields()) {
    std::string name = field->name();
    for (int n = ++seen[name]; n > 1;) {
      std::string next = field->name() + "_" + std::to_string(n);
      if (seen.find(next) == seen.end()) {
        name = std::move(next);
        ++seen[name];
        break;
      }
      ++n;
    }
    names.push_back(std::move(name));
  }
  return names;
}

/// Row `row` of `batch` as a JSON object. `names` comes from UniqueFieldNames.
inline arrow::Status WriteJsonRow(const arrow::RecordBatch& batch, int64_t row, const std::vector<std::string>& names,
                                  FastJsonWriter& w, const JsonValueOptions& options = {}) {
  w.WriteByte('{');
  for (int c = 0; c < batch.num_columns(); ++c) {
    if (c > 0) w.WriteByte(',');
    w.WriteKey(names[c]);
    ARROW_RETURN_NOT_OK(WriteJsonValue(*batch.column(c), row, w, options));
  }
  w.WriteByte('}');
  return arrow::Status::OK();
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

inline std::optional<std::string> FindMetadata(const std::shared_ptr<const arrow::KeyValueMetadata>& metadata, std::string_view key) {
  if (!metadata) return std::nullopt;
  const int index = metadata->FindKey(std::string(key));
  return index < 0 ? std::nullopt : std::optional<std::string>(metadata->value(index));
}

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

/// What a cell contributes to an IRI: text as it is, and everything else as JSON writes it, without
/// quotes. `scratch` holds the result when it is not a view of the column.
inline arrow::Result<std::string_view> CellText(const arrow::Array& column, int64_t row, std::string& scratch) {
  if (IsText(*column.type())) return TextView(column, row);
  FastJsonWriter w(32);
  ARROW_RETURN_NOT_OK(WriteJsonValue(column, row, w));
  scratch = w.Finish();
  std::string_view text = scratch;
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
/// A template works both ways. Expanding turns values into an IRI. Extracting turns an IRI back into
/// the values, so that a column can hold "pet-nutrition" in place of the whole address.
class Rfc6570Template {
 public:
  static arrow::Result<Rfc6570Template> Parse(std::string_view text) {
    Rfc6570Template parsed;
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
        parsed.parts_.push_back({std::string(literal), {}, '\0'});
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
        const std::string_view name = body.substr(0, comma);
        if (name.empty()) return arrow::Status::Invalid("URI template: an expression names no variable");
        for (const char c : name) {
          const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '.';
          if (!ok) {
            return arrow::Status::Invalid("URI template: '", std::string(name), "' is not a plain name (modifiers such as ':3' and '*' are not supported)");
          }
        }
        auto known = std::find(parsed.variables_.begin(), parsed.variables_.end(), name);
        if (known == parsed.variables_.end()) known = parsed.variables_.insert(known, std::string(name));
        part.variables.push_back(static_cast<uint32_t>(known - parsed.variables_.begin()));
        if (comma == std::string_view::npos) break;
        body.remove_prefix(comma + 1);
      }
      parsed.parts_.push_back(std::move(part));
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

  /// For a template with one variable.
  void ExpandSingle(std::string_view value, std::string& out) const { ExpandIndexed(std::span<const std::string_view>(&value, 1), out); }

  /// The values that expand to exactly `iri`, in values[i] for variables()[i]. False when there are
  /// none: the IRI does not have the template's shape, or it would not come back byte for byte (it has
  /// characters an expansion would escape, or escapes an expansion would not write).
  ///
  /// A value is a view of `iri` when it holds no percent-escape, and is decoded into `arena` otherwise.
  /// A template with two expressions side by side has no single answer, and never matches.
  bool ExtractIndexed(std::string_view iri, std::span<std::string_view> values, BumpArena& arena) const {
    if (values.size() < variables_.size()) return false;
    uint64_t seen = 0;  // a variable used twice has to stand for the same value both times
    if (variables_.size() > 64) return false;
    size_t at = 0;
    for (size_t p = 0; p < parts_.size(); ++p) {
      const Part& part = parts_[p];
      if (part.variables.empty()) {
        if (!iri.substr(at).starts_with(part.literal)) return false;
        at += part.literal.size();
        continue;
      }
      if (part.op == '#') {
        if (at >= iri.size() || iri[at] != '#') return false;
        ++at;
      }
      size_t end = iri.size();
      if (p + 1 < parts_.size()) {
        if (!parts_[p + 1].variables.empty()) return false;
        end = iri.find(parts_[p + 1].literal, at);
        if (end == std::string_view::npos) return false;
      }
      std::string_view run = iri.substr(at, end - at);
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
      at = end;
    }
    return at == iri.size();
  }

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

  /// RFC 6570 section 3.2.1: everything but unreserved characters is percent-encoded; the '+' and '#'
  /// operators also let reserved characters and existing percent-escapes through.
  static void AppendEncoded(std::string_view value, bool allow_reserved, std::string& out) {
    for (size_t i = 0; i < value.size(); ++i) {
      const auto c = static_cast<unsigned char>(value[i]);
      const uint8_t kind = detail::kUriClass[c];
      if (kind == detail::kUnreserved || (allow_reserved && (kind == detail::kReserved || IsEscape(value, i)))) {
        out.push_back(static_cast<char>(c));
      } else {
        out.push_back('%');
        out.push_back(detail::kUpperHex[c >> 4]);
        out.push_back(detail::kUpperHex[c & 15]);
      }
    }
  }

  /// The value whose encoding is exactly `piece`, if there is one.
  static bool Decode(std::string_view piece, bool allow_reserved, BumpArena& arena, std::string_view* value) {
    if (allow_reserved) {  // nothing was escaped by the expansion, so nothing is unescaped here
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

/// `json` in the canonical form of RFC 8785 (JCS): no white space, members sorted by key, numbers and
/// strings written one way. Two contexts that mean the same JSON have the same canonical form.
inline arrow::Result<std::string> CanonicalJson(std::string_view json) {
  simdjson::dom::parser parser;
  simdjson::dom::element document;
  const simdjson::padded_string padded(json);
  if (parser.parse(padded).get(document) != simdjson::SUCCESS) return arrow::Status::Invalid("Not valid JSON");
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
  if (parser.parse(padded).get(document) != simdjson::SUCCESS) return arrow::Status::Invalid("The JSON-LD context is not valid JSON");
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
  /// About how long the document may get. Whole rows are written while they fit; one that alone is longer is an error.
  size_t max_bytes = std::numeric_limits<size_t>::max();
};

/// What a decoder wrote.
struct DecodeReport {
  int64_t rows = 0;          // rows of the table that are in the document
  bool cut_by_size = false;  // it stopped at max_bytes, before max_rows
};

/// The first rows of a table as one JSON-LD 1.1 document: {"@context": ..., "@graph": [one node per row]}.
///
/// A row's @id comes from the subject template in the schema metadata. Without a template, or where a
/// column the template uses is null, the row is a blank node. Null cells are left out, since JSON-LD has
/// no null. A column with jsonld:iri_template reads as a reference: {"@id": "..."}.
///
/// Only the schema metadata speaks JSON-LD. The name of a column, of a struct field or of a map key is
/// data, at any depth, and one that looks like a keyword is written with a leading '_': see LooksLikeKeyword.
inline arrow::Result<std::string> DecodeFramedEntities(const arrow::Schema& schema,
                                                       const std::vector<std::shared_ptr<arrow::RecordBatch>>& batches,
                                                       const DecodeOptions& options = {}, DecodeReport* report = nullptr) {
  ARROW_ASSIGN_OR_RAISE(const auto context, VerifyAndExtractContext(schema.metadata(), options.context_policy));
  const auto type = detail::FindMetadata(schema.metadata(), kMetaType);

  std::optional<Rfc6570Template> subject;
  std::vector<int> subject_columns;
  if (const auto text = detail::FindMetadata(schema.metadata(), kMetaSubjectTemplate)) {
    ARROW_ASSIGN_OR_RAISE(subject, Rfc6570Template::Parse(*text));
    for (const auto& name : subject->variables()) {
      const int index = schema.GetFieldIndex(name);
      if (index < 0) return arrow::Status::Invalid("Subject template: there is no single column named '", name, "'");
      subject_columns.push_back(index);
    }
  }

  // Per column: the `"name":` that starts each of its values, written once, and its IRI template if it has one.
  std::vector<std::string> headers;
  std::vector<std::optional<Rfc6570Template>> references(static_cast<size_t>(schema.num_fields()));
  JsonValueOptions nested;
  nested.escape_keywords = true;
  for (auto& name : UniqueFieldNames(schema)) {
    if (LooksLikeKeyword(name)) name.insert(name.begin(), '_');  // after the names were told apart: this keeps them apart
    FastJsonWriter header(name.size() + 4);
    header.WriteKey(name);
    headers.push_back(header.Finish());
  }
  for (int c = 0; c < schema.num_fields(); ++c) {
    const auto text = detail::FindMetadata(schema.field(c)->metadata(), kMetaIriTemplate);
    if (!text) continue;
    ARROW_ASSIGN_OR_RAISE(auto parsed, Rfc6570Template::Parse(*text));
    if (parsed.variables().size() != 1) {
      return arrow::Status::Invalid("The jsonld:iri_template of column '", schema.field(c)->name(), "' must use exactly one variable");
    }
    references[static_cast<size_t>(c)] = std::move(parsed);
  }

  FastJsonWriter w(4096);
  w.WriteRaw("{\"@context\":");
  if (context) {
    w.WriteRaw(context->json);
  } else {
    w.WriteRaw("{\"@version\":1.1,\"@vocab\":");
    w.WriteJsonString(kDefaultVocab);
    w.WriteByte('}');
  }
  w.WriteRaw(",\"@graph\":[");
  std::string iri;
  std::vector<std::string> scratch(subject_columns.size());
  std::vector<std::string_view> values(subject_columns.size());
  int64_t written = 0;
  bool full = false;
  for (const auto& batch : batches) {
    for (int64_t row = 0; row < batch->num_rows() && written < options.max_rows; ++row, ++written) {
      const size_t before = w.size();
      if (written > 0) w.WriteByte(',');
      w.WriteByte('{');
      bool first = true;
      const auto next = [&] {
        if (!std::exchange(first, false)) w.WriteByte(',');
      };
      if (subject) {
        bool named = true;
        for (size_t v = 0; v < subject_columns.size() && named; ++v) {
          const auto& column = *batch->column(subject_columns[v]);
          named = column.IsValid(row);
          if (named) ARROW_ASSIGN_OR_RAISE(values[v], detail::CellText(column, row, scratch[v]));
        }
        if (named) {
          iri.clear();
          subject->ExpandIndexed(values, iri);
          next();
          w.WriteRaw("\"@id\":");
          w.WriteJsonString(iri);
        }
      }
      if (type) {
        next();
        w.WriteRaw("\"@type\":");
        w.WriteJsonString(*type);
      }
      for (int c = 0; c < batch->num_columns(); ++c) {
        const auto& column = *batch->column(c);
        if (column.IsNull(row)) continue;
        next();
        w.WriteRaw(headers[static_cast<size_t>(c)]);
        if (const auto& reference = references[static_cast<size_t>(c)]) {
          std::string cell;
          ARROW_ASSIGN_OR_RAISE(const auto value, detail::CellText(column, row, cell));
          iri.clear();
          reference->ExpandSingle(value, iri);
          w.WriteRaw("{\"@id\":");
          w.WriteJsonString(iri);
          w.WriteByte('}');
        } else {
          ARROW_RETURN_NOT_OK(WriteJsonValue(column, row, w, nested));
        }
      }
      w.WriteByte('}');
      if (w.size() > options.max_bytes) {  // this row does not fit: it is left out whole
        if (written == 0) {
          return arrow::Status::CapacityError("The first row alone is ", w.size() - before, " bytes of JSON-LD, more than the ", options.max_bytes,
                                              " a document may be here");
        }
        w.Truncate(before);
        full = true;
        break;
      }
    }
    if (full || written >= options.max_rows) break;
  }
  w.WriteRaw("]}");
  if (report != nullptr) *report = {written, full};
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

/// Appends the statements of an rdf_quads batch to `out`, at most `max_quads` of them.
///
/// The batch has text columns named `subject`, `predicate` and `object`, plain or dictionary-encoded, and
/// may have `object_datatype`, `object_language` and `graph`. An object is a literal when its row has a
/// datatype or a language, and names a resource when it has neither. A null graph is the default graph.
///
/// Nothing is copied: each view points into the batch, which has to stay alive while the views are used.
/// With dictionary-encoded columns every IRI is stored once, and a view is that one copy.
inline arrow::Status DecodeRdfQuads(const arrow::RecordBatch& batch, std::vector<RdfQuadView>* out,
                                    int64_t max_quads = std::numeric_limits<int64_t>::max()) {
  const auto column = [&](const char* name, bool required) -> arrow::Result<const arrow::Array*> {
    const auto found = batch.GetColumnByName(name);
    if (!found) {
      if (required) return arrow::Status::Invalid("An rdf_quads table needs a column named '", name, "'");
      return nullptr;
    }
    if (!detail::IsText(*found->type())) return arrow::Status::Invalid("The rdf_quads column '", name, "' must be text, plain or dictionary-encoded");
    return found.get();
  };
  ARROW_ASSIGN_OR_RAISE(const auto subject, column("subject", true));
  ARROW_ASSIGN_OR_RAISE(const auto predicate, column("predicate", true));
  ARROW_ASSIGN_OR_RAISE(const auto object, column("object", true));
  ARROW_ASSIGN_OR_RAISE(const auto datatype, column("object_datatype", false));
  ARROW_ASSIGN_OR_RAISE(const auto language, column("object_language", false));
  ARROW_ASSIGN_OR_RAISE(const auto graph, column("graph", false));
  for (int64_t row = 0; row < batch.num_rows() && static_cast<int64_t>(out->size()) < max_quads; ++row) {
    if (subject->IsNull(row) || predicate->IsNull(row) || object->IsNull(row)) {
      return arrow::Status::Invalid("Row ", row, " of the rdf_quads table has no subject, predicate or object");
    }
    RdfQuadView quad;
    quad.subject = detail::TextView(*subject, row);
    quad.predicate = detail::TextView(*predicate, row);
    quad.object = detail::TextView(*object, row);
    if (datatype != nullptr && datatype->IsValid(row)) {
      quad.datatype = detail::TextView(*datatype, row);
      quad.object_is_literal = true;
      if (quad.datatype == kXsdString) quad.datatype = {};
    }
    if (language != nullptr && language->IsValid(row)) {
      quad.language = detail::TextView(*language, row);
      quad.object_is_literal = true;
    }
    if (graph != nullptr && graph->IsValid(row)) quad.graph = detail::TextView(*graph, row);
    // An IRI or a blank node label never starts with "@". As a key or a type of the document, a term that
    // does would be read as a JSON-LD keyword.
    for (const std::string_view term : {quad.subject, quad.predicate, quad.datatype, quad.graph, quad.object_is_literal ? std::string_view() : quad.object}) {
      if (!term.empty() && term.front() == '@') {
        return arrow::Status::Invalid("Row ", row, " of the rdf_quads table has '", term.substr(0, 64), "' where an IRI belongs");
      }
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

/// True while the document is within `budget` and stays there with `next` more bytes: the least a term of
/// that length takes when written.
inline bool HasRoom(const FastJsonWriter& w, size_t budget, size_t next) { return w.size() <= budget && next <= budget - w.size(); }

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
