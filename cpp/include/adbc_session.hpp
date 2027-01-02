// ADBC, held safely: which driver a URI means, and databases, connections and statements that are
// released in the right order however a call ends. Header only; needs Arrow C++ and the ADBC driver manager.
//
// A driver is native code that runs inside this process. Which one is loaded is decided here and by what
// is installed on the machine (driver manifests and connection profiles), never by a path in a request.

#pragma once

#include <arrow/api.h>
#include <arrow/c/bridge.h>

#include <arrow-adbc/adbc.h>
#include <arrow-adbc/adbc_driver_manager.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cctype>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <sstream>
#include <stop_token>
#include <string>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace mcp::adbc {

inline std::string Lower(std::string_view text) {
  std::string out(text);
  std::transform(out.begin(), out.end(), out.begin(), [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return out;
}

/// The scheme of "scheme://...", in lower case. Empty when the text is not such a URI.
inline std::string SchemeOf(std::string_view uri) {
  const size_t end = uri.find("://");
  if (end == std::string_view::npos || end == 0) return {};
  const std::string_view scheme = uri.substr(0, end);
  const bool ok = std::isalpha(static_cast<unsigned char>(scheme[0])) &&
                  std::all_of(scheme.begin(), scheme.end(), [](unsigned char c) { return std::isalnum(c) || c == '+' || c == '-' || c == '.'; });
  return ok ? Lower(scheme) : std::string();
}

/// `text` with its percent-escapes decoded. A "%" that starts none stays.
inline std::string PercentDecoded(std::string_view text) {
  const auto digit = [](char c) { return c >= '0' && c <= '9' ? c - '0' : (c >= 'a' && c <= 'f' ? c - 'a' + 10 : (c >= 'A' && c <= 'F' ? c - 'A' + 10 : -1)); };
  std::string out;
  for (size_t i = 0; i < text.size(); ++i) {
    if (text[i] == '%' && i + 2 < text.size() && digit(text[i + 1]) >= 0 && digit(text[i + 2]) >= 0) {
      out.push_back(static_cast<char>(digit(text[i + 1]) * 16 + digit(text[i + 2])));
      i += 2;
    } else {
      out.push_back(text[i]);
    }
  }
  return out;
}

// ============================================================================================ SQL, as far as it has to be read

/// How a database reads quotes. They differ in it, and a setting can change it.
struct Quoting {
  bool escapes = false;   // as in MySQL: a backslash takes the character after it along, "#" starts a comment, and "--" only with a blank
  bool brackets = false;  // [a name], as in SQLite and SQL Server
  bool nested = false;    // as in PostgreSQL and DuckDB: a comment in a comment, and "--" up to a carriage return too. For others the first "*/" ends both
};

/// The words of a SQL text in lower case, one after the other, without comments and quoted parts. A ";" is a word.
class SqlWords {
 public:
  explicit SqlWords(std::string_view sql, Quoting quoting = {}) : sql_(sql), quoting_(quoting) {}

  /// Empty at the end.
  std::string Next() {
    while (at_ < sql_.size()) {
      const char c = sql_[at_];
      if (c == ';') {
        ++at_;
        return ";";
      }
      if (StartsComment()) {
        at_ = std::min(sql_.find_first_of(quoting_.nested ? "\r\n" : "\n", at_), sql_.size());
      } else if (sql_.substr(at_).starts_with("/*")) {
        SkipComment();
      } else if (c == '\'' || c == '"' || c == '`') {
        SkipQuoted(c, quoting_.escapes && c != '`');
      } else if (c == '[' && quoting_.brackets) {
        SkipQuoted(']', false);
      } else if (c == '$') {
        SkipDollars();
      } else if (const size_t blank = Blank(); blank > 0) {
        at_ += blank;
      } else if (IsLetter(c)) {
        const size_t start = at_;
        while (at_ < sql_.size() && Blank() == 0 && (IsLetter(sql_[at_]) || std::isdigit(static_cast<unsigned char>(sql_[at_])) || sql_[at_] == '$')) ++at_;
        std::string word = Lower(sql_.substr(start, at_ - start));
        if (word != "e" || at_ == sql_.size() || sql_[at_] != '\'') return word;
        SkipQuoted('\'', true);  // E'it\'s', in PostgreSQL and DuckDB
      } else {
        ++at_;
      }
    }
    return {};
  }

  /// Where the text goes on after the last word.
  [[nodiscard]] size_t at() const { return at_; }

 private:
  static bool IsLetter(char c) { return std::isalpha(static_cast<unsigned char>(c)) || c == '_' || static_cast<unsigned char>(c) >= 0x80; }

  /// The length of a blank beyond ASCII here, or 0. SQLite skips a byte order mark wherever it stands, and DuckDB the
  /// other ones, which come along when a statement is copied from a page: U+00A0, U+2000 to U+200D, U+202F, U+205F,
  /// U+2060, U+3000.
  [[nodiscard]] size_t Blank() const {
    const auto byte = [&](size_t i) { return at_ + i < sql_.size() ? static_cast<unsigned char>(sql_[at_ + i]) : 0; };
    if (byte(0) == 0xC2) return byte(1) == 0xA0 ? 2 : 0;
    if (byte(0) == 0xE2 && byte(1) == 0x80) return (byte(2) >= 0x80 && byte(2) <= 0x8D) || byte(2) == 0xAF ? 3 : 0;
    if (byte(0) == 0xE2 && byte(1) == 0x81) return byte(2) == 0x9F || byte(2) == 0xA0 ? 3 : 0;
    if (byte(0) == 0xE3) return byte(1) == 0x80 && byte(2) == 0x80 ? 3 : 0;
    return byte(0) == 0xEF && byte(1) == 0xBB && byte(2) == 0xBF ? 3 : 0;
  }

  /// Whether the rest of the line is a comment.
  [[nodiscard]] bool StartsComment() const {
    if (!quoting_.escapes) return sql_.substr(at_).starts_with("--");
    return sql_[at_] == '#' || (sql_.substr(at_).starts_with("--") && (at_ + 2 == sql_.size() || std::isspace(static_cast<unsigned char>(sql_[at_ + 2])) != 0));
  }

  void SkipComment() {
    int depth = 0;
    do {
      const std::string_view rest = sql_.substr(at_);
      if (rest.starts_with("/*") && (depth == 0 || quoting_.nested)) {
        ++depth;
        at_ += 2;
      } else if (rest.starts_with("*/")) {
        --depth;
        at_ += 2;
      } else {
        ++at_;
      }
    } while (depth > 0 && at_ < sql_.size());
    at_ = std::min(at_, sql_.size());
  }

  /// From an opening quote to after the closing one. A quote inside is written twice, which reads as two quoted
  /// parts side by side.
  void SkipQuoted(char close, bool escapes) {
    for (++at_; at_ < sql_.size() && sql_[at_] != close; ++at_) {
      if (escapes && sql_[at_] == '\\') ++at_;
    }
    at_ = std::min(at_ + 1, sql_.size());
  }

  /// $$ a text $$ and $tag$ a text $tag$, in PostgreSQL and DuckDB. Any other "$" is skipped by itself.
  void SkipDollars() {
    size_t end = at_ + 1;
    while (end < sql_.size() && (IsLetter(sql_[end]) || (end > at_ + 1 && std::isdigit(static_cast<unsigned char>(sql_[end]))))) ++end;
    const std::string_view tag = sql_.substr(at_, end + 1 - at_);
    const size_t close = end < sql_.size() && sql_[end] == '$' ? sql_.find(tag, end + 1) : std::string_view::npos;
    at_ = close == std::string_view::npos ? at_ + 1 : close + tag.size();
  }

  std::string_view sql_;
  Quoting quoting_;
  size_t at_ = 0;
};

inline bool OneOf(std::string_view word, std::initializer_list<std::string_view> words) { return std::find(words.begin(), words.end(), word) != words.end(); }

/// A part of a "file:" name as SQLite reads it: %41 is an A, and at %00 the part ends, whatever follows.
inline std::string SqliteNamePart(std::string_view part) {
  const auto digit = [](char c) { return c >= '0' && c <= '9' ? c - '0' : (c >= 'a' && c <= 'f' ? c - 'a' + 10 : (c >= 'A' && c <= 'F' ? c - 'A' + 10 : -1)); };
  std::string out;
  for (size_t i = 0; i < part.size(); ++i) {
    if (part[i] == '%' && i + 2 < part.size() && digit(part[i + 1]) >= 0 && digit(part[i + 2]) >= 0) {
      const char byte = static_cast<char>(digit(part[i + 1]) * 16 + digit(part[i + 2]));
      if (byte == '\0') break;
      out += byte;
      i += 2;
    } else {
      out += part[i];
    }
  }
  return out;
}

/// Whether a name that SQLite is given is a database that is gone with its connection: ":memory:" itself, or a "file:"
/// name whose path is that or is empty, or whose last "mode" is memory, or which asks for the file system that is one. The name is read as SQLite reads it,
/// escapes and all. One that only has those letters somewhere in it is a file on disk: "file:/data/x.db?notmode=memory",
/// "file::memory:tail", "file:/data/x.db#mode=memory".
inline bool IsSqliteMemory(std::string_view name) {
  if (name == ":memory:") return true;
  if (!name.starts_with("file:")) return false;
  name.remove_prefix(5);
  name = name.substr(0, name.find('#'));  // what follows is for nobody
  const size_t question = name.find('?');
  std::string_view path = name.substr(0, question);
  if (path.starts_with("//")) path.remove_prefix(std::min(path.find('/', 2), path.size()));  // "//localhost", or nothing, before the path
  // Without a path SQLite makes a database of its own for the connection, and removes it at the end.
  if (const std::string file = SqliteNamePart(path); file.empty() || file == ":memory:") return true;
  std::string_view parameters = question == std::string_view::npos ? std::string_view() : name.substr(question + 1);
  bool memory = false, memory_files = false;
  while (!parameters.empty()) {
    const std::string_view parameter = parameters.substr(0, parameters.find('&'));
    const size_t equals = parameter.find('=');
    const std::string key = SqliteNamePart(parameter.substr(0, equals));
    const std::string value = equals == std::string_view::npos ? std::string() : SqliteNamePart(parameter.substr(equals + 1));
    if (key == "mode") memory = value == "memory";  // the last one counts, of each
    if (key == "vfs") memory_files = value == "memdb";
    parameters.remove_prefix(std::min(parameters.size(), parameter.size() + 1));
  }
  return memory || memory_files;
}

/// Whether a statement may change something. Everything that is not plainly a question is taken for a change. A SELECT that
/// calls a function with side effects is not told from any other: see CalledFunctions.
inline bool MayChangeData(std::string_view sql, Quoting quoting) {
  SqlWords words(sql, quoting);
  std::string before, word = words.Next();
  if (word != "with") return !OneOf(word, {"select", "values", "table", "from", "show", "explain", "describe", "desc", "summarize", "pragma"});
  for (; !word.empty(); before = std::exchange(word, words.Next())) {
    if (OneOf(word, {"insert", "update", "delete", "merge"}) || (before == "replace" && word == "into")) return true;
  }
  return false;
}

inline bool MayChangeData(std::string_view sql) {
  // Which comments and quotes this database knows is not certain here, so a change that is there for any reading counts. One
  // too many costs some reading, one too few would lose a change. "--" starts a comment for all but MySQL, which wants a
  // blank after it: the first word is not looked for its way, or a question below "--a note" would be read to its end.
  bool with = false;
  for (const bool nested : {false, true}) {
    const std::string first = SqlWords(sql, {.nested = nested}).Next();
    with = with || first == "with";
    if (!OneOf(first, {"with", "select", "values", "table", "from", "show", "explain", "describe", "desc", "summarize", "pragma"})) return true;
  }
  for (int reading = 0; with && reading < 8; ++reading) {
    SqlWords words(sql, {.escapes = (reading & 1) != 0, .brackets = (reading & 2) != 0, .nested = (reading & 4) != 0});
    std::string before;
    for (std::string word = words.Next(); !word.empty(); before = std::exchange(word, words.Next())) {
      if (OneOf(word, {"insert", "update", "delete", "merge"}) || (before == "replace" && word == "into")) return true;
    }
  }
  return false;
}

/// Whether more than one statement is in a SQL text for SQLite.
inline bool HasSeveralStatements(std::string_view sql) {
  SqlWords words(sql, {.brackets = true});
  std::string word = words.Next();
  while (word == ";") word = words.Next();
  if (word == "create") {
    word = words.Next();
    while (OneOf(word, {"temp", "temporary", "if", "not", "exists"})) word = words.Next();
    if (word == "trigger") {  // it has statements of its own, up to an END that follows a ";"
      std::string before;
      while (!word.empty() && !(before == ";" && word == "end")) before = std::exchange(word, words.Next());
    }
  }
  while (!word.empty() && word != ";") word = words.Next();
  while (word == ";") word = words.Next();
  return !word.empty();
}

/// Whether a word stands in a SQL text, outside of quotes and comments: for a database that knows comments in comments, or
/// for one that does not.
inline bool Mentions(std::string_view sql, std::string_view wanted) {
  for (const bool nested : {false, true}) {
    SqlWords words(sql, {.nested = nested});
    for (std::string word = words.Next(); !word.empty(); word = words.Next()) {
      if (word == wanted) return true;
    }
  }
  return false;
}

/// The functions that a SQL text calls, by their names without a schema, in lower case.
inline std::vector<std::string> CalledFunctions(std::string_view sql) {
  std::vector<std::string> names;
  SqlWords words(sql);
  for (std::string word = words.Next(); !word.empty(); word = words.Next()) {
    const size_t next = sql.find_first_not_of(" \t\r\n", words.at());
    if (next != std::string_view::npos && sql[next] == '(' && word != ";") names.push_back(word);
  }
  for (size_t bracket = sql.find('('); bracket != std::string_view::npos; bracket = sql.find('(', bracket + 1)) {  // and those in quotes
    const size_t last = sql.substr(0, bracket).find_last_not_of(" \t\r\n");
    if (last == std::string_view::npos || last == 0 || (sql[last] != '"' && sql[last] != '`')) continue;
    if (const size_t first = sql.rfind(sql[last], last - 1); first != std::string_view::npos) names.push_back(Lower(sql.substr(first + 1, last - first - 1)));
  }
  return names;
}

/// How DuckDB reads a SQL text.
inline constexpr Quoting kDuckDbQuoting{.nested = true};

/// The statements of a SQL text for DuckDB, each without the ";" at its end.
inline std::vector<std::string_view> Statements(std::string_view sql) {
  std::vector<std::string_view> statements;
  SqlWords words(sql, kDuckDbQuoting);
  size_t start = 0;
  bool empty = true;
  for (std::string word = words.Next(); !word.empty(); word = words.Next()) {
    if (word != ";") {
      empty = false;
      continue;
    }
    if (!empty) statements.push_back(sql.substr(start, words.at() - 1 - start));
    start = words.at();
    empty = true;
  }
  if (!empty) statements.push_back(sql.substr(start));
  return statements;
}

/// Whether a statement before the last one may change something. DuckDB runs all of them, and returns what the last one does.
inline bool ChangesBeforeTheLast(std::string_view sql) {
  auto statements = Statements(sql);
  if (!statements.empty()) statements.pop_back();
  return std::ranges::any_of(statements, [](std::string_view statement) { return !OneOf(SqlWords(statement, kDuckDbQuoting).Next(), {"set", "reset", "use", "load"}) && MayChangeData(statement, kDuckDbQuoting); });
}

/// The last statement of a SQL text for DuckDB, which runs all of them and returns what the last one does.
inline std::string_view LastStatement(std::string_view sql) {
  SqlWords words(sql, kDuckDbQuoting);
  size_t start = 0, next = 0;
  for (std::string word = words.Next(); !word.empty(); word = words.Next()) {
    if (word == ";") {
      next = words.at();
    } else {
      start = next;
    }
  }
  return sql.substr(start);
}

/// A SQL text without the ";" at its end and what follows that, for a database that puts it into brackets.
inline std::string_view WithoutEnd(std::string_view sql, Quoting quoting = kDuckDbQuoting) {
  SqlWords words(sql, quoting);
  size_t end = std::string_view::npos;
  for (std::string word = words.Next(); !word.empty(); word = words.Next()) {
    end = word != ";" ? std::string_view::npos : std::min(end, words.at() - 1);
  }
  return sql.substr(0, end);
}

// ============================================================================================ drivers

/// The databases this program treats differently, because their drivers do.
enum class Dialect {
  kOther,
  kSqlite,
  kDuckDb,
  kPostgres,
  kMySql
};

/// Whether a statement may change data, using the comment and quoting rules of a known dialect when available.
inline bool MayChangeData(std::string_view sql, Dialect dialect) {
  if (dialect == Dialect::kSqlite) return MayChangeData(sql, {.brackets = true});
  if (dialect == Dialect::kDuckDb) return MayChangeData(sql, {.nested = true});
  return MayChangeData(sql);
}

/// From the name of a driver, or from what a database calls itself.
inline Dialect DialectOf(std::string_view name) {
  const std::string lower = Lower(name);
  const auto says = [&lower](const char* word) { return lower.find(word) != std::string::npos; };
  if (says("sqlite")) return Dialect::kSqlite;
  if (says("duckdb")) return Dialect::kDuckDb;
  if (says("postgres")) return Dialect::kPostgres;
  if (says("mysql") || says("mariadb")) return Dialect::kMySql;
  return Dialect::kOther;
}

/// The first number of a version such as "v2.0.1", or -1 when there is none.
inline int MajorVersion(std::string_view version) {
  if (version.starts_with('v')) version.remove_prefix(1);
  int major = -1;
  std::from_chars(version.data(), version.data() + version.size(), major);
  return major;
}

/// One error slot for a run of ADBC calls. Drivers allocate the message; this frees it.
class Problem {
 public:
  Problem() = default;
  Problem(const Problem&) = delete;
  Problem& operator=(const Problem&) = delete;
  ~Problem() { Reset(); }

  /// A clean slot for the next call.
  AdbcError* slot() {
    Reset();
    return &error_;
  }

  /// What the last call said, as a Status that starts with `step`.
  [[nodiscard]] arrow::Status ToStatus(AdbcStatusCode code, std::string_view step) const {
    if (code == ADBC_STATUS_OK) return arrow::Status::OK();
    const std::string_view detail = error_.message != nullptr ? std::string_view(error_.message) : std::string_view(AdbcStatusCodeMessage(code));
    return arrow::Status::IOError(step, ": ", detail, SqlState());
  }

  /// The database's own five-character code as " (SQLSTATE 28P01)", when it gave one. It says what went wrong
  /// more exactly than words do.
  [[nodiscard]] std::string SqlState() const {
    const std::string_view state(error_.sqlstate, sizeof(error_.sqlstate));
    const bool coded = state != "00000" && std::all_of(state.begin(), state.end(), [](unsigned char c) { return std::isalnum(c) != 0; });
    return coded ? " (SQLSTATE " + std::string(state) + ")" : std::string();
  }

 private:
  void Reset() {
    if (error_.release != nullptr) error_.release(&error_);
    error_ = ADBC_ERROR_INIT;
  }
  AdbcError error_ = ADBC_ERROR_INIT;
};

/// Which driver to load for a source, and the options to give it.
struct Target {
  /// Names to try, in order. The first is the manifest name that `dbc install` writes; the second is the
  /// library the Apache packages install. Empty for a profile, which names its own driver, and for a
  /// scheme this file does not know, which the driver manager matches to an installed manifest.
  std::vector<std::string> drivers;
  std::string entrypoint;
  std::vector<std::pair<std::string, std::string>> options;
  /// The DuckDB file that this is, by its canonical path. See Database::Open.
  std::string file = {};
  /// The database is made in memory, and is gone when the call is over.
  bool in_memory = false;
  /// A DuckDB that is to have no file system at all. See Database::Open.
  bool no_files = false;
  /// "profile://name", when the source is a connection profile of this machine.
  std::string profile = {};
  /// The SQL opens files of its own with ATTACH. See Database::Open.
  bool attaches = false;
  /// What a database that runs in this process may take of its memory, in bytes. Nothing is set for 0.
  int64_t engine_bytes = 0;
  /// What has set that aside. It goes with the last copy of this.
  std::shared_ptr<const void> share = {};
  /// A profile learns its engine and file only after connecting. Acquires the process's engine share
  /// from the canonical file, and retains it with the shared Database.
  std::function<arrow::Result<std::pair<int64_t, std::shared_ptr<const void>>>(std::string_view)> reserve_engine = {};
  /// Says whether a statement may run, once it is known what the database is, and before anything is set aside for it.
  std::function<arrow::Status(Dialect)> check_dialect = {};
  /// How much that was, for who asked.
  std::shared_ptr<std::atomic<int64_t>> granted = {};
  /// Whether the profile has a limit or a directory of its own, for who asked. Known once the database is open.
  std::shared_ptr<std::atomic<bool>> own_limits = {};
  /// The database, if it is open already: one in memory is another one each time it is opened. See Database::Open.
  std::shared_ptr<class Database> opened = {};
};

namespace detail {

/// A database that is a file: its path, and the name=value pairs after a "?".
struct FileUri {
  std::string path;
  std::vector<std::pair<std::string, std::string>> query;
};

inline FileUri ParseFileUri(std::string_view rest) {
  FileUri file;
  const size_t question = std::min(rest.find('?'), rest.size());
  file.path = PercentDecoded(rest.substr(0, question));
  rest.remove_prefix(std::min(question + 1, rest.size()));
  while (!rest.empty()) {
    const std::string_view pair = rest.substr(0, rest.find('&'));
    rest.remove_prefix(std::min(pair.size() + 1, rest.size()));
    const size_t equals = std::min(pair.find('='), pair.size());
    if (!pair.empty()) file.query.emplace_back(PercentDecoded(pair.substr(0, equals)), PercentDecoded(pair.substr(std::min(equals + 1, pair.size()))));
  }
  return file;
}

}  // namespace detail

/// A number of bytes as DuckDB reads it in its settings.
inline std::string DuckDbMemory(int64_t bytes) { return std::to_string(bytes / 1024) + "KiB"; }

/// Where a path leads: a whole path without links and dots, whether there is a file at its end yet or not. Nothing
/// when that cannot be told.
inline std::optional<std::string> WholePath(const std::string& path) {
  std::error_code error;
  std::filesystem::path at = std::filesystem::absolute(path, error);
  for (int links = 0; !error && std::filesystem::is_symlink(std::filesystem::symlink_status(at, error)); ++links) {
    if (links == 40) return std::nullopt;
    const std::filesystem::path to = std::filesystem::read_symlink(at, error);
    if (!error) at = to.is_absolute() ? to : at.parent_path() / to;
  }
  if (error && error != std::errc::no_such_file_or_directory) return std::nullopt;
  at = std::filesystem::weakly_canonical(at, error);
  if (error) return std::nullopt;
  return at.string();
}

/// One text for a DuckDB file, whatever way its path is written.
inline std::string CanonicalPath(const std::string& path) {
  // "md:name", "s3://bucket/x.db" and the like are opened by an extension, and are no paths.
  const size_t colon = path.find(':');
  if (colon != std::string::npos && colon > 1 && path.find('/') > colon) return path;
  return WholePath(path).value_or(path);
}

/// What is in the file of a profile. Empty when it is not in one of the usual places: only the driver manager
/// knows them all.
inline std::string TextOfProfile(std::string_view profile) {
  std::vector<std::filesystem::path> places;
  if (const char* listed = std::getenv("ADBC_PROFILE_PATH")) {
    for (std::string_view rest = listed; !rest.empty();) {
      const std::string_view place = rest.substr(0, rest.find(':'));
      if (!place.empty()) places.emplace_back(place);
      rest.remove_prefix(std::min(place.size() + 1, rest.size()));
    }
  }
  if (const char* config = std::getenv("XDG_CONFIG_HOME")) places.push_back(std::filesystem::path(config) / "adbc/profiles");
  if (const char* home = std::getenv("HOME")) places.push_back(std::filesystem::path(home) / ".config/adbc/profiles");
  places.emplace_back("/etc/adbc/profiles");
  const std::string name(profile.substr(std::min(profile.size(), std::string_view("profile://").size())));
  for (const auto& place : places) {
    std::ifstream file(place / (name + ".toml"));
    if (file) return std::string(std::istreambuf_iterator<char>(file), {});
  }
  return {};
}

/// The driver that a profile says it needs. Empty when that is not on a line of its own.
inline std::string DriverOfProfile(const std::string& text) {
  std::istringstream lines(text);
  for (std::string line; std::getline(lines, line);) {
    std::string bare;
    for (const char c : line) {
      if (std::isspace(static_cast<unsigned char>(c)) == 0) bare += c == '\'' ? '"' : c;
    }
    if (bare.starts_with("driver=\"")) return std::string(std::string_view(bare).substr(8, bare.find('"', 8) - 8));
  }
  return {};
}

struct ProfileSettings {
  std::string_view name;
  bool loaded = false;
  bool memory = false;
  bool directory = false;
};

// The provider has no context argument. DatabaseInit calls it while this thread has its destination in scope;
// if a manager invokes it on another thread, fail closed rather than use another profile's settings.
inline thread_local ProfileSettings* active_profile_settings = nullptr;

inline AdbcStatusCode CaptureProfile(const char* name, const char* paths, AdbcConnectionProfile* profile, AdbcError* error) {
  if (!active_profile_settings || !name || active_profile_settings->name != name) return ADBC_STATUS_INVALID_STATE;
  AdbcStatusCode status = AdbcProfileProviderFilesystem(name, paths, profile, error);
  if (status != ADBC_STATUS_OK) return status;

  ProfileSettings settings;
  const auto collect = [&settings](const char** keys, size_t count) {
    for (size_t i = 0; i < count; ++i) {
      const std::string key = Lower(keys[i]);
      settings.memory = settings.memory || key == "memory_limit" || key == "max_memory";
      settings.directory = settings.directory || key == "temp_directory";
    }
  };
  const char** keys = nullptr;
  const char** values = nullptr;
  const int64_t* integers = nullptr;
  const double* doubles = nullptr;
  size_t count = 0;
  status = profile->GetOptions(profile, &keys, &values, &count, error);
  if (status == ADBC_STATUS_OK) {
    collect(keys, count);
    status = profile->GetIntOptions(profile, &keys, &integers, &count, error);
  }
  if (status == ADBC_STATUS_OK) {
    collect(keys, count);
    status = profile->GetDoubleOptions(profile, &keys, &doubles, &count, error);
  }
  if (status == ADBC_STATUS_OK) {
    collect(keys, count);
    settings.name = active_profile_settings->name;
    settings.loaded = true;
    *active_profile_settings = settings;
  } else {
    profile->release(profile);
  }
  return status;
}

class CaptureProfileScope {
 public:
  explicit CaptureProfileScope(ProfileSettings* settings) : previous_(active_profile_settings) { active_profile_settings = settings; }
  ~CaptureProfileScope() { active_profile_settings = previous_; }
  CaptureProfileScope(const CaptureProfileScope&) = delete;
  CaptureProfileScope& operator=(const CaptureProfileScope&) = delete;

 private:
  ProfileSettings* previous_;
};

/// Whether a SQL text may change how much memory a database in this process takes, or where DuckDB writes what does not fit.
///
/// The text is not taken apart for that: comments in comments, a line that ends at a carriage return and the like each hid
/// a statement from this program that the database then ran. So one that has the name of such a setting and a word that
/// sets something, anywhere and in any order, is taken for one that does. It may be harmless, and is refused all the same.
/// To ask for the value is none: current_setting('memory_limit') is left out.
inline bool ChangesMemory(Dialect dialect, std::string_view sql) {
  if (dialect != Dialect::kDuckDb && dialect != Dialect::kSqlite) return false;
  std::string text = Lower(sql);
  if (dialect == Dialect::kSqlite) {  // which does what some of these say when it only explains them
    const size_t name = text.find("heap_limit");
    return name != std::string::npos && text.find("pragma") != std::string::npos && text.find_first_of("=(", name) != std::string::npos;
  }
  constexpr std::array<std::string_view, 3> kSettings{"memory_limit", "max_memory", "temp_directory"};
  for (const std::string_view setting : kSettings) {
    const std::string asked = "current_setting('" + std::string(setting) + "')";
    for (size_t at = text.find(asked); at != std::string::npos; at = text.find(asked, at)) text.replace(at, asked.size(), "0");
  }
  // Whatever is no part of a plain name ends a word, blanks beyond ASCII among them.
  const auto word = [&text](std::string_view wanted) {
    const auto inside = [&text](size_t at) { return at < text.size() && (text[at] == '_' || (text[at] >= 'a' && text[at] <= 'z') || (text[at] >= '0' && text[at] <= '9')); };
    for (size_t at = text.find(wanted); at != std::string::npos; at = text.find(wanted, at + 1)) {
      if (!(at > 0 && inside(at - 1)) && !inside(at + wanted.size())) return true;
    }
    return false;
  };
  const auto has = [&text](std::string_view part) { return text.find(part) != std::string::npos; };
  return std::ranges::any_of(kSettings, has) && (word("set") || word("reset") || word("pragma"));
}

inline arrow::Result<Target> ResolveTarget(std::string_view uri) {
  const std::string scheme = SchemeOf(uri);
  if (scheme.empty()) return arrow::Status::Invalid("'uri' must look like scheme://..., for example postgresql://host/db or profile://name");
  const std::string rest(uri.substr(scheme.size() + 3));
  const std::string whole = scheme + "://" + rest;  // with the scheme in lower case: drivers compare it as it is
  if (scheme == "profile") {
    // A profile names the driver library to load, so only the profiles in this machine's own profile
    // directories are reachable: a name, never a path to a file somebody could have written. That rules out
    // dots as well. The driver manager opens "name.toml" where this process happens to be, and drops
    // everything after a dot from any other name.
    const bool plain = !rest.empty() && std::all_of(rest.begin(), rest.end(), [](unsigned char c) { return std::isalnum(c) || c == '_' || c == '-'; });
    if (!plain) return arrow::Status::Invalid("A profile is named with letters, digits, '_' and '-' only, as in profile://warehouse");
    Target target{{}, "", {{"uri", whole}}};
    target.profile = whole;
    return target;
  }
  if (scheme == "postgresql" || scheme == "postgres") return Target{{"postgresql", "adbc_driver_postgresql"}, "", {{"uri", whole}}};
  if (scheme == "mssql" || scheme == "sqlserver") return Target{{"mssql"}, "", {{"uri", "mssql://" + rest}}};
  if (scheme == "mysql" || scheme == "mariadb") return Target{{"mysql"}, "", {{"uri", "mysql://" + rest}}};
  if (scheme == "databricks") return Target{{"databricks"}, "", {{"uri", whole}}};
  if (scheme == "duckdb") {
    detail::FileUri file = detail::ParseFileUri(rest);
    Target target{{"duckdb"}, "duckdb_adbc_init", {}};
    target.in_memory = file.path.empty() || file.path.starts_with(":memory:");
    target.options.emplace_back("path", target.in_memory ? ":memory:" : CanonicalPath(file.path));
    for (auto& [name, value] : file.query) {
      if (Lower(name) != "access_mode") {
        return arrow::Status::Invalid("A duckdb:// URI takes one option, ?access_mode=read_only. Use SET in the SQL, or a profile, for '", name, "'");
      }
      target.options.emplace_back("access_mode", std::move(value));
    }
    if (!target.in_memory) target.file = target.options[0].second;
    return target;
  }
  if (scheme == "sqlite") {
    // SQLite reads options and escapes itself, from a name that starts with "file:".
    std::string name = rest.empty() ? ":memory:" : rest;
    if (rest.find_first_of("?%") != std::string::npos && !rest.starts_with("file:")) {
      name = "file:";
      // Two slashes at the start would name a host. sqlite:////home/x.db is a common way to write /home/x.db.
      for (const char c : rest.substr(rest.starts_with("//") ? rest.find_first_not_of('/') - 1 : 0)) name += c == '#' ? std::string("%23") : std::string(1, c);
    }
    Target target{{"sqlite", "adbc_driver_sqlite"}, "", {{"uri", name}}};
    target.in_memory = IsSqliteMemory(name);
    return target;
  }
  if (scheme == "flightsql" || scheme == "flightsql+tls") {
    // The driver takes who is asking from options of their own, and nothing but host and port from the URI.
    const size_t authority = std::min(rest.find_first_of("/?#"), rest.size());
    const size_t at = std::string_view(rest).substr(0, authority).rfind('@');
    const std::string from = at == std::string::npos ? rest : rest.substr(at + 1);
    Target target{{"flightsql", "adbc_driver_flightsql"}, "", {{"uri", (scheme == "flightsql" ? "grpc+tcp://" : "grpc+tls://") + from}}};
    if (at != std::string::npos) {
      const std::string_view user = std::string_view(rest).substr(0, at);
      const size_t colon = std::min(user.find(':'), user.size());
      target.options.emplace_back("username", PercentDecoded(user.substr(0, colon)));
      target.options.emplace_back("password", PercentDecoded(user.substr(std::min(colon + 1, user.size()))));
    }
    return target;
  }
  return Target{{}, "", {{"uri", whole}}};
}

class Database;

namespace detail {

/// Who has which DuckDB file open in this process. See Database::Open.
struct Places {
  struct Place {
    std::weak_ptr<Database> database;                          // empty while it is being opened
    std::vector<std::pair<std::string, std::string>> options;  // what it is opened with, but for the path
  };
  struct Profile {
    bool duckdb = false;
    std::string file;  // empty for one in memory
  };

  std::mutex mutex;
  std::condition_variable_any changed;
  uint64_t changes = 0;
  std::map<std::string, Place> files;       // each from before it is opened until it has been released
  std::map<std::string, Profile> profiles;  // those that have been used, as far as they may lead to DuckDB, by name and text
  bool alone = false;                       // one call has all of DuckDB to itself

  static Places& All() {
    static auto& places = *new Places();  // never destroyed: a call may still run when the process ends
    return places;
  }

  void Changed() {
    ++changes;
    changed.notify_all();
  }
};

/// The place of one file, or all of DuckDB when there is no file. It is free again when this is gone.
class Hold {
 public:
  explicit Hold(std::string file) : file_(std::move(file)) {}
  Hold(const Hold&) = delete;
  Hold& operator=(const Hold&) = delete;
  ~Hold() {
    Places& places = Places::All();
    const std::lock_guard lock(places.mutex);
    if (file_.empty()) {
      places.alone = false;
    } else {
      places.files.erase(file_);
    }
    places.Changed();
  }

 private:
  std::string file_;
};

}  // namespace detail

/// A loaded driver and an open database.
class Database {
 public:
  Database(const Database&) = delete;
  Database& operator=(const Database&) = delete;
  ~Database() {
    Problem ignored;
    if (live_) AdbcDatabaseRelease(&database_, ignored.slot());
  }

  /// Opens a database, or joins the calls that have it open.
  ///
  /// DuckDB is a library: each AdbcDatabase is a whole database in this process, with its own catalog and
  /// its own view of the file. Its lock on the file only keeps other processes out. Two of them on one file
  /// overwrite what the other has written, and neither notices. So calls that name the same file use one
  /// database, each with a connection of its own, and it is released before anyone opens the file again. A
  /// call that wants the file with other options waits for that.
  ///
  /// Which files a statement with ATTACH opens is not known beforehand, so such a call has DuckDB to itself.
  /// A profile may lead to a DuckDB file as well, and only the open database can say which. The first time it is
  /// used it is opened like that too, and the file is kept in mind.
  static arrow::Result<std::shared_ptr<Database>> Open(const Target& target, const std::stop_token& stop = {});

  AdbcDatabase* get() { return &database_; }

  /// Tells `target` what its profile says about memory, also when another call has opened the database.
  void Describe(const Target& target) const {
    if (target.own_limits != nullptr) *target.own_limits = profile_settings_.memory || profile_settings_.directory;
  }

 private:
  friend class Connection;
  Database() = default;

  static arrow::Result<std::unique_ptr<Database>> OpenOwn(const Target& target) {
    arrow::Status first;
    for (size_t i = 0; i < std::max<size_t>(1, target.drivers.size()); ++i) {
      std::unique_ptr<Database> database(new Database());
      bool driver_missing = false;
      const arrow::Status opened = database->Init(target, target.drivers.empty() ? nullptr : &target.drivers[i], &driver_missing);
      if (opened.ok()) return database;
      if (!driver_missing) return opened;
      if (i == 0) first = opened;  // the name that `dbc install` knows is the one worth telling
    }
    return first;
  }

  /// A failure to open the database or to connect to it, as it may be told.
  ///
  /// A driver quotes what it was given, and of a password that is not percent-encoded it quotes the pieces. The
  /// point of a profile is that its address and its password stay out of the conversation. So of a profile only
  /// the database's code is told, and what the driver said goes to whoever runs this program.
  [[nodiscard]] arrow::Status Told(const Problem& problem, AdbcStatusCode code, std::string_view step) const {
    const arrow::Status status = problem.ToStatus(code, step);
    if (status.ok() || profile_.empty()) return status;
    std::fprintf(stderr, "arrow_mcp_server: %s: %s\n", profile_.c_str(), status.message().c_str());
    if (code == ADBC_STATUS_NOT_FOUND && status.message().find("Profile not found") != std::string::npos) {
      return arrow::Status::IOError("There is no profile of that name on this machine: ", profile_);
    }
    const std::string driver = DriverOfProfile(TextOfProfile(profile_));
    const bool name = !driver.empty() && std::all_of(driver.begin(), driver.end(), [](unsigned char c) { return std::isalnum(c) != 0 || c == '_' || c == '-'; });  // and no path
    if (DriverIsMissing(problem, code) && name) {
      return arrow::Status::IOError("There is no '", driver, "' driver on this machine, which ", profile_, " names (`dbc install ", driver, "` may get it)");
    }
    return arrow::Status::IOError(step, " that ", profile_, " names", problem.SqlState(), ". Why is in the error output of this server, and not here, because it may quote the address and the password");
  }

  /// Whether there is no manifest and no library of the driver's name. Drivers themselves say NOT_FOUND of a database that is not there.
  static bool DriverIsMissing(const Problem& problem, AdbcStatusCode code) {
    return code == ADBC_STATUS_NOT_FOUND && problem.ToStatus(code, "").message().find("[Driver Manager]") != std::string::npos;
  }

  arrow::Status Init(const Target& target, const std::string* driver, bool* driver_missing) {
    profile_ = target.profile;
    engine_bytes_ = target.engine_bytes;
    share_ = target.share;
    reserve_engine_ = target.reserve_engine;
    Problem problem;
    ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcDatabaseNew(&database_, problem.slot()), "Could not start ADBC"));
    live_ = true;
    // Look for driver manifests and profiles where they are installed: ADBC_DRIVER_PATH, the user's
    // configuration and the system's. Relative paths are left out; nothing here names a driver by path.
    ARROW_RETURN_NOT_OK(problem.ToStatus(
        AdbcDriverManagerDatabaseSetLoadFlags(&database_, ADBC_LOAD_FLAG_SEARCH_ENV | ADBC_LOAD_FLAG_SEARCH_USER | ADBC_LOAD_FLAG_SEARCH_SYSTEM, problem.slot()),
        "Could not start ADBC"));
    if (driver != nullptr) {
      ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcDatabaseSetOption(&database_, "driver", driver->c_str(), problem.slot()), "Could not choose the driver"));
      driver_ = *driver;
    }
    if (!target.entrypoint.empty()) {
      ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcDatabaseSetOption(&database_, "entrypoint", target.entrypoint.c_str(), problem.slot()), "Could not choose the driver"));
    }
    for (const auto& [name, value] : target.options) {
      ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcDatabaseSetOption(&database_, name.c_str(), value.c_str(), problem.slot()), "Could not set the source"));
    }
    if (!profile_.empty()) {
      ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcDriverManagerDatabaseSetProfileProvider(&database_, CaptureProfile, problem.slot()), "Could not set the profile provider"));
    }
    AdbcStatusCode code;
    if (profile_.empty()) {
      code = AdbcDatabaseInit(&database_, problem.slot());
    } else {
      profile_settings_.name = std::string_view(profile_).substr(std::string_view("profile://").size());
      CaptureProfileScope capture(&profile_settings_);
      code = AdbcDatabaseInit(&database_, problem.slot());
    }
    // The driver manager loads the driver here. Any failure but a missing driver is the database's: most
    // drivers connect here, or open the file.
    *driver_missing = DriverIsMissing(problem, code);
    if (*driver_missing && driver != nullptr) {
      return problem.ToStatus(code, "There is no '" + *driver + "' driver on this machine (`dbc install " + *driver + "` gets one)");
    }
    if (code == ADBC_STATUS_OK && !profile_.empty() && !profile_settings_.loaded) {
      return arrow::Status::Invalid("Could not verify the settings of ", profile_);
    }
    return Told(problem, code, "Could not open the database");
  }

  std::unique_ptr<detail::Hold> hold_;  // given back when the database has been released
  std::shared_ptr<const void> share_;  // what is set aside for `engine_bytes_`: until then as well, whichever call ends first
  AdbcDatabase database_{};
  bool live_ = false;
  std::mutex connecting_;  // ADBC allows one thread at a time in a database, and connecting is a call into it
  std::optional<Dialect> dialect_;  // known from the first connection on
  std::string driver_;
  std::string profile_;
  ProfileSettings profile_settings_;
  std::function<arrow::Result<std::pair<int64_t, std::shared_ptr<const void>>>(std::string_view)> reserve_engine_;
  int64_t engine_bytes_ = 0;
};

/// With the drivers before this version a load into a table that is there is no transaction. One that fails leaves its rows.
inline constexpr int kOldestDuckDb = 2;

/// What SQLite may take, for all its connections in this process.
inline constexpr int64_t kSqliteBytes = 64'000'000;

/// One connection. It keeps its database open for as long as it lives.
class Connection {
 public:
  Connection(const Connection&) = delete;
  Connection& operator=(const Connection&) = delete;
  ~Connection() {
    Problem ignored;
    if (live_) AdbcConnectionRelease(&connection_, ignored.slot());
  }

  static arrow::Result<std::unique_ptr<Connection>> Open(std::shared_ptr<Database> database, const std::function<arrow::Status(Dialect)>& check_dialect = {}) {
    std::unique_ptr<Connection> connection(new Connection(std::move(database)));
    Database& source = *connection->database_;
    Problem problem;
    const std::lock_guard lock(source.connecting_);
    ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcConnectionNew(&connection->connection_, problem.slot()), "Could not connect"));
    connection->live_ = true;
    ARROW_RETURN_NOT_OK(source.Told(problem, AdbcConnectionInit(&connection->connection_, source.get(), problem.slot()), "Could not connect to the database"));
    if (!source.dialect_) {
      // A profile names its own driver, so there the database is asked what it is. Not every driver answers that.
      Dialect dialect = DialectOf(source.driver_.empty() ? connection->VendorName() : source.driver_);
      if (dialect == Dialect::kOther && !source.profile_.empty()) dialect = DialectOf(DriverOfProfile(TextOfProfile(source.profile_)));
      const std::string version = dialect == Dialect::kDuckDb ? connection->TextOf("select version()") : std::string();
      if (const int major = MajorVersion(version); major >= 0 && major < kOldestDuckDb) {
        return arrow::Status::Invalid("The DuckDB driver on this machine is ", version, ", and this server needs ", kOldestDuckDb, ".0 or newer: `dbc install duckdb` gets the current one");
      }
      source.dialect_ = dialect;
    }
    if (check_dialect) ARROW_RETURN_NOT_OK(check_dialect(*source.dialect_));
    if (source.engine_bytes_ == 0 && source.reserve_engine_) {
      if (source.dialect_ == Dialect::kDuckDb) {
        std::string file = connection->TextOf("select path from duckdb_databases() where database_name = current_database()");
        if (!file.empty()) file = CanonicalPath(file);
        ARROW_ASSIGN_OR_RAISE(auto reservation, source.reserve_engine_(file));
        source.engine_bytes_ = reservation.first;
        source.share_ = std::move(reservation.second);
      } else if (source.dialect_ == Dialect::kSqlite) {
        source.engine_bytes_ = kSqliteBytes;
      }
    }
    if (source.dialect_ == Dialect::kSqlite) connection->Execute("PRAGMA busy_timeout = 5000");  // two calls may want to write to one file
    if (source.engine_bytes_ > 0) ARROW_RETURN_NOT_OK(connection->Limit(source.engine_bytes_, source.profile_));
    return connection;
  }

  AdbcConnection* get() { return &connection_; }

  /// Asks the database to stop what this connection is doing. For another thread than the one that waits for it.
  void Cancel() {
    Problem ignored;
    (void)AdbcConnectionCancel(&connection_, ignored.slot());
  }

  /// Which database this is.
  [[nodiscard]] Dialect dialect() const { return *database_->dialect_; }

  /// The columns a table has now, or null when there is no such table, or no way to know.
  std::shared_ptr<arrow::Schema> TableSchema(const std::optional<std::string>& catalog, const std::optional<std::string>& db_schema, const std::string& table) {
    Problem problem;
    ArrowSchema c_schema{};
    const AdbcStatusCode code = AdbcConnectionGetTableSchema(&connection_, catalog ? catalog->c_str() : nullptr, db_schema ? db_schema->c_str() : nullptr, table.c_str(), &c_schema,
                                                             problem.slot());
    std::shared_ptr<arrow::Schema> schema;
    if (code == ADBC_STATUS_OK && c_schema.release != nullptr) schema = arrow::ImportSchema(&c_schema).ValueOr(nullptr);
    if (c_schema.release != nullptr) c_schema.release(&c_schema);
    return schema;
  }

  /// The first cell of what a query returns, when that is a text. Empty for anything else.
  std::string TextOf(const std::string& sql) {
    Problem ignored;
    AdbcStatement statement{};
    if (AdbcStatementNew(&connection_, &statement, ignored.slot()) != ADBC_STATUS_OK) return {};
    std::string text;
    ArrowArrayStream stream{};
    if (AdbcStatementSetSqlQuery(&statement, sql.c_str(), ignored.slot()) == ADBC_STATUS_OK && AdbcStatementExecuteQuery(&statement, &stream, nullptr, ignored.slot()) == ADBC_STATUS_OK) {
      std::shared_ptr<arrow::RecordBatch> batch;
      const auto reader = arrow::ImportRecordBatchReader(&stream);
      if (reader.ok() && (*reader)->ReadNext(&batch).ok() && batch != nullptr && batch->num_rows() > 0 && batch->num_columns() > 0) {
        const auto cell = batch->column(0)->GetScalar(0);
        if (cell.ok() && (*cell)->is_valid && arrow::is_base_binary_like((*cell)->type->id())) text = (*cell)->ToString();
      }
    }
    AdbcStatementRelease(&statement, ignored.slot());
    return text;
  }

  /// What the database calls itself ("PostgreSQL", "DuckDB"), or nothing when it does not say.
  std::string VendorName() {
    Problem problem;
    const uint32_t codes[] = {ADBC_INFO_VENDOR_NAME};
    ArrowArrayStream stream{};
    if (AdbcConnectionGetInfo(&connection_, codes, 1, &stream, problem.slot()) != ADBC_STATUS_OK) return {};
    auto reader = arrow::ImportRecordBatchReader(&stream);
    if (!reader.ok()) return {};
    while (true) {
      std::shared_ptr<arrow::RecordBatch> batch;
      if (!(*reader)->ReadNext(&batch).ok() || !batch) return {};
      if (batch->num_columns() < 2 || batch->column(0)->type_id() != arrow::Type::UINT32 || batch->column(1)->type_id() != arrow::Type::DENSE_UNION) return {};
      const auto& names = static_cast<const arrow::UInt32Array&>(*batch->column(0));
      const auto& values = static_cast<const arrow::DenseUnionArray&>(*batch->column(1));
      for (int64_t row = 0; row < batch->num_rows(); ++row) {
        if (names.IsNull(row) || names.Value(row) != ADBC_INFO_VENDOR_NAME) continue;
        const auto child = values.field(values.child_id(row));
        const int64_t at = values.value_offset(row);
        if (child->type_id() == arrow::Type::STRING && at < child->length() && child->IsValid(at)) {
          return static_cast<const arrow::StringArray&>(*child).GetString(at);
        }
      }
    }
  }

  /// Sets something for the whole database with a statement, and says whether the database has done so.
  bool Set(const char* sql) { return Execute(sql); }

 private:
  explicit Connection(std::shared_ptr<Database> database) : database_(std::move(database)) {}

  /// Tells a database that runs in this process how much memory it may take. The others are not asked.
  ///
  /// SQLite keeps 2 MB of a file for each connection, and no more. A database in memory is all in memory, and so is
  /// what a statement sorts or groups there. Its limit is one for all its connections in this process, and a statement
  /// can lower it, but not raise it.
  ///
  /// DuckDB that is named by a URI has its limit from the options that it is opened with. The one behind a profile is
  /// told here, unless the profile says it: what stands there is the operator's. A profile can keep a database from being
  /// told. One without limits is not used then.
  arrow::Status Limit(int64_t bytes, const std::string& profile) {
    if (dialect() == Dialect::kSqlite) Execute(("PRAGMA hard_heap_limit = " + std::to_string(bytes)).c_str());
    if (dialect() != Dialect::kDuckDb || profile.empty()) return arrow::Status::OK();
    bool told = database_->profile_settings_.memory || Execute(("SET memory_limit = '" + DuckDbMemory(bytes) + "'").c_str());
    // With enable_external_access = false the directory stays as it is, and nothing may be written to it.
    told = told && (database_->profile_settings_.directory || Execute("SET temp_directory = ''") || Execute("SET max_temp_directory_size = '0KB'"));
    if (told) return arrow::Status::OK();
    return arrow::Status::Invalid("The settings of ", profile, " keep this server from limiting the memory of DuckDB, or from telling it to write nothing to a temporary directory. Whoever runs this server can put both into ",
                                  "the [Options] of the profile, for example memory_limit = \"1GB\" and temp_directory = \"\"");
  }

  /// Runs a statement that sets something, and says whether the database has done so.
  bool Execute(const char* sql) {
    Problem ignored;
    AdbcStatement statement{};
    if (AdbcStatementNew(&connection_, &statement, ignored.slot()) != ADBC_STATUS_OK) return false;
    const bool done = AdbcStatementSetSqlQuery(&statement, sql, ignored.slot()) == ADBC_STATUS_OK &&
                      AdbcStatementExecuteQuery(&statement, nullptr, nullptr, ignored.slot()) == ADBC_STATUS_OK;
    AdbcStatementRelease(&statement, ignored.slot());
    return done;
  }

  std::shared_ptr<Database> database_;
  AdbcConnection connection_{};
  bool live_ = false;
};

inline arrow::Result<std::shared_ptr<Database>> Database::Open(const Target& target, const std::stop_token& stop) {
  if (target.opened != nullptr) return target.opened;
  detail::Places& places = detail::Places::All();
  const std::string text = target.profile.empty() ? std::string() : TextOfProfile(target.profile);
  const std::string profile = target.profile + "\n" + text;  // the file may be edited while this process runs
  const std::string driver = !target.profile.empty() ? DriverOfProfile(text) : (target.drivers.empty() ? std::string() : target.drivers.front());
  const Dialect said = DialectOf(driver);
  // A driver can be installed under any name. These are the names of others.
  const bool may_lead = !target.profile.empty() && (said == Dialect::kDuckDb || (said == Dialect::kOther && !OneOf(driver, {"mssql", "databricks", "flightsql"})));
  auto options = target.options;
  std::erase_if(options, [](const auto& option) { return option.first == "path"; });  // that is `file`, by one of its names

  // Takes the place of a file. With the lock.
  const auto take = [&](const std::string& file) {
    places.files[file] = {.database = {}, .options = options};
    return std::make_unique<detail::Hold>(file);
  };

  bool duckdb = target.profile.empty() && said == Dialect::kDuckDb, unknown = false;
  std::string file = target.file;
  std::unique_ptr<detail::Hold> hold;
  std::unique_lock lock(places.mutex);
  for (const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);;) {
    if (may_lead) {
      const auto known = places.profiles.find(profile);
      unknown = text.empty() || known == places.profiles.end();
      if (!unknown) {
        duckdb = known->second.duckdb;
        file = known->second.file;
      }
    }
    std::string busy;
    if (unknown || (duckdb && target.attaches)) {
      if (places.files.empty() && !places.alone) {
        places.alone = true;
        hold = std::make_unique<detail::Hold>("");
        break;
      }
      busy = std::string("Another call has a DuckDB file open, and ") + (unknown ? "this profile" : "ATTACH") + " may lead to the same one";
    } else if (!duckdb || file.empty()) {
      break;  // there is no file that two databases could write to
    } else if (places.alone) {
      busy = "Another call opens DuckDB files with ATTACH or for the first time through a profile, and this may be one of them";
    } else {
      for (const auto& [name, place] : places.files) {  // a file can have several names
        std::error_code ignored;
        if (std::filesystem::equivalent(name, file, ignored)) file = name;
      }
      const auto place = places.files.find(file);
      if (place == places.files.end()) {
        hold = take(file);
        break;
      }
      busy = "Another call has this database open with other options";
      if (place->second.options == options) {
        if (auto database = place->second.database.lock()) {
          lock.unlock();  // before `database` can go, which may be the last one and then takes the lock itself
          return database;
        }
        busy = "Another call is opening or closing this database";
      }
    }
    if (!places.changed.wait_until(lock, stop, deadline, [&places, seen = places.changes] { return places.changes != seen; })) {
      if (stop.stop_requested()) return arrow::Status::Cancelled("The call was cancelled");
      return arrow::Status::Invalid(busy, ". Try again when that call has finished");
    }
  }
  lock.unlock();  // from here on the place is held until `hold` is gone, on every way out

  ARROW_ASSIGN_OR_RAISE(auto opened, OpenOwn(target));
  if (target.no_files) {
    // DuckDB (2.0.1) takes this from no option that a database is opened with, and from a statement. Once it is set it
    // holds for every connection of the database, and no statement can take it back. A database that did not take it
    // is not used.
    ARROW_ASSIGN_OR_RAISE(const auto connection, Connection::Open(std::shared_ptr<Database>(opened.get(), [](Database*) {}), target.check_dialect));
    if (!connection->Set("SET disabled_filesystems = 'LocalFileSystem'")) {
      return arrow::Status::Invalid("DuckDB could not be kept from the files of this machine, so the database was not opened");
    }
  }
  if (unknown) {
    detail::Places::Profile learnt;
    {
      // The connection keeps the database through a pointer that does not own it.
      ARROW_ASSIGN_OR_RAISE(const auto connection, Connection::Open(std::shared_ptr<Database>(opened.get(), [](Database*) {}), target.check_dialect));
      learnt.duckdb = connection->dialect() == Dialect::kDuckDb;
      if (learnt.duckdb) learnt.file = connection->TextOf("select path from duckdb_databases() where database_name = current_database()");
    }
    if (!learnt.file.empty()) learnt.file = CanonicalPath(learnt.file);
    std::unique_ptr<detail::Hold> smaller;
    lock.lock();
    places.profiles[profile] = learnt;
    if (!learnt.file.empty() && !target.attaches) smaller = take(file = learnt.file);
    lock.unlock();
    if (!learnt.duckdb || !target.attaches) hold = std::move(smaller);  // the others can go on
  }
  opened->hold_ = std::move(hold);
  std::shared_ptr<Database> database(std::move(opened));
  lock.lock();
  if (const auto place = places.files.find(file); place != places.files.end()) {
    place->second.database = database;
    places.Changed();
  }
  return database;
}

/// Asks a database to stop when `stop` says so, and again every 200 ms for as long as this object is there. A database
/// stops what it is doing at the moment when it is asked, and between two messages of its driver that is nothing.
///
/// It asks on a thread of its own. A database that hangs does not answer this either, and whoever told the call to stop
/// has other things to do: that may be the thread that reads the input.
class Interrupter {
 public:
  Interrupter(const std::stop_token& stop, std::function<void()> ask)
      : ask_(std::move(ask)), on_stop_(stop, [this] {
          try {
            asking_ = std::jthread([this](const std::stop_token& over) { Ask(over); });
          } catch (const std::system_error&) {  // there are no more threads
            ask_();
          }
        }) {}

 private:
  void Ask(const std::stop_token& over) {
    std::mutex mutex;
    std::condition_variable_any pause;
    std::unique_lock lock(mutex);
    while (!over.stop_requested()) {
      ask_();
      pause.wait_for(lock, over, std::chrono::milliseconds(200), [] { return false; });
    }
  }

  const std::function<void()> ask_;
  std::jthread asking_;
  std::stop_callback<std::function<void()>> on_stop_;  // last, and so the first to go: nothing starts the thread after that
};

/// One statement on a connection, which has to outlive it.
class Statement {
 public:
  Statement(const Statement&) = delete;
  Statement& operator=(const Statement&) = delete;
  ~Statement() {
    Problem ignored;
    if (live_) AdbcStatementRelease(&statement_, ignored.slot());
  }

  static arrow::Result<std::unique_ptr<Statement>> Make(Connection& connection) {
    std::unique_ptr<Statement> statement(new Statement());
    Problem problem;
    const arrow::Status made = problem.ToStatus(AdbcStatementNew(connection.get(), &statement->statement_, problem.slot()), "Could not prepare the statement");
    if (made.message().find("server_uuid") != std::string::npos) {
      return arrow::Status::NotImplemented("This is a MariaDB server, and the 'mysql' driver works with MySQL only: it asks for a variable that MariaDB does not have (server_uuid)");
    }
    ARROW_RETURN_NOT_OK(made);
    statement->live_ = true;
    return statement;
  }

  AdbcStatement* get() { return &statement_; }

  /// Asks the database to stop this statement. For another thread than the one that waits for it.
  void Cancel() {
    cancelled_ = true;
    Problem ignored;
    (void)AdbcStatementCancel(&statement_, ignored.slot());
  }

  /// Whether it was told to stop, whatever its driver made of that.
  [[nodiscard]] bool cancelled() const { return cancelled_; }

  arrow::Status SetQuery(const std::string& sql) {
    Problem problem;
    return problem.ToStatus(AdbcStatementSetSqlQuery(&statement_, sql.c_str(), problem.slot()), "Could not prepare the statement");
  }

  arrow::Status SetOption(const char* key, const std::string& value) {
    Problem problem;
    return problem.ToStatus(AdbcStatementSetOption(&statement_, key, value.c_str(), problem.slot()), std::string("The driver did not accept ") + key);
  }

 private:
  Statement() = default;

  AdbcStatement statement_{};
  std::atomic<bool> cancelled_{false};
  bool live_ = false;
};

}  // namespace mcp::adbc
