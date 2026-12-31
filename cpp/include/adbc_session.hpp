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
#include <cctype>
#include <memory>
#include <string>
#include <string_view>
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
    // The database's own five-character code, when it gave one: it says what went wrong more exactly than words do.
    const std::string_view state(error_.sqlstate, sizeof(error_.sqlstate));
    const bool coded = state != "00000" && std::all_of(state.begin(), state.end(), [](unsigned char c) { return std::isalnum(c) != 0; });
    return arrow::Status::IOError(step, ": ", detail, coded ? " (SQLSTATE " : "", coded ? state : std::string_view(), coded ? ")" : "");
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
  std::string option;  // "uri", or "path" for DuckDB
  std::string value;
};

inline arrow::Result<Target> ResolveTarget(std::string_view uri) {
  const std::string scheme = SchemeOf(uri);
  if (scheme.empty()) return arrow::Status::Invalid("'uri' must look like scheme://..., for example postgresql://host/db or profile://name");
  const std::string rest(uri.substr(scheme.size() + 3));
  const std::string whole(uri);
  if (scheme == "profile") {
    // A profile names the driver library to load, so only the profiles in this machine's own profile
    // directories are reachable: a name, never a path to a file somebody could have written.
    const bool plain = !rest.empty() && rest.front() != '.' &&
                       std::all_of(rest.begin(), rest.end(), [](unsigned char c) { return std::isalnum(c) || c == '_' || c == '-' || c == '.'; });
    if (!plain) return arrow::Status::Invalid("A profile is named with letters, digits, '_', '-' and '.' only, as in profile://warehouse");
    return Target{{}, "", "uri", whole};
  }
  if (scheme == "postgresql" || scheme == "postgres") return Target{{"postgresql", "adbc_driver_postgresql"}, "", "uri", whole};
  if (scheme == "mssql" || scheme == "sqlserver") return Target{{"mssql"}, "", "uri", "mssql://" + rest};
  if (scheme == "mysql" || scheme == "mariadb") return Target{{"mysql"}, "", "uri", "mysql://" + rest};
  if (scheme == "databricks") return Target{{"databricks"}, "", "uri", whole};
  if (scheme == "duckdb") return Target{{"duckdb"}, "duckdb_adbc_init", "path", rest.empty() ? ":memory:" : rest};
  if (scheme == "sqlite") return Target{{"sqlite", "adbc_driver_sqlite"}, "", "uri", rest.empty() ? ":memory:" : rest};
  if (scheme == "flightsql") return Target{{"flightsql", "adbc_driver_flightsql"}, "", "uri", "grpc+tcp://" + rest};
  if (scheme == "flightsql+tls") return Target{{"flightsql", "adbc_driver_flightsql"}, "", "uri", "grpc+tls://" + rest};
  return Target{{}, "", "uri", whole};
}

/// A loaded driver and an open database.
class Database {
 public:
  Database(const Database&) = delete;
  Database& operator=(const Database&) = delete;
  ~Database() {
    Problem ignored;
    if (live_) AdbcDatabaseRelease(&database_, ignored.slot());
  }

  static arrow::Result<std::shared_ptr<Database>> Open(const Target& target) {
    arrow::Status opened;
    for (size_t i = 0; i < std::max<size_t>(1, target.drivers.size()); ++i) {
      std::shared_ptr<Database> database(new Database());
      bool driver_missing = false;
      opened = database->Init(target, target.drivers.empty() ? nullptr : &target.drivers[i], &driver_missing);
      if (opened.ok()) return database;
      if (!driver_missing) break;
    }
    return opened;
  }

  AdbcDatabase* get() { return &database_; }
  /// The name the driver was loaded by, when this file chose it.
  [[nodiscard]] const std::string& driver() const { return driver_; }

 private:
  Database() = default;

  arrow::Status Init(const Target& target, const std::string* driver, bool* driver_missing) {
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
    ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcDatabaseSetOption(&database_, target.option.c_str(), target.value.c_str(), problem.slot()), "Could not set the source"));
    const AdbcStatusCode code = AdbcDatabaseInit(&database_, problem.slot());
    // The driver manager loads the driver here, and says NOT_FOUND when no manifest or library has that name.
    *driver_missing = code == ADBC_STATUS_NOT_FOUND;
    return problem.ToStatus(code, driver != nullptr ? "Could not open the '" + *driver + "' driver" : std::string("Could not open the source"));
  }

  AdbcDatabase database_{};
  bool live_ = false;
  std::string driver_;
};

/// One connection. It keeps its database open for as long as it lives.
class Connection {
 public:
  Connection(const Connection&) = delete;
  Connection& operator=(const Connection&) = delete;
  ~Connection() {
    Problem ignored;
    if (live_) AdbcConnectionRelease(&connection_, ignored.slot());
  }

  static arrow::Result<std::unique_ptr<Connection>> Open(std::shared_ptr<Database> database) {
    std::unique_ptr<Connection> connection(new Connection(std::move(database)));
    Problem problem;
    ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcConnectionNew(&connection->connection_, problem.slot()), "Could not connect"));
    connection->live_ = true;
    ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcConnectionInit(&connection->connection_, connection->database_->get(), problem.slot()), "Could not connect"));
    return connection;
  }

  AdbcConnection* get() { return &connection_; }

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

 private:
  explicit Connection(std::shared_ptr<Database> database) : database_(std::move(database)) {}

  std::shared_ptr<Database> database_;
  AdbcConnection connection_{};
  bool live_ = false;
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
    ARROW_RETURN_NOT_OK(problem.ToStatus(AdbcStatementNew(connection.get(), &statement->statement_, problem.slot()), "Could not prepare the statement"));
    statement->live_ = true;
    return statement;
  }

  AdbcStatement* get() { return &statement_; }

  arrow::Status SetOption(const char* key, const std::string& value) {
    Problem problem;
    return problem.ToStatus(AdbcStatementSetOption(&statement_, key, value.c_str(), problem.slot()), std::string("The driver did not accept ") + key);
  }

 private:
  Statement() = default;

  AdbcStatement statement_{};
  bool live_ = false;
};

}  // namespace mcp::adbc
