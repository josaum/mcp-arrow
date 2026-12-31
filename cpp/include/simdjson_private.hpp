// simdjson, kept to the program that includes this.
//
// Arrow's libparquet.so (27.0.0) carries its own copy of simdjson and exports it under simdjson's own
// names. A program that links Parquet and also uses simdjson gets the two mixed when it is loaded: its
// calls bind to the copy inside libparquet.so, whatever version that is, while the code inlined from
// its own headers is of another. (The first sign here was a parser object leaked per message: the
// destructor found through the other version's table was not the destructor.)
//
// Including simdjson with hidden visibility makes every reference to it resolve inside this program,
// at link time. That needs simdjson's static library, which CMakeLists.txt asks for; with only the
// shared library the link fails, which is the point.

#pragma once

// What simdjson.h includes of the system's, first and with ordinary visibility.
#include <algorithm>
#include <atomic>
#include <cfloat>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <exception>
#include <iostream>
#include <limits>
#include <memory>
#include <ostream>
#include <sstream>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#if defined(__GNUC__) || defined(__clang__)
#pragma GCC visibility push(hidden)
#endif
#include <simdjson.h>
#if defined(__GNUC__) || defined(__clang__)
#pragma GCC visibility pop
#endif
