// An ADBC driver that prints to stdout when it is loaded, and opens nothing. The tests load it to see that
// what a driver prints does not end up between the messages of the protocol.

#include <arrow-adbc/adbc.h>

#include <cstdio>
#include <cstring>

namespace {

void Release(AdbcError* error) {
  delete[] error->message;
  *error = {};
}

}  // namespace

extern "C" __attribute__((visibility("default"))) AdbcStatusCode NoisyDriverInit(int, void*, AdbcError* error) {
  std::puts("noisy driver: hello, stdout");
  std::fflush(stdout);
  if (error != nullptr) {
    constexpr char kWhy[] = "this driver only prints";
    error->message = new char[sizeof(kWhy)];
    std::memcpy(error->message, kWhy, sizeof(kWhy));
    error->release = &Release;
  }
  return ADBC_STATUS_INTERNAL;
}
