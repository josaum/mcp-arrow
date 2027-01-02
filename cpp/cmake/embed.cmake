# Writes a file as the initializers of a C++ array of char, one for every byte, 16 to a line:
#   cmake -DINPUT=<file> -DOUTPUT=<file> -P embed.cmake
# The build uses it to compile ui/table.html into the server as it is.
file(READ "${INPUT}" bytes HEX)
string(REGEX REPLACE "(................................)" "\\1\n" bytes "${bytes}")
string(REGEX REPLACE "([0-9a-f][0-9a-f])" "'\\\\x\\1'," bytes "${bytes}")
file(WRITE "${OUTPUT}" "${bytes}\n")
