/** What the packages of this repository have to agree on. Each of them writes it down by hand. */
import { readFileSync } from 'node:fs';
import { expect, it } from 'vitest';

const read = (path: string) => readFileSync(path, 'utf8');
/** What `pattern` finds in a file. If that is nothing, a text that says so, which is equal to nothing else. */
const find = (path: string, pattern: RegExp) => pattern.exec(read(path))?.[1] ?? `nothing in ${path}`;
const version: string = JSON.parse(read('package.json')).version;

it('has one version in all the places that carry one', () => {
  const lock = JSON.parse(read('package-lock.json'));
  const said = {
    'package-lock.json': lock.version,
    'package-lock.json, the package itself': lock.packages[''].version,
    'python/pyproject.toml': find('python/pyproject.toml', /^version = "([^"]+)"/m),
    // What the Flight client of the Python package tells a server that it is.
    'python/src/mcp_arrow/flight.py': find('python/src/mcp_arrow/flight.py', /"name": "arrow-flight", "version": "([^"]+)"/),
    // What the C++ server prints for --version, and tells its clients that it is.
    'cpp/CMakeLists.txt': find('cpp/CMakeLists.txt', /^project[(][a-z_]+ VERSION ([0-9.]+)/m),
  };
  expect(said).toEqual(Object.fromEntries(Object.keys(said).map((place) => [place, version])));
});

it('has one version of the envelope in all implementations, which the schema takes', () => {
  const inTypeScript = find('src/arrow/dataplane.ts', /^const VERSION = '([^']+)'/m);
  const said = {
    'python/src/mcp_arrow/envelope.py': find('python/src/mcp_arrow/envelope.py', /^VERSION = "([^"]+)"/m),
    'cpp/src/arrow_mcp_server.cpp': find('cpp/src/arrow_mcp_server.cpp', /kEnvelopeVersion = "([^"]+)"/),
  };
  expect(said).toEqual(Object.fromEntries(Object.keys(said).map((place) => [place, inTypeScript])));
  const schema = JSON.parse(read('docs/schemas/transport-envelope.schema.json'));
  expect(inTypeScript).toMatch(new RegExp(schema.properties.version.pattern));
});

it('has the license of the repository in the Python package', () => {
  // A Python package can only have files from its own directory, so the text is there twice.
  expect(read('python/LICENSE') === read('LICENSE'), 'python/LICENSE is not the LICENSE at the top').toBe(true);
});

// A release is the tag vX.Y.Z on a commit whose files say X.Y.Z. A run of CI for a tag has its name in these variables.
// The test is there only in such a run: CI takes a test that is skipped for a failure.
if (process.env.GITHUB_REF_TYPE === 'tag') {
  it('is tagged with its version', () => {
    expect(process.env.GITHUB_REF_NAME).toBe(`v${version}`);
  });
}
