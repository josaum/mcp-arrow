"""Downloads the released leio-code command, checks it, and prints where it is.

    export LEIO_CODE=$(python integrations/leio-code/fetch_leio_code.py <directory>)

The tests against the real command and the benchmark read LEIO_CODE.
"""

import sys
from pathlib import Path

from mcp_arrow.leio_fetch import LEIO_CODE, NotFetched, fetch

if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    try:
        print(fetch(Path(sys.argv[1]), LEIO_CODE))
    except NotFetched as why:
        sys.exit(str(why))
