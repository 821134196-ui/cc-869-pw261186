"""项目入口：python -m delayq [host] [port]"""

import sys

from .server import serve

if __name__ == "__main__":
    host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 8000
    serve(host, port)
