"""Fixture for a deployed client using only the original policy contract."""
import sys

from compat_store import IncompatiblePolicy, LegacyPolicy, Policies


def main(path, timeout, retries):
    client = Policies(path)
    try:
        client.write_legacy('relay', LegacyPolicy(int(timeout), int(retries)))
    except IncompatiblePolicy:
        print('incompatible timeout')
        return 2
    print(client.read_legacy('relay'))
    return 0


if __name__ == '__main__':
    raise SystemExit(main(*sys.argv[1:]))
