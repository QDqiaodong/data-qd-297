import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from compat_store import CurrentPolicy, LegacyPolicy, Policies


LEGACY = Path(__file__).with_name('legacy_client.py')


def exercise(path):
    def legacy(timeout, retries):
        return subprocess.run([sys.executable, '-B', str(LEGACY), str(path), str(timeout), str(retries)],
                              capture_output=True, text=True, timeout=5)

    first = legacy(3, 1)
    assert first.returncode == 0 and first.stdout.strip() == str(LegacyPolicy(3, 1)), first
    new_client = Policies(path)
    assert new_client.read_current('relay') == CurrentPolicy(3, 1, None)
    new_client.write_current('relay', CurrentPolicy(3, 2, 2200))
    updated = legacy(4, 4)
    assert updated.returncode == 0 and updated.stdout.strip() == str(LegacyPolicy(4, 4)), updated
    rejected = legacy(2, 9)
    assert rejected.returncode == 2 and rejected.stdout.strip() == 'incompatible timeout', rejected
    return Policies(path).read_current('relay')


if __name__ == '__main__':
    with TemporaryDirectory() as tmp:
        assert exercise(Path(tmp) / 'policies.db') == CurrentPolicy(4, 4, 2200)
        print('legacy_timeout=4 retries=4 jitter_ms=2200 incompatible_write=rejected')
