"""Exercise the decoder's clock without sleeping or changing live decoder state."""
import shutil
import subprocess
from pathlib import Path

import pytest


@pytest.mark.skipif(not shutil.which("cc"), reason="requires a C compiler")
def test_native_filter_rotation_and_growth(tmp_path):
    native = Path(__file__).resolve().parents[1] / "native"
    binary = tmp_path / "expiry"
    harness = """
        #include <assert.h>
        #include "decode_api.c"

        int main(void) {
            icaoFilterInit();
            rotate_icao_filter(100);
            icaoFilterAdd(42);
            rotate_icao_filter(160);
            // Force growth with an address still in the previous table.
            for (unsigned i = 100; i < 200; i++) icaoFilterAdd(i);
            rotate_icao_filter(219);
            assert(icaoFilterTest(42));
            rotate_icao_filter(220);
            assert(!icaoFilterTest(42));
            assert(icaoFilterTest(199));
            icaoFilterAdd(300);
            rotate_icao_filter(500);
            assert(!icaoFilterTest(199));
            assert(!icaoFilterTest(300));
            icaoFilterDestroy();
            return 0;
        }
    """
    subprocess.run(
        ["cc", "-ffunction-sections", "-Wl,--gc-sections", "-I", native,
         "-x", "c", "-", native / "icao_filter.c", "-o", binary],
        input=harness, text=True, check=True,
    )
    subprocess.run([binary], check=True)
