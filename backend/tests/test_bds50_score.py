"""Check the private BDS 5,0 score without changing the shared library API."""

import shutil
import subprocess
from pathlib import Path

import pytest


@pytest.mark.skipif(not shutil.which("cc"), reason="requires a C compiler")
def test_bds50_speed_penalty(tmp_path):
    native = Path(__file__).resolve().parents[1] / "native"
    binary = tmp_path / "score"
    harness = """
        #include <stdio.h>
        #include "comm_b.c"

        int main(void) {
            // Valid roll, track and speeds. GS = 400 kt, TAS in 2 kt steps.
            struct modesMessage mm = {.MB = {0x80, 0x10, 0x01, 50, 0, 0x04, 0}};
            int speeds[] = {248, 250, 400, 550, 552};
            for (int i = 0; i < 5; ++i) {
                int tas = speeds[i];
                mm.MB[5] = 0x04 | ((tas / 2) >> 8);
                mm.MB[6] = (tas / 2) & 0xff;
                printf("%d ", decodeBDS50(&mm, false));
            }
            return 0;
        }
    """
    subprocess.run(
        ["cc", "-ffunction-sections", "-Wl,--gc-sections", "-I", native,
         "-x", "c", "-", "-lm", "-o", binary],
        input=harness, text=True, check=True,
    )
    scores = list(map(int, subprocess.check_output([binary]).split()))
    baseline = scores[2]
    assert baseline > 6
    assert scores == [baseline - 6] + [baseline] * 3 + [baseline - 6]
