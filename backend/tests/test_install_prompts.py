"""The documented install pipes install.sh into bash, so its prompts must not read standard input."""
import os
import pty
import re
import select
import subprocess
import time
from pathlib import Path

SCRIPT = (Path(__file__).parents[2] / "install.sh").read_text()
PROMPTS = re.search(r"# Step 4 .*?(?=# -+\n# Step 5 )", SCRIPT, re.S)[0]


def _run(tmp_path, terminal):
    """Pipe the settings step to bash, as curl does, with or without a controlling terminal."""
    (tmp_path / "backend").mkdir()
    (tmp_path / "backend/.env.example").write_text("BEAST_HOST=localhost\nBEAST_PORT=30005\nHOME_COUNTRY=\n")
    helpers = re.search(r"_red\(\).*?_die\(\)[^\n]*\n", SCRIPT, re.S)[0]
    script = f'set -euo pipefail\nINSTALL_DIR="{tmp_path}"\nIS_UPDATE=false\n{helpers}{PROMPTS}\necho finished\n'
    read, write = os.pipe()
    os.write(write, script.encode())
    os.close(write)
    if not terminal:
        done = subprocess.run(["bash"], stdin=read, capture_output=True, text=True, start_new_session=True, timeout=20)
        os.close(read)
        return done.returncode, done.stdout
    pid, tty = pty.fork()
    if pid == 0:
        os.dup2(read, 0)
        os.execvp("bash", ["bash"])
    os.close(read)
    output, answers, deadline = "", ["", "30105", "France"], time.monotonic() + 20
    while time.monotonic() < deadline:
        if not select.select([tty], [], [], 0.2)[0]:
            continue
        try:
            output += os.read(tty, 4096).decode()
        except OSError:
            break  # bash has gone
        if answers and output.endswith("]: "):
            os.write(tty, answers.pop(0).encode() + b"\n")
    os.close(tty)
    return os.waitstatus_to_exitcode(os.waitpid(pid, 0)[1]), output


def test_answers_come_from_the_terminal(tmp_path):
    code, output = _run(tmp_path, terminal=True)
    assert code == 0 and "finished" in output, output
    settings = [line for line in (tmp_path / "backend/.env").read_text().splitlines() if line and line[0] != "#"]
    assert settings == ["BEAST_HOST=localhost", "BEAST_PORT=30105", "HOME_COUNTRY=France"]


def test_without_a_terminal_it_stops_and_writes_nothing(tmp_path):
    code, output = _run(tmp_path, terminal=False)
    assert code == 1 and "No terminal" in output
    assert not (tmp_path / "backend/.env").exists()
