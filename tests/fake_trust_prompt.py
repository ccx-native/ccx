"""Replay Claude 2.1.335's folder-trust prompt, then exec fake_claude on "Yes".

Down/Up redraw the selection with the captured bytes; Enter on "No, exit"
exits like Claude does, and Enter on "Yes" continues to the fake session.
"""
import os
import sys
import termios
import time
import tty
from pathlib import Path

here = Path(__file__).resolve().parent
frames = (here / "fixtures" / "claude_trust_prompt_2.1.335.bin").read_bytes()
opened, down, up = frames[:1435], frames[1435:1548], frames[1548:1649]
fd = sys.stdin.fileno()
saved = termios.tcgetattr(fd)
tty.setraw(fd)
os.write(1, opened)
on_yes, opened_at = False, time.monotonic()
try:
    while True:
        key = os.read(fd, 16)
        log = os.environ.get("FAKE_TRUST_LOG")
        if log:
            with open(log, "ab") as f:
                f.write(key + b"\n")
        if time.monotonic() - opened_at < .5:
            continue  # Claude ignores keys just after the prompt opens.
        if key == b"\x1b[B" and not on_yes:
            os.write(1, down)
            on_yes = True
        elif key == b"\x1b[A" and on_yes:
            os.write(1, up)
            on_yes = False
        elif key in (b"\r", b"\n"):
            break
finally:
    termios.tcsetattr(fd, termios.TCSADRAIN, saved)
if not on_yes:
    sys.exit(1)
os.execv(sys.executable, [sys.executable, str(here / "fake_claude.py"), *sys.argv[1:]])
