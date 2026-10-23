"""Checks that every method in main sources has a // comment directly above it.

Annotations may sit between the comment and the method. Constructors are not checked.
Usage: python scripts/check-method-comments.py [root]
Exit code 1 lists every method without a comment.
"""
import pathlib
import re
import sys

root = pathlib.Path(sys.argv[1] if len(sys.argv) > 1 else ".")
MODIFIERS = r"(?:(?:public|protected|private|static|final|abstract|synchronized|default|native)\s+)*"
METHOD = re.compile(
    r"^\s+" + MODIFIERS + r"(?:<[^>]+>\s+)?(\w[\w.<>\[\]?, ]*?)\s+(\w+)\s*\([^;=]*$"
)
MODIFIER_WORDS = {"public", "protected", "private", "static", "final", "abstract", "synchronized"}
NOT_METHOD = re.compile(r"^\s*(return|new|throw|else|if|for|while|switch|case|try|catch|do|yield)\b")

missing = []
for path in sorted(root.glob("velokv-*/src/main/java/**/*.java")):
    lines = path.read_text(encoding="utf-8").splitlines()
    for i, line in enumerate(lines):
        if NOT_METHOD.match(line) or "=" in line.split("(")[0] or line.strip().startswith("//"):
            continue
        m = METHOD.match(line)
        if m and m.group(1).strip() in MODIFIER_WORDS:
            continue  # constructor
        if not m or not (line.rstrip().endswith("{") or line.rstrip().endswith("(")
                         or line.rstrip().endswith(",") or line.rstrip().endswith(";")):
            continue
        indent = len(line) - len(line.lstrip())
        if indent % 2 != 0 or indent > 8:
            continue
        j = i - 1
        while j >= 0 and lines[j].strip().startswith("@"):
            j -= 1
        if j < 0 or not lines[j].strip().startswith("//"):
            missing.append(f"{path.relative_to(root)}:{i + 1}: {line.strip()}")

for m in missing:
    print(m)
print(f"{len(missing)} method(s) without a // comment")
sys.exit(1 if missing else 0)
