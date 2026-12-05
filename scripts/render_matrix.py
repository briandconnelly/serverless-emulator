"""Rewrite the compatibility matrix in README.md from the feature registry."""

from pathlib import Path

from serverless_emulator.registry import render_matrix

README = Path(__file__).resolve().parent.parent / "README.md"
START = "<!-- matrix:start -->\n"
END = "\n<!-- matrix:end -->"


def main() -> None:
    text = README.read_text()
    start = text.index(START) + len(START)
    end = text.index(END)
    README.write_text(text[:start] + render_matrix() + text[end:])


if __name__ == "__main__":
    main()
