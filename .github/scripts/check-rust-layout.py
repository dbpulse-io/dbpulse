"""Check module filenames, introductions, and standalone test file lengths."""

from pathlib import Path


root = Path(__file__).resolve().parents[2]
paths = [
    root / "build.rs",
    *(root / "src").rglob("*.rs"),
    *(root / "tests").rglob("*.rs"),
]
errors = []
for path in sorted(paths):
    relative = path.relative_to(root)
    source = path.read_text(encoding="utf-8")
    if not source.lstrip().startswith("//!"):
        errors.append(f"{relative}: start with a module description using //!")
    if path.name == "mod.rs" and relative != Path("tests/common/mod.rs"):
        errors.append(f"{relative}: use a named module file beside its directory")
    if ("tests" in relative.parts or path.stem == "tests") and len(source.splitlines()) > 800:
        errors.append(f"{relative}: dedicated test files have a default limit of 800 lines")

if errors:
    raise SystemExit("\n".join(errors))
