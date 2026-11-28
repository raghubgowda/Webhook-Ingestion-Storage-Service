"""Static, non-executing checks: 3.11 grammar, unused imports, 3.12-only f-string syntax."""
import ast
import io
import pathlib
import re
import tokenize

SKIP_DIRS = {".venv", ".git", "__pycache__", ".pytest_cache"}
files = sorted(p for p in pathlib.Path(".").rglob("*.py") if not SKIP_DIRS & set(p.parts))
problems = []
review = []


def quote_of(token_text):
    body = token_text.lstrip("rRbBfFuU")
    return body[:3] if body[:3] in ('"""', "'''") else body[:1]


for path in files:
    source = path.read_text()
    tree = ast.parse(source, filename=str(path), feature_version=(3, 11))

    imported = {}
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                imported[(alias.asname or alias.name).split(".")[0]] = node.lineno
        elif isinstance(node, ast.ImportFrom) and node.module != "__future__":
            for alias in node.names:
                imported[alias.asname or alias.name] = node.lineno
    used = {n.id for n in ast.walk(tree) if isinstance(n, ast.Name)}
    strings = " ".join(
        n.value for n in ast.walk(tree) if isinstance(n, ast.Constant) and isinstance(n.value, str)
    )
    for name, line in sorted(imported.items(), key=lambda item: item[1]):
        if name in used:
            continue
        if re.search(rf"\b{re.escape(name)}\b", strings):
            review.append(f"{path}:{line}: {name} is only referenced inside string constants")
        else:
            problems.append(f"{path}:{line}: unused import {name}")

    open_quotes = []
    for token in tokenize.generate_tokens(io.StringIO(source).readline):
        if token.type == tokenize.FSTRING_START:
            quote = quote_of(token.string)
            if quote in open_quotes:
                problems.append(f"{path}:{token.start[0]}: f-string reuses an enclosing quote (3.12-only)")
            open_quotes.append(quote)
        elif token.type == tokenize.FSTRING_END:
            open_quotes.pop()
        elif open_quotes and token.type == tokenize.STRING:
            if quote_of(token.string) in open_quotes or "\\" in token.string:
                problems.append(
                    f"{path}:{token.start[0]}: string in an f-string field reuses a quote or has a backslash (3.12-only)"
                )
        elif open_quotes and token.type == tokenize.COMMENT:
            problems.append(f"{path}:{token.start[0]}: comment inside an f-string field (3.12-only)")
        elif open_quotes and token.type == tokenize.NL and len(open_quotes[-1]) == 1:
            problems.append(f"{path}:{token.start[0]}: newline inside a single-quoted f-string field (3.12-only)")

print(f"parsed {len(files)} files with the 3.11 grammar")
print("\n".join(problems) if problems else "no unused imports and no 3.12-only f-string constructs")
if review:
    print("needs a manual look:")
    print("\n".join(review))
