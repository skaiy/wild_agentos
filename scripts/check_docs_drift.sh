#!/usr/bin/env bash
# Fail when README/quickstart docs point at missing files or commands.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

python3 - <<'PY'
from pathlib import Path
import re
import sys

root = Path(".")
errors = []

required = [
    Path("scripts/quickstart.sh"),
    Path("scripts/local_echo_llm.py"),
    Path("scripts/check_docs_drift.sh"),
    Path("docs/00-quickstart.md"),
    Path("docs/00-quickstart.zh.md"),
    Path("Makefile"),
    Path("scripts/native_build_env.sh"),
    Path("scripts/test_local_echo_llm.py"),
    Path("scripts/mint_local_token.sh"),
    Path("scripts/test_mint_local_token.sh"),
    Path("scripts/claims-smoke.sh"),
    Path(".env.example"),
]
for path in required:
    if not path.exists():
        errors.append(f"missing required onboarding file: {path}")

for path in (
    Path("scripts/quickstart.sh"),
    Path("scripts/check_docs_drift.sh"),
    Path("scripts/local_echo_llm.py"),
    Path("scripts/native_build_env.sh"),
    Path("scripts/test_local_echo_llm.py"),
    Path("scripts/mint_local_token.sh"),
    Path("scripts/test_mint_local_token.sh"),
    Path("scripts/claims-smoke.sh"),
):
    if path.exists() and not (path.stat().st_mode & 0o111):
        errors.append(f"{path} is not executable")

# Every docs/*.md except a few historical English-only pages must have a pair.
english_only_ok = {
    "docs/19-a2a-outbound.md",
    "docs/19-private-deploy-benchmark.md",
}
for path in sorted(Path("docs").glob("*.md")):
    name = path.name
    if name.endswith(".zh.md"):
        pair = Path("docs") / name.replace(".zh.md", ".md")
        if not pair.exists():
            errors.append(f"Chinese doc has no English pair: {path}")
        continue
    if str(path) in english_only_ok:
        continue
    pair = Path("docs") / (path.stem + ".zh.md")
    if path.name in {"CODE_OF_CONDUCT.md"}:
        pair = Path("docs/CODE_OF_CONDUCT.zh.md")
    if not pair.exists():
        errors.append(f"English doc has no Chinese pair: {path}")

link_re = re.compile(r"\[[^\]]*\]\(([^)]+)\)")
files = [
    Path("README.md"),
    Path("README.zh.md"),
    Path("docs/00-quickstart.md"),
    Path("docs/00-quickstart.zh.md"),
    Path("CONTRIBUTING.md"),
]
for file in files:
    if not file.exists():
        errors.append(f"missing {file}")
        continue
    text = file.read_text(encoding="utf-8")
    for match in link_re.finditer(text):
        target = match.group(1).strip()
        if target.startswith(("http://", "https://", "mailto:", "#")):
            continue
        target = target.split("#", 1)[0]
        if not target:
            continue
        resolved = (file.parent / target).resolve()
        try:
            resolved.relative_to(root.resolve())
        except ValueError:
            errors.append(f"{file}: link escapes the repo: {target}")
            continue
        if not resolved.exists():
            errors.append(f"{file}: broken link {target}")

# Documented commands that must stay real.
needles = {
    Path("README.md"): ["./scripts/quickstart.sh", "wild-agent-os-core doctor", "wild-agent-os-core --help", "docs/00-quickstart.md", "./scripts/mint_local_token.sh", "build-essential", "libstdc++", "Arch Linux", "WSL", "0.0.0.0:50051", "127.0.0.1:50051"],
    Path("README.zh.md"): ["./scripts/quickstart.sh", "wild-agent-os-core doctor", "wild-agent-os-core --help", "docs/00-quickstart.zh.md", "./scripts/mint_local_token.sh", "build-essential", "libstdc++", "Arch Linux", "WSL", "0.0.0.0:50051", "127.0.0.1:50051"],
    Path("docs/00-quickstart.md"): ["./scripts/quickstart.sh", "local echo", "./scripts/mint_local_token.sh", "wild-agent-os-core doctor", "Arch Linux", "WSL", "127.0.0.1:50051", "0.0.0.0:50051", "*.jwt", "*.auth.header", "AGENTOS_AUTH_MODE", ".JWT", ".AUTH.HEADER", ";jsessionid="],
    Path("docs/00-quickstart.zh.md"): ["./scripts/quickstart.sh", "./scripts/mint_local_token.sh", "wild-agent-os-core doctor", "[local-echo]", "Arch Linux", "WSL", "127.0.0.1:50051", "0.0.0.0:50051", "*.jwt", "*.auth.header", "AGENTOS_AUTH_MODE", ".JWT", ".AUTH.HEADER", ";jsessionid="],
    Path(".env.example"): ["AGENTOS_JWT_SECRET", "./scripts/quickstart.sh", "AGENT_OS_GATEWAY_API_KEY", "AGENT_OS_EMBEDDING_ENABLED"],
    Path("CONTRIBUTING.md"): ["cd wild_agentos", "1.92.0", "make build", "libstdc++", "AGENTOS_JWT_SECRET", "./scripts/mint_local_token.sh"],
    Path("Makefile"): ["quickstart", "doctor", "docs-drift", "mint-token"],
}
for file, items in needles.items():
    if not file.exists():
        continue
    text = file.read_text(encoding="utf-8")
    for item in items:
        if item not in text:
            errors.append(f"{file}: expected to mention {item!r}")

makefile = Path("Makefile").read_text(encoding="utf-8") if Path("Makefile").exists() else ""
for target in ("quickstart:", "doctor:", "docs-drift:", "mint-token:"):
    if target not in makefile:
        errors.append(f"Makefile missing target {target[:-1]}")

compose = Path("docker-compose.yml").read_text(encoding="utf-8") if Path("docker-compose.yml").exists() else ""
if 'AGENT_OS_API_GRPC_ADDR: "0.0.0.0:50051"' not in compose:
    errors.append("docker-compose.yml must set AGENT_OS_API_GRPC_ADDR to 0.0.0.0:50051")

claims_smoke = Path("scripts/claims-smoke.sh").read_text(encoding="utf-8") if Path("scripts/claims-smoke.sh").exists() else ""
if '"roles": roles' not in claims_smoke and "'roles': roles" not in claims_smoke:
    errors.append("scripts/claims-smoke.sh must mint JWTs with a roles claim")
if "required_role" not in claims_smoke:
    errors.append("scripts/claims-smoke.sh must keep a negative check for a token without DA")

# GNU time is optional on developer machines. Scripts must not invoke it.
gnu_time = "/" + "usr/bin/time"
for path in [Path("Makefile"), *sorted(Path("scripts").glob("*.sh")), *sorted(Path(".github/workflows").glob("*.yml"))]:
    if not path.exists() or path.name == "check_docs_drift.sh":
        continue
    text = path.read_text(encoding="utf-8")
    if gnu_time in text:
        errors.append(f"{path} must not depend on GNU time")

if errors:
    print("docs drift check failed:")
    for error in errors:
        print(f"  - {error}")
    sys.exit(1)
print("docs drift check passed")
PY
