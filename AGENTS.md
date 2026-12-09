# Agent Guidelines for MAR

Follow these guidelines when working in this repository. For full contributor and CI details, see [`CONTRIBUTING.md`](CONTRIBUTING.md).

## Multi-Implementation Parity

- `rust/` is the Rust engine (`mar-core`) and default CLI binary (`./mar`); `cpp/` is the C++17 reference implementation (`./mar-cpp`).
- Changes to the archive binary format, headers, checksums, compression, or CLI behavior must stay in sync across `rust/` and `cpp/` unless the task is explicitly scoped to one.
- `python/` (`pymar`) wraps `rust/` (`mar-core`) via PyO3 (`python/src/py_bindings.rs`). If `rust/` changes, rebuild `pymar` (`make python`) so Python picks up the changes; expose new Rust APIs in `py_bindings.rs` when needed.

## Git & Workspace Hygiene

- **Never commit or push**: You may stage files (`git add`) when asked or appropriate, but **never run `git commit` or `git push`** even if the user explicitly asks you to.
- **Staging**: Stage only task-relevant paths (`git add <paths>`) — never `git add -A` or `git add .`.
- **No destructive git commands**: Never run `git reset --hard`, `git checkout --`, or `git clean` on existing changes.
- **Generated artifacts**: Never stage or commit `compile_commands.json`, `LINT_REPORT.*`, `mar`, `mar-cpp`, `target/`, or `build/`.
- **Commit messages**: When drafting or suggesting commit messages, use the imperative mood in the subject line (< 72 characters) and add a body explaining *why* or context beyond the diff when helpful.

## Code Style

- Keep code, tests, and documentation clean, clear, and concise.
- Comments should explain *why*, not *what*. If code needs a comment to explain what it does, simplify the code instead.
- **C++**:
  - C++17 only (no C++20 features).
  - 4-space indentation, no tabs, 120-character column limit (`.clang-format`).
  - Left-aligned pointers/references (`u8* ptr`, `const std::string& path`).
  - Include order (regrouped, case-sensitive, separated by blank lines): `"mar/..."` headers, then third-party `"..."` headers, then `<...>` system headers.
  - Prefer `const&` over copies for unmodified parameters; use `override` on all virtual overrides; use `nullptr` instead of `NULL`.
  - Run `make format` after editing C++ files.
- **Rust**: Follow standard `rustfmt` / `clippy` conventions.
- **Python**: Match existing style in `python/pymar/`.

## Building, Testing & Linting

Note that `make` only builds the Rust binary (`./mar`). Run the checks relevant to your changes:

- `make` / `make test` — build and test the Rust engine and default `mar` binary.
- `make cpp` / `make test-cpp` — build and test the C++ implementation (`./mar-cpp`, tests in `cpp/tests/test_main.cpp`).
- `make python` / `make test-python` — build and test `pymar` Python bindings.
- `make integration-test` — run CLI integration tests (`tests/integration_test.sh`).
- `make test-all` — run Rust, C++, integration, and Python test suites.
- `make format` — auto-format C++ sources with `clang-format`.
- `make lint` — run `clang-format --dry-run` and `clang-tidy` (requires `compile_commands.json` via `bear -- make` and LLVM 21 `clang-format-21` / `clang-tidy-21` to match CI).

When modifying format, checksum, or CLI behavior, add or update tests in both `rust/` and `cpp/tests/test_main.cpp`. Create any temporary test files in a temp directory and clean them up afterward.

## Repository Layout

- `rust/` — Rust engine (`mar-core`) and default CLI binary (`mar`)
- `cpp/` — C++17 reference implementation (`cpp/src`, `cpp/include/mar`, `cpp/tests`)
- `python/` — Python bindings (`pymar`, PyO3 wrapper around `mar-core`) and tests
- `tests/` — CLI integration tests (`integration_test.sh`) and fixtures
- `deps/` — Vendored third-party libraries (BLAKE3, hnswlib, nlohmann/json, etc.)
- `scripts/` — Helper scripts (linting, perf checks, diagrams)
- `benchmarks/` — Benchmark baselines and tooling
