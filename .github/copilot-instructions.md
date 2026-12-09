Follow all repository guidelines in `AGENTS.md` and `CONTRIBUTING.md`:

- **Git**: You may stage files (`git add`), but never run `git commit` or `git push` unless explicitly instructed. Use imperative mood (< 72 chars) for suggested commit message subjects.
- **C++**: C++17 only, 4-space indent, 120-column limit (`.clang-format`), `const&` for unmodified params, `override` on virtual overrides, `nullptr` instead of `NULL`. Run `make format` after C++ edits.
- **General**: Keep code/docs clear and concise; comments should explain *why*, not *what*.
- **Verification**: Run relevant `make test`, `make test-cpp`, `make test-python`, `make integration-test`, and `make lint` checks after changes.
