# Branch work log: ostoimenov/private-pipx-home

- pipx 1.19.3 refuses to write into a venv when a directory on its path is world-writable; the GitHub runner image sets `PIPX_HOME=/opt/pipx` and makes `/opt` world-writable, so every Linux wheel build failed in "Build wheel".
- Pointed `PIPX_HOME`/`PIPX_BIN_DIR` at `runner.temp` for the cibuildwheel step and for the clang-tidy job (via `GITHUB_ENV`, since `runner` is not available in job-level `env`).
- Verified locally with pipx 1.19.3: a world-writable home reproduces the CI error for `pipx run cibuildwheel` and `pipx install cmake`; a private home fixes both.
