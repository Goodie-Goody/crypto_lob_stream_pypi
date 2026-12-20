# Exact versions for GitHub's workflows

`tests.txt` and `build.txt` pin every package the tests and the release build install, with checksums, so a
changed or tampered package can't slip in. They are made from the `.in` files; Dependabot updates them weekly.
To remake them by hand (from this folder):

    uv pip compile --universal --python-version 3.10 --generate-hashes tests.in -o tests.txt
    uv pip compile --universal --python-version 3.10 --generate-hashes build.in -o build.txt

If you add a dependency to `pyproject.toml`, add it to `tests.in` too.
