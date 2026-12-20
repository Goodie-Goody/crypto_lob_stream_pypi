# Exact versions for GitHub's workflows

`tests.txt` and `build.txt` pin every package the tests and the release build install, with checksums, so a
changed or tampered package can't slip in. That includes the build tools (`setuptools`, `wheel`): the workflows
build without isolation, so nothing is downloaded outside these files. Dependabot updates them weekly.

They are made from the `.in` files with pip-tools on Python 3.10 (the oldest Python we test). To remake them
by hand, from this folder:

    pip install "pip-tools==7.5.3"
    pip-compile --generate-hashes --allow-unsafe --strip-extras tests.in
    pip-compile --generate-hashes --allow-unsafe --strip-extras build.in

If you add a dependency to `pyproject.toml`, add it to `tests.in` too.
