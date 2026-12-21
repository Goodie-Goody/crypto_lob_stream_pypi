# Security policy

## Reporting a problem

Please don't open a public issue. Use GitHub's private reporting (**Security** tab, then **Report a vulnerability**)
or email **drkalugoodness@gmail.com** with what you found and how to reproduce it.

You'll get a reply within 7 days. Once the problem is confirmed, a fix is released as soon as possible, and you are
credited in the release notes unless you prefer not to be.

## Supported versions

Only the latest release gets security fixes. Please upgrade before reporting.

## What to know

- This package reads public market data only. It never needs an exchange API key, so treat anything that asks
  you for one as fake.
- Releases are built by GitHub Actions and published to PyPI with trusted publishing, so no upload token exists
  that could leak. The workflows' actions and the packages they install are pinned to exact versions.
