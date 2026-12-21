# Releasing the SDKs

Both SDKs publish from [.github/workflows/sdk-release.yml](../.github/workflows/sdk-release.yml)
when their tag is pushed. Nothing is published without a maintainer's
approval of the job's GitHub environment.

## One-time setup

1. **GitHub environments.** In the repository's Settings > Environments,
   create `npm` and `pypi`, each with *Required reviewers* (a maintainer)
   and *Deployment tags* limited to `sdk-ts-v*` and `sdk-py-v*`
   respectively.
2. **npm.** Create the `typhon-sdk` package's trusted publisher on
   npmjs.com (package Settings > Trusted publishing > GitHub Actions):
   repository `dipjyotimetia/typhon`, workflow `sdk-release.yml`,
   environment `npm`. A trusted publisher can only be added to a package
   that exists, so the first release (0.1.0) goes through the same workflow
   with a one-off token: create a granular access token on npmjs.com
   (*Read and write*, expiring in a day), store it as the secret
   `NPM_BOOTSTRAP_TOKEN` of the `npm` environment, push the tag and approve
   the job. Then delete the secret and the token, add the trusted
   publisher, and turn on *Require two-factor authentication and disallow
   tokens*. Do not publish from a laptop: such a release has no provenance.
3. **PyPI.** Add a pending trusted publisher on pypi.org (Account >
   Publishing): project `typhon-sdk`, owner `dipjyotimetia`, repository
   `typhon`, workflow `sdk-release.yml`, environment `pypi`. The first
   tagged release creates the project.

No registry token is stored in GitHub: both registries trust the workflow
through OpenID Connect, and both record provenance (npm provenance, PyPI
attestations) that links each artifact to the commit and workflow run.

## A release

1. Update the version: `sdk/typescript/package.json` and `SDK_VERSION` in
   `sdk/typescript/src/version.ts` (a test keeps them equal), or
   `__version__` in `sdk/python/src/typhon_sdk/_version.py`. A pre-release
   is `0.2.0-rc.1` for npm and `0.2.0rc1` for Python.
2. Move the SDK's CHANGELOG entries from Unreleased to the version.
3. Merge to main, then tag the merge commit and push the tag:

   ```sh
   git tag -s sdk-ts-v0.2.0 -m "typhon-sdk (TypeScript) 0.2.0" && git push origin sdk-ts-v0.2.0
   git tag -s sdk-py-v0.2.0 -m "typhon-sdk (Python) 0.2.0" && git push origin sdk-py-v0.2.0
   ```

4. The workflow checks that the tagged commit is on main and the tag
   matches the package version, checks the generated code, runs both SDKs'
   echo adapters against the engine and the SDK's own checks, builds the
   package once, and waits for approval in the
   `npm` or `pypi` environment. Approve it to publish the artifact it
   built. A pre-release goes to npm's `next` dist-tag.

A dry run (Actions > SDK release > Run workflow) builds and checks both
packages and publishes nothing.

## Checking a published package

```sh
npm view typhon-sdk@0.2.0 --json | jq .dist.attestations   # provenance
npm audit signatures
pip download typhon-sdk==0.2.0 --no-deps && python -m pip install typhon-sdk==0.2.0
```

PyPI shows each file's attestation on the project's *Download files* page.
