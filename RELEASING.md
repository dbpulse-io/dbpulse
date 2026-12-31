# Release dbpulse

Run the publishing steps after the maintainer approves the release. Work on
`sandbox`, keep the same tested SHA through promotion, and use ordinary
fast-forward pushes. The release recipe advances `main` after publication.

## Prepare and qualify the candidate

1. Fetch `origin`, switch to `sandbox`, and check that it contains the latest
   `origin/main` and `origin/develop` if `develop` already exists. Run
   `just test`, write release notes under `## Unreleased` in
   [CHANGELOG.md](CHANGELOG.md), and commit the preparation work. Push and
   wait for the **CI OK** job of **Test & Build** on that exact `sandbox` SHA.

   ```sh
   preparation=$(git rev-parse HEAD)
   git push origin "$preparation:refs/heads/sandbox"
   ```

2. From the clean, qualified `sandbox` tip, run one bump recipe. Use `just bump`
   for the next patch, `just bump-minor` for the next minor, or `just bump-major`
   for the next major. Review the resulting signed commit and push it.
   Wait for **CI OK** on the new `sandbox` SHA.

   ```sh
   just bump &&
     git show HEAD -- Cargo.toml Cargo.lock CHANGELOG.md &&
     candidate=$(git rev-parse HEAD) &&
   git push origin "$candidate:refs/heads/sandbox"
   ```

3. Check that `origin/sandbox` is still at `$candidate`. Create or
   fast-forward `develop` to that SHA and wait for **CI OK** on its
   **Test & Build** push run.

   ```sh
   test "$(git ls-remote origin refs/heads/sandbox | cut -f1)" = "$candidate" &&
     git push origin "$candidate:refs/heads/develop"
   bash .github/scripts/ci-ok-status.sh dbpulse-io/dbpulse "$candidate"
   ```

4. For the first release only, if `main` lacks `release.yml`, confirm the
   green `develop` SHA descends from `origin/main` and fast-forward `main`
   to that SHA. Confirm GitHub sees the Release workflow on the default
   branch and wait for **CI OK** on `main`.

   ```sh
   git fetch origin main &&
     git merge-base --is-ancestor FETCH_HEAD "$candidate" &&
     git push origin "$candidate:refs/heads/main"
   gh workflow view release.yml --repo dbpulse-io/dbpulse
   ```

## Publish and verify

Check the repository settings below, verify that `origin/develop` still points
to the qualified candidate, and run `just release`. Wait for its Release run to
complete. The workflow verifies and publishes a GitHub draft, creates the
version tag, publishes the GHCR image and crate, and records their digests.

```sh
test "$(git ls-remote origin refs/heads/develop | cut -f1)" = "$candidate" &&
  version=$(cargo metadata --no-deps --locked --format-version 1 | jq -er '.packages[0].version') &&
  just release
```

After Release succeeds, verify the published version.

```sh
git ls-remote origin refs/heads/main "refs/tags/$version"
gh release view "$version" --repo dbpulse-io/dbpulse
bash .github/scripts/crates-io-checksum.sh dbpulse "$version"
```

Check that the tag and `main` point to the candidate and that the release
includes the expected archives, packages, crate, and `SHA256SUMS`.
Compare the crates.io checksum with the GitHub release's crate checksum.
Verify an anonymous pull of `ghcr.io/dbpulse-io/dbpulse:$version` and compare
the OCI index digest with the Release job summary.

If a run fails after the tag is created, keep `develop` at the candidate SHA.
Inspect the run that published the tag, the release assets, and which registry
uploads succeeded. After resolving the cause, rerun `just release` to resume
that run's failed jobs and verify the existing artifacts. A tagged release
that needs code changes requires a new version after the current run has been
accounted for. Keep the published tag in place.

## Maintainer settings

- Configure crates.io Trusted Publishing for `dbpulse-io/dbpulse`,
  workflow `release.yml`, with the environment field empty.
- Enable Actions and allow the actions used by the workflows. The release jobs
  request their own `contents`, `packages`, `id-token`, and `attestations`
  write permissions.
- Keep `main` as the default branch. Require GitHub Actions **CI OK** and
  signed, linear commits on `develop` and `main`. Allow the tested SHA to
  fast-forward both branches and let the Release workflow create version tags.
- Verify local Git signing and install Bash, Git, Just, jq, Cargo Edit
  (`cargo set-version`), GitHub CLI, and the test tools listed in
  [AGENTS.md](AGENTS.md).
- Allow public GHCR packages and set the new image's visibility after
  publication. Verify the image can be pulled anonymously.
- Configure `CODECOV_TOKEN` and enable the repository in Codecov and
  Coveralls if coverage reporting is wanted. Check the README coverage badge
  after the first successful upload from `main`.
