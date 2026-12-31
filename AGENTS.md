# Agent Guide

## Repository Purpose

This repository is a long-lived fork of `VictoriaMetrics/operator`. It contains intentional custom behavior and is used to build custom operator and config-reloader images.

Do not treat every difference from upstream as a defect. Preserve intentional fork behavior when fixing bugs, resolving conflicts, or synchronizing with upstream.

## Remotes and Branch Roles

- `origin` is the fork at `github.com/z2665/operator`.
- `upstream` is the official repository at `github.com/VictoriaMetrics/operator`.
- `master` is the shared, customized main branch. It tracks `origin/master` and is the base for custom development and releases.
- `upstream/master` is the official upstream tracking branch. Never commit directly to it or push to `upstream`.
- `feat/*` and `fix/*` are short-lived branches for custom changes.
- `sync/*` are optional short-lived branches for reviewing and validating larger upstream updates.
- `release/*` branches are optional and should only be used when an older release needs maintenance while `master` moves forward.

Do not maintain separate long-lived branches for operator and config-reloader. They share this repository and should use the same customized main branch.

Before changing branches, inspect the current state and preserve any existing work:

```bash
git status --short --branch
git remote -v
```

Do not commit, push, reset, rebase, or force-push unless the user has asked for that operation.

## Custom Development Workflow

Start custom work from the latest customized main branch:

```bash
git switch master
git pull --ff-only origin master
git switch -c feat/<short-description>
```

Use `fix/<short-description>` for bug fixes. Keep each branch focused on one change, and keep custom development separate from upstream synchronization.

Open pull requests from feature or fix branches into `origin/master`. Normal feature and fix pull requests may be squash-merged. Avoid committing directly to `master` unless the user explicitly requests it.

When changing code:

- Follow the existing project structure, naming, and generated-code conventions.
- Add or update tests when the project already covers the affected behavior.
- Update CRDs, generated code, and documentation when the corresponding APIs or behavior change.
- Review generated diffs instead of reverting them automatically.
- Do not commit local build or test artifacts such as `bin/` and `cover.out`.

Run the relevant checks before delivery. For code changes, the standard checks are:

```bash
make test
make lint
```

`make test` regenerates manifests and code, runs formatting and vet checks, and executes the non-e2e Go tests, including `api/operator/...`. If code generation produces changes, inspect and include the relevant files. Remove only temporary artifacts created by the current task.

If a tool or test environment is unavailable, report the limitation explicitly. In particular, an envtest setup failure must be reported even if the surrounding Make target exits successfully.

When build logic changes, also verify the affected binaries:

```bash
make build-operator
make build-config-reloader
```

## Synchronizing with Upstream

Use merge commits to update the customized `master`. Do not rebase `master` onto `upstream/master`, reset `master` to upstream, or force-push it during routine synchronization.

First inspect the remaining custom delta and incoming changes:

```bash
git fetch origin --prune
git fetch upstream --tags --prune
git rev-list --left-right --count master...upstream/master
git diff --stat upstream/master...master
git log --oneline master..upstream/master
```

Then synchronize from a clean, current main branch:

```bash
git switch master
git pull --ff-only origin master
git merge --no-ff upstream/master
make test
make lint
```

Resolve conflicts by combining upstream fixes with the intentional custom behavior. Inspect both sides of each conflict and the related tests. Do not resolve whole files with `ours` or `theirs` without understanding the custom changes.

For a larger or higher-risk update, create a `sync/upstream-<version>` branch from `master`, merge `upstream/master` there, and validate the result before merging it into `master`. Preserve upstream history with a merge commit; do not squash an upstream synchronization pull request.

Push the updated main branch only when requested:

```bash
git push origin master
```

After synchronization, confirm that the custom changes still exist and that the worktree is clean:

```bash
git diff --stat upstream/master...master
git status --short --branch
```

## Custom Builds and Releases

Build operator and config-reloader from the same validated commit on `master`. Record the upstream base version and the custom release number in release notes and tags.

Use a Git tag such as `v0.76.0-custom.1`, with corresponding image tags:

- `v0.76.0-custom.1`
- `config-reloader-v0.76.0-custom.1`

The standard image build targets are:

```bash
make docker-build ORG=<organization> TAG=<operator-image-tag>
make docker-build-config-reloader ORG=<organization> TAG=<version-without-config-reloader-prefix>
```

The config-reloader target automatically prefixes the supplied tag with `config-reloader-`. Check custom workflow inputs and default image tags before starting a release build.

Do not push Git tags or container images unless the user explicitly requests it. Releases must be reproducible from a committed revision; do not release from uncommitted working-tree changes.

For staging and release images, use the `Custom Images` workflow (`.github/workflows/security-image.yml`). It builds both components for linux/amd64 and linux/arm64 and blocks publication on dependency, source, builder-image, or final-image HIGH/CRITICAL security findings. Do not bypass these checks or add ignores to make a build pass.

Use a unique `image-tag` for each published build. The workflow uses `<image-tag>` directly for the operator image and `config-reloader-<image-tag>` for the config-reloader image in GHCR. Do not add an `operator-` prefix to the operator image tag. The workflow can be run against a feature branch before its workflow changes reach `master`:

```bash
gh workflow run security-image.yml --ref <branch> -f image-tag=<image-tag> -f push=true
```

Use `push=false` to validate the build and scans without publishing. After publication, inspect both manifests and run both images with `--version`; local image verification does not replace staging acceptance.
