# Releasing ChDB.jl

ChDB.jl is released through Julia's [General registry](https://github.com/JuliaRegistries/General).
It is not registered yet.

## A release

1. If the engine changes, regenerate `Artifacts.toml` for the chdb-core release the package was
   tested with:

   ```sh
   julia scripts/update_artifacts.jl X.Y.Z
   ```

   Use a stable release only. Once a ChDB version is registered, the Julia package servers mirror its
   artifacts, so the tarballs it points at must never change or disappear. Release candidate and nightly
   assets do not meet that bar.
2. Bump `version` in `Project.toml`. A registered version may only step by 0.0.1, 0.1.0 or 1.0.0 from
   the last one.
3. Merge to `main` with CI green, and comment on the merge commit:

   ```
   @JuliaRegistrator register
   ```

   Breaking versions (for example 0.1 → 0.2) need a `Release notes:` section in that comment. The
   [JuliaRegistrator app](https://github.com/apps/juliateam-registrator) must be installed on the
   repository for the comment to work.
4. Once the registry merges the pull request Registrator opens, TagBot (`.github/workflows/TagBot.yml`)
   tags the commit and creates the GitHub release.

## The first registration

General's AutoMerge checks reject the name `ChDB`: it is shorter than 5 characters, and close to
existing names (CUDA, CSDP, LMDB, ...). The registration pull request then stays open. Either:

- comment on it to ask a registry maintainer for a manual merge, which new packages get after a 3-day
  waiting period in any case, or
- rename the package before registering. `LibChDB` passes every check, and General's naming guidelines
  suggest that form for packages that wrap a library. The repository must then become `LibChDB.jl`,
  because AutoMerge requires the URL to end in `/<name>.jl.git`.

## Compat bumps

CompatHelper (`.github/workflows/CompatHelper.yml`) opens a pull request each week when a dependency
has a release outside the `[compat]` bounds. For that, enable "Allow GitHub Actions to create and
approve pull requests" in the repository's Actions settings.
