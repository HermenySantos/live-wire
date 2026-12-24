# Releasing to npm

The first release, 0.1.0, was on 24 December 2026. These are the steps, and why the packages are built the way they are.
Nothing in this repository publishes by itself: CI only runs checks.

## Once, before the first release (done)

1. Create the `live-wire` organization on [npm](https://www.npmjs.com/org/create), on the free plan. It
   owns the `@live-wire` scope. If the name is taken, stop: every package and import has to be renamed.
2. Turn on two-factor authentication for your npm account.

## Every release

**1. Prepare it in a pull request**, and merge that with CI green:

```sh
pnpm --filter './packages/*' exec npm pkg set version=0.2.0
pnpm install                                # the lockfile should not change
pnpm check && pnpm test:packages
```

All packages get the same version. Add a section to `CHANGELOG.md`.

**2. Publish it** from an up-to-date `main` with nothing uncommitted:

```sh
git switch main && git pull && git status
pnpm install --frozen-lockfile
npm login                                   # lasts two hours
npm whoami

pnpm --filter './packages/*' publish --dry-run
pnpm --filter './packages/*' publish        # cannot be undone
```

npm asks for the second factor while publishing. Its page can skip the check for 5 minutes, so that one
approval covers all packages. If it stops halfway, run the
same command again: versions that are already on npm are skipped.

**3. Check it** in an empty directory:

```sh
npm init -y && npm install @live-wire/server @live-wire/client @live-wire/core zod
```

A new package can answer "not found" for some minutes after it was published. Wait, and do not publish
again.

**4. Tag it.** After publishing and not before, so that a tag always names something that exists:

```sh
git tag v0.2.0 && git push origin v0.2.0
gh release create v0.2.0 --verify-tag --title v0.2.0 \
  --notes "See the [changelog](https://github.com/HermenySantos/live-wire/blob/v0.2.0/CHANGELOG.md)."
```

- **Use `pnpm publish`, never `npm publish`.** npm would ignore the replaced `exports` below and
  leave `workspace:^` in the dependencies, so nobody could install the package.
- For a trial, use a version like `0.1.0-alpha.1` and add `--tag next`. People who install without
  naming a version do not get it, except on the very first release: npm also marks that as `latest`.
- npm never lets a version number be used twice. Fix a bad release with a new one.

## How the packages are built

- **`tsc`, no bundler.** Each source file becomes one `.js` and one `.d.ts` file, so what runs is
  easy to compare with the source. Apps bundle for the browser themselves. The cost is a few more
  files than a bundler would give.
- **ESM only.** Node 20.19 and later can also `require` it.
- **`exports` points at `src` here and at `dist` on npm.** pnpm swaps it from `publishConfig` when it
  packs. Tests, examples and editors use the sources with no build step in between. The risk is
  that they cannot notice a broken package, which is what `pnpm test:packages` is for: it installs the
  packed files in a project outside this repository, type-checks it and runs it.
- **`core` and `client` are built without Node's types**, so using a Node API there fails the build.
- **`zod` is a peer dependency.** The app's schemas and live-wire then use one copy of it, and the
  app picks the version, from 4.1.
