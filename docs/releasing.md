# Releasing to npm

Nothing has been published yet. These are the steps, and why the packages are built the way they are.

## Once, before the first release

1. Create the `live-wire` organization on npm. It owns the `@live-wire` scope, which was free on
   22 December 2026.
2. Turn on two-factor authentication, then `npm login`.

## Every release

Start from `main` with CI green and nothing uncommitted. All packages get the same version.

```sh
pnpm --filter './packages/*' exec npm pkg set version=0.1.0
pnpm install                                # the lockfile should not change
pnpm check && pnpm test:packages
git commit -am "release: 0.1.0" && git tag v0.1.0

pnpm build
pnpm --filter './packages/*' publish --dry-run
pnpm --filter './packages/*' publish        # cannot be undone
git push origin main v0.1.0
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
