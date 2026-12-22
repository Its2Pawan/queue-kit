# Publishing `@its2pawan/queue-kit`

Releases are automated by [`.github/workflows/publish.yml`](../.github/workflows/publish.yml):
pushing a `v*` tag runs the tests, then publishes to **npm** (with
provenance) and to **GitHub Packages**. Nothing is published by pushing to
`main`.

> **Name note:** this package is already scoped (`@its2pawan/queue-kit`), so
> the same name is published to both npm and GitHub Packages. On npm, the
> `@its2pawan` scope must belong to your npm account/organisation — a GitHub
> username alone does not reserve the npm scope. Check that before the
> first publish.

## One-time setup: the `NPM_TOKEN` secret

You create this yourself — never paste the token in chat, code, or issues.

1. Sign in at <https://www.npmjs.com> (create the account if needed) and
   turn on two-factor authentication (Account settings → Two-Factor
   Authentication). Also confirm your npm account owns the `@its2pawan`
   scope (npmjs.com profile / organisation settings) — otherwise the first
   publish will fail with a scope/permission error.
2. Go to your npm **Access Tokens** page:
   <https://www.npmjs.com/settings/~/tokens> → **Generate New Token**.
   - Preferred: **Granular Access Token** — give it a name like
     `github-actions-queue-kit`, set an expiry you are comfortable
     rotating, under **Packages and scopes** choose **Read and write** for
     the `@its2pawan` scope / this package (for the very first publish,
     allow write access to the scope, then narrow it afterwards), and if
     npm offers **Bypass two-factor authentication** for automation, enable
     it so CI is not blocked by an OTP prompt.
   - If granular tokens are not offered, a classic **Automation** token
     also works (it bypasses 2FA for CI). Avoid a plain Publish token — it
     will fail in CI when 2FA is required.
3. Copy the token once (npm will not show it again).
4. In GitHub, open the repository
   <https://github.com/Its2Pawan/queue-kit> → **Settings** →
   **Secrets and variables** → **Actions** → **New repository secret**.
5. Name it exactly `NPM_TOKEN`, paste the token as the value, and save.
   Repeat in the `rate-limit-kit` repository if you release both (secrets
   are per-repository unless you use an organisation secret).

`GITHUB_TOKEN` needs **no** setup: GitHub creates it automatically for each
workflow run, and the workflow already requests `packages: write`. If a run
fails with a packages permission error, check repository **Settings →
Actions → General → Workflow permissions** is not set to read-only.

## Cutting a release

1. Bump `version` in `package.json` (and update the README/changelog).
2. Commit and push to `main`; make sure the **Tests** workflow is green.
3. Tag and push the tag — it must match the version exactly:

   ```bash
   git tag v0.1.0
   git push origin v0.1.0
   ```

4. Watch the **Publish** workflow in the repository's Actions tab. It
   verifies tag == version, runs `node --test`, then publishes to npm
   (`npm publish --provenance --access public`, using `NPM_TOKEN` — the
   `--access public` matters because scoped packages default to restricted
   on npm) and to GitHub Packages (using `GITHUB_TOKEN`).
5. Verify afterwards — do not assume success from a green push alone:
   - npm: <https://www.npmjs.com/package/@its2pawan/queue-kit> (the
     provenance badge links back to this repository and workflow run;
     provenance requires a public repository, which the `id-token: write`
     permission enables).
   - GitHub Packages: the repository's **Packages** section, or
     <https://github.com/Its2Pawan/queue-kit/pkgs/npm/queue-kit>.

## If publishing fails

- `403` / "cannot publish over existing version": that version already
  exists on the registry — bump the version and push a new tag. Published
  versions cannot be overwritten.
- `401` / OTP errors on npm: the token is wrong, expired, lacks write
  access to this package/scope, or does not bypass 2FA. Regenerate it and
  update the `NPM_TOKEN` secret.
- GitHub Packages name/scope errors: the published name must be scoped
  under the repository owner (`@its2pawan/queue-kit`) — see the name note
  above.

## Future option: npm trusted publishing

npm also supports OIDC **trusted publishing** (configure the repository and
`publish.yml` workflow on the package's npm settings page), which removes
the long-lived `NPM_TOKEN` entirely. The current workflow uses the token as
documented above; switch only deliberately, and update this file when you do.
