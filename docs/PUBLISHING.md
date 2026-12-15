# Publishing Guide (PyPI & npm)

`aegis-gate` is pre-configured for automated, supply-chain-verified publishing to **PyPI** (via OIDC Trusted Publishing, zero long-lived API tokens) and **npm** (with `--provenance` attestation) whenever you push a `v*.*.*` tag.

---

## 1. Enable Automated PyPI Publishing (Recommended, ~2 minutes)

1. Sign in to [https://pypi.org](https://pypi.org) (enable 2FA if not already enabled).
2. Go to **Your Account → Publishing → Add a new pending publisher** (`https://pypi.org/manage/account/publishing/`):
   - **PyPI Project Name**: `aegis-gate`
   - **Owner**: `PC-LHC1222`
   - **Repository name**: `aegis-gate`
   - **Workflow name**: `release.yml`
   - **Environment name**: `pypi`
3. In your GitHub repository (`Settings → Environments`), create an environment named **`pypi`**.
4. In GitHub (`Settings → Secrets and variables → Actions → Variables`), add a repository variable:
   - Name: `ENABLE_PYPI_PUBLISH`
   - Value: `true`
5. Push your next release tag (e.g. `git tag v1.0.2 && git push origin v1.0.2`). GitHub Actions will automatically build and publish `aegis-gate` to PyPI!

---

## 2. Enable Automated npm Publishing (`@aegis-gate/sdk`)

1. Sign in to [https://www.npmjs.com](https://www.npmjs.com) and create a free organization named **`aegis-gate`** (so you own the `@aegis-gate/*` scope — or change `packages/sdk/package.json` `"name"` to `"aegis-gate-sdk"` if you prefer an unscoped package).
2. Generate a Granular Access Token on npm with **Read and write** permission for `@aegis-gate/sdk` (enable "Bypass 2FA for automation").
3. In GitHub (`Settings → Environments`), create an environment named **`npm`**.
4. In GitHub (`Settings → Secrets and variables → Actions`):
   - **Secrets**: add `NPM_TOKEN` with your npm token.
   - **Variables**: add `ENABLE_NPM_PUBLISH` = `true`.
5. Push a `v*.*.*` tag to publish automatically with npm provenance!

---

## 3. Manual One-Off Local Publish (Alternative)

```bash
# PyPI
python -m build
pip install twine
twine upload dist/*

# npm
cd packages/sdk
npm login
npm publish --access public
```
