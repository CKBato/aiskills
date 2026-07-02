# AGENTS.md

## Cursor Cloud specific instructions

### What this repository is
This repo is **not a buildable application** — there is no dev server, package manifest,
or build step. It is a collection of **Cursor agent skills** (SOPs under
`.cursor/skills/*/SKILL.md`) plus supporting scripts that automate the *Traffix Medallion*
data platform: Azure DevOps PR reviews, Microsoft Fabric notebook/pipeline changes, Power BI
semantic-model refreshes, and Jira/Confluence workflows. The "product" runs by the Cursor
agent invoking these skills together with MCP servers and CLI tools.

### Runtimes (preinstalled, no install step needed)
- Node.js 22 and Python 3.12 are preinstalled. The Node scripts use **only Node built-in
  modules** (`fs`, `path`, `child_process`, `https`) — there are no npm dependencies to install.
- There is no lint config or test framework. Use these as the lint/syntax gate:
  - JS: `node --check <file>` (loop over `git ls-files '*.js'`).
  - Python helpers: `python3 -m py_compile <file>` for the *plain* scripts only.

### Non-obvious gotchas
- **Fabric notebook files won't run locally.** Any `*-content.py` and several
  `gold_*`/`TIX-*` `.py` files are Microsoft Fabric `synapse_pyspark` notebook cells (they
  contain `# META` blocks and `%run` magics and depend on `spark`). They only execute inside
  Fabric. Do not `py_compile`/run them locally — only the `patch-*.py`, `TIX-30118_*.py`
  helper scripts are plain Python.
- **`az` CLI and PowerShell (`pwsh`) are NOT installed.** Many Node scripts under
  `traffix-jira-fabric-implement` / `postpr-validation` shell out to `az`, and all `.ps1`
  scripts call Azure/Power BI REST via `az`/`Invoke-RestMethod`. Running those end-to-end
  requires installing those tools *and* live Azure/Fabric login credentials (not just the ADO
  PAT). They cannot be exercised end-to-end in this environment as-is.

### Azure DevOps auth (the one available credential)
- The `PERSONAL_ACCESS_TOKEN` secret holds the **raw** Azure DevOps PAT (despite the
  `.cursor/cloud-agent-secrets.example.env` comment suggesting base64). Use it directly with
  curl basic auth: `curl -u ":$PERSONAL_ACCESS_TOKEN" <ado-rest-url>`.
- The `@azure-devops/mcp` server in `.cursor/mcp.json` and the setup docs expect the token in
  **base64 of `cursor-bot:<raw-pat>`** form — so the same raw value must be base64-encoded
  (`printf 'cursor-bot:%s' "$PAT" | base64`) when configuring that MCP env, but NOT for direct
  curl calls.

### Verify the environment (core functionality smoke test)
The first step of the primary `ado-universal-pr-review` skill is listing active PRs. Verify with:
```
ORG="https://dev.azure.com/Traffix-Data-Infrastructure"
PROJ=$(python3 -c "import urllib.parse;print(urllib.parse.quote('Traffix Medallion'))")
curl -s -u ":$PERSONAL_ACCESS_TOKEN" "$ORG/$PROJ/_apis/git/pullrequests?searchCriteria.status=active&\$top=5&api-version=7.0"
```
