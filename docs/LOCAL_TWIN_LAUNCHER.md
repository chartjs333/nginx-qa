# P0 — Local Temporal Twin appliance

The launcher adds a dedicated single-computer deployment to the existing
Temporal Digital Twin and native Managed Runtime v3. It does not replace
the production Docker Compose/Kubernetes deployments, native scheduler,
Git artifact ledger, or two-review publication gate.

## Windows: first launch

1. Install and start Docker Desktop (Linux containers) and Python 3.12.
   These system prerequisites require the computer owner's authorization.
   The installer deliberately does not elevate itself or install system drivers.
2. Check out branch `codex/temporal-digital-twin-integration` in the project folder.
3. Stop the existing standalone game server first. To preserve its history,
   copy **from its actual directory**, which contains `authority.sqlite`,
   `authority-id`, `policy.json` and the token files, using:

   ```bat
   INSTALL.bat --import-game "C:\path\to\local-game-run"
   ```

   The old directory is mounted read-only. Import retains the observed twin,
   simulations, artifacts, selected state, pending proposals and existing
   player/source credentials. An already-submitted native sprint from another
   Runtime must be completed in its original authority before importing.
   The old server must be stopped so that the imported copy cannot fall behind.
   The installer does not overwrite an existing appliance volume.
   For a separate **new** synthetic person, explicitly run `INSTALL.bat --new`.
4. The game opens at http://127.0.0.1:8085/game. Use `synthetic-person` and
   the player key in the private file printed by the launcher. On Windows this
   is normally `%LOCALAPPDATA%\.nginxqa-twin\player.token`. Never share this file.
5. In Development, click **Develop further** and refresh while agents calculate
   and review. Open the saved next stage when both reviews have passed.
   The real-world observed branch cannot be mutated by the game.

After the first install: `START.bat`, `STOP.bat`, `STATUS.bat`, `BACKUP.bat`.
The installed mode is remembered. These commands do not remove volumes.
If port 8085 is occupied, stop the old game or choose `--port 8086`.

Linux/macOS equivalent: `python3 -m tools.local_twin_launcher install --new
--open-browser`; substitute `start`, `stop`, `status`, `backup` as needed.
To import, replace `--new` with `--import-game /absolute/path/to/local-game-run`.

## Real local language models (optional)

The default is a **deterministic reference executor**, not an AI model. Roles
use separate phone numbers and credentials: builder 2864, reviewers 2891 and
2892, reserved coordinator 2860. They use the native discovery/ACK,
result staging, and review protocol. The reviewers independently validate the
exact committed task, parent history, permitted result files, and calculation.
No player can submit an approval.

For explicit local model mode, run `STOP.bat`, then `START_AI.bat` (or
`INSTALL.bat --new --mode llm` for a new appliance). To import old progress
directly into LLM mode, add `--mode llm` to the first import command. This downloads a pinned
Ollama image and a model; Internet access for the download, disk space and
enough memory are required. The model runs on CPU by default. No OpenAI API
key is needed. The model is an advisory decision maker over a validated
reference calculation, not a general autonomous code-writing agent.
For a **new configuration**, the selected LLM is `llama3.2:3b` for all
three roles. It passed the nine-transition real native life course at the previous
qualified commit `c7088ef`; the expanded V3 and recovery gates qualify
this revision independently. Existing saved
model choices are retained. To explicitly select Llama for an existing
configuration, first stop, and only if no active scenario is pinned:
`START_AI.bat --build-model llama3.2:3b --review-a-model llama3.2:3b --review-b-model llama3.2:3b`.
The three options also accept experimental Qwen candidates, but they are
not currently qualified (see below).
Default uses the same model in three separate requests: separate role identity
is not independent model provenance. Only a bounded structured APPROVE/REJECT
with an enumerated reason is accepted; model output is never executed. Approval refers only to consistency
with the fictional task. New course snapshots use the [V3 coupled fictional compartment lab](TEMPORAL_TWIN_COUPLED_V3.md);
legacy V1 and V2 snapshots retain their exact original reports. The separate V1 adult lab is unchanged. The `validated: false` flag is a clinical
limitation, not a failed engineering calculation. If a model is offline or
invalid, the scenario waits rather than auto-approving. An explicit builder
refusal (`LOCAL_BUILDER_DECLINED`) is durable: restart replays the refusal,
does not retry until approval or switch modes. Preserve the backup and contact
the operator for native recovery; there is no automatic refusal override.
Oversized context is rejected before the model call. An active scenario is pinned
to its original mode/models: resume with the same configuration before switching.
The private decision journal records the request and response SHA-256, model
name, prompt-contract version and bounded reason for actual model calls.
The review view aligns task and report node/module pairs and directed link
endpoints independently; mechanism labels remain separate annotations.
This changes neither the committed task nor the exact native proof checks.
Existing decision receipts are not rewritten. The disposable CI job exports
only these bounded fields and the number of completed stages, including on
failure; no raw model replies, keys or backup data are published.
No raw patient observations, role tokens or Git paths are sent to the model.

## Data and audit

Four named volumes contain the private SQLite game, PostgreSQL native authority,
Git bundles, generated task repository, credentials and model cache. Only
127.0.0.1 exposes the game via a separate unprivileged NGINX ingress;
Runtime stays on the internal control network. PostgreSQL and Ollama have no published ports.
The installer uses an isolated generated Git repository, not a clone of any
production project. Runtime and LLM role processes are not security-independent
computers. This is a synthetic educational appliance, not a production
HA cluster or medically validated digital twin.

`BACKUP.bat` stops the sole writer, captures game, Git, artifact and decision
state plus a PostgreSQL dump, and resumes the previously running service.
The archive includes private credentials (including DSN), so protect it and
do not upload it publicly. New format-2 archives include exact SHA-256
inventory, mode and role model configuration. Hashes detect damage, not
maliciously replaced archives: use only a trusted private backup.

To restore onto fresh, separate volumes (the running source is never overwritten):

```bat
RESTORE.bat --instance recovered --port 8086 --archive "C:\private\backup.tar.gz" --confirm-empty
START.bat --instance recovered
STATUS.bat --instance recovered
```

Linux/macOS: `python3 -m tools.local_twin_launcher restore --instance recovered --port 8086 --archive /private/backup.tar.gz --confirm-empty`.
For legacy archives lacking an inventory, explicitly supply
`--trusted-legacy-backup` and the original mode/model configuration.
The restorer verifies file paths, hashes, database and policy consistency,
Git repository and artifact identities before starting. A pending marker
prevents a half-restored appliance from serving. A failed restore preserves
the source and destination for investigation; choose a fresh instance to
retry, never delete the original volumes automatically. Native Runtime
process loss is handled by Docker restart and the existing authority
reconciliation; full disk/volume loss requires an offline trusted backup.

With LLM enabled, choose an existing model in the Organism view and use
**Поручить ИИ изменение модели**. The model authors a bounded synthetic
parameter correction and logs the request/response fingerprints; Build
and both Review roles still verify it before publication. Reference mode
never offers or emulates this operation. This is a distinct reviewed
experiment, not unrestricted generated code.

Test gates: machine-portable installer contract tests; a disposable Compose
qualification on Linux (existing progress import, Chromium development
through nine reviewed transitions, both phone reviewers, actual process kill
and automatic restart, backup and recovery into fresh isolated volumes);
normal full regression and security workflows. The Temporal Twin push workflow
now requires all nine transitions in both reference mode and the default
LLM mode, with explicit receipts for each of the three calls per stage.
The full LLM qualification additionally exercises a real authored parameter
correction through the browser and the same verified native pipeline.
Manual dispatch with `real_local_llm=true` runs the same gates.
The previous one-transition real model qualification ([run 52680131888](https://github.com/chartjs333/nginx-qa/actions/runs/52680131888))
passed for Llama 3.2 (three actual response hashes and two native reviews);
Qwen 2.5 refused the first builder task (`STAGE_MISMATCH`), and
Qwen 2.5 Coder returned an invalid decision. Both remain available solely
as experimental alternatives: manual dispatch with `candidate_model`
runs the selected model in an isolated one-transition job, whose failures
are not converted into approvals or ignored. Changing a candidate model
does not rehabilitate a previous refusal or automatically switch a user's
installed configuration. A successful reference qualification
does not qualify LLM mode or Docker Desktop on a specific user's computer.
