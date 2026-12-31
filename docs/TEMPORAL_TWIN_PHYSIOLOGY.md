# P0 — Reference physiology extension of Temporal Digital Twin

This is an extension of the existing Game → Temporal authority → native
Managed Runtime → two phone Review agents → immutable artifact/branch →
Kubernetes node reconciliation pipeline. It is not a new runtime.

## Evidence and scope

The supplied 18 German teaching PDFs total 809 physical pages. Text was
extracted from 808 pages; the one-page hormone chart was reviewed as an
image with OCR. These are educational anatomy/physiology/pathology notes,
not peer-reviewed, calibrated organ-model specifications. The source
catalog is a mechanism crosswalk, not a claim of page-by-page clinical
validation. Page numbers refer to original PDF pages. The code contains
original summaries and explicit page references, not the PDFs, extracted
text, personal identities or clinical advice.

| Source (original filename) | Pages | Mechanism used in the new model |
|---|---:|---|
| 12 Auge - Ohr  neu 25 .pdf | 38 | Sensory transduction and neural connections |
| 13 Haut.pdf | 41 | Barrier, sensation, heat and water loss |
| 17 Infektionskrankheiten.pdf | 89 | Immune defence context; no infection prediction |
| 5 NiereHarnwege.pdf | 55 | Renal perfusion, filtration and reabsorption |
| 6 Gynäkologie.pdf | 20 | Reproduction and development context |
| 7 Blut.pdf | 28 | Oxygen transport and immune cells |
| 8 Immunologie.pdf | 39 | Innate/adaptive defence and barriers |
| Bewegungsapparat2023.pdf | 16 | Muscle, joint and skeletal mechanics |
| Blut.pdf | 28 | Second supplied blood source |
| Herz-Kreislauf2022.pdf | 76 | Cardiac pump, circulation and pressure |
| HormoneÜbersicht.pdf | 1 | Hormone regulation links (image) |
| Hormonsystem.pdf | 26 | Endocrine feedback and water regulation |
| LeberStoffwechsel2024.pdf | 51 | Nutrient processing and storage |
| LungeAtmung2024.pdf | 46 | Ventilation and gas exchange |
| Nervensystem.pdf | 78 | Neural regulation, sensation and movement |
| NiereHarnwege.pdf | 55 | Second supplied kidney source |
| Psychiatrie.pdf | 63 | Nervous system context; no psychiatric inference |
| Verdauungsorgane26.pdf | 59 | Digestion, absorption and portal nutrients |

## Versioned calculation

**Current course version:** [coupled-v3](TEMPORAL_TWIN_COUPLED_V3.md) adds typed resource pools, stage-dependent circulation, six-step coupling and exact balance checks. The v1/v2 sections below document preserved historical models; new course proposals use V3. Generic graph tasks remain V1.

Historical V2 course scenarios use `physiology-education-v2`. All 17 existing
module types now have numerical **dimensionless teaching indices** at
each stage in which they exist (16 at adulthood; placenta is retired).
The previous `physiology-reference-v1` report, including its ten adult
physical-quantity modules and qualitative early-stage mechanisms, remains
supported byte-for-byte for already-created scenarios and their native
proofs. Generic graphs retain v1 and do not infer age or physiological rates.

The v2 course coefficient from 0.10 to 1.00 is an illustrative course-position
parameter, **not a biological maturation curve**. Each module receives its
synthetic level, gain and preceding-step upstream signal; its base response
is `x = course_scale * ((1-gain)*level + gain*signal)`. Local workers
independently recompute their scoped inputs and quantities; native
Build and two Review roles verify the committed report. The following
normalized equations are original educational illustrations of mechanisms
in the source catalog, not derived numerical age constants:

- Genome and cell: expression, growth and activity indices; not gene or cell counts.
- Placenta, blood and circulation: bounded exchange and transport; prenatal
  air ventilation = 0, respiratory activation after birth; no fetal circulation solver.
- Kidney: filtration, returned fraction and outflow balance; liver: storage
  and release; digestion: absorbed and remaining hypothetical fraction.
- Endocrine, neural and sensory: bounded negative feedback, signal processing
  and transduction. Reproductive regulation is inactive before the teen stage.
- Skin, muscle and skeleton: barrier/exchange, contraction and support indices.
- Immune: two illustrative filters and remaining fraction, informed by the
  immunology and infection sources; not pathogen load or disease prediction.
  Psychiatry contributes nervous-system context only, not psychiatric diagnosis.

All reports declare `validated=false` and `patient_specific=false`. The
physical reference laboratory below stays unchanged for adulthood and is
not extrapolated to children. Source IDs and original PDF page ranges remain
attached to each mechanism in the code. These 18 sources support a mechanism
crosswalk, not a complete clinical or physiological calibration. A clinically
validated model would need independently sourced data, explicit age-dependent
equations, uncertainty analyses and expert validation.

In the local LLM appliance a player may authorize an AI-authored correction:
the configured Build model selects one finite candidate (level or gain ±0.10
within [0,1]); the proposal follows the already-existing native scenario
workflow and two independent Review role identities. The original snapshot
cannot be changed. No arbitrary generated code, clinical prescription,
unreviewed result or modification of real observations is permitted.

## Mathematical reference laboratory

Four fixed fictional input profiles (rest, activity, warm-room, absorption)
are provided. The user can run a new reviewed experiment on a synthetic
adult scenario without changing the original or previous results.
A calculation is a coupled algebraic reference interval, not a dynamic
whole-organism model. All inputs, units and formulas are exported in reports.

| Mechanism | Quantity / equation |
|---|---|
| Heart | SV = EDV − ESV (mL/beat); CO = HR × SV / 1000 (L/min); EF = SV/EDV |
| Circulation | Mean pressure = CVP + CO × SVR (mmHg); arterial oxygen content = 1.34 × Hb × SaO2 + 0.003 × PaO2 (mL O2/dL); oxygen delivery = 10 × CO × arterial content (mL/min); Fick oxygen extraction |
| Lungs | Minute ventilation = RR × VT / 1000; alveolar ventilation = RR × (VT − VD) / 1000 (L/min) |
| Kidneys | RPF = CO × 1000 × renal share × (1−Hct); GFR = RPF × filtration fraction (mL/min); simplified filtration/reabsorption and input–output water balance |
| Digestion/liver | Mass accounting for absorbed/remaining and released/stored nutrient equivalents (g) |
| Endocrine | Illustrative bounded negative feedback: mass transfer between reference pool and tissue; NOT insulin concentration or clinical glucose regulation |
| Skin | Lumped heat transfer + latent heat assuming complete evaporation of sweat; net heat balance (W) |
| Muscle/skeleton | Force × lever arm (N·m), force / cross-section (Pa), not joint-specific biomechanics |

Scientific checks for the equations and general mechanisms:
- NCBI Bookshelf, Physiology, Cardiac Output: https://www.ncbi.nlm.nih.gov/books/NBK470455/
- NCBI Bookshelf, Physiology, Mean Arterial Pressure: https://www.ncbi.nlm.nih.gov/books/NBK538226/
- NCBI Bookshelf, Physiology, Glomerular Filtration Rate: https://www.ncbi.nlm.nih.gov/books/NBK500032/
- NCBI Bookshelf, Physiology, Fetal Circulation: https://www.ncbi.nlm.nih.gov/books/NBK539710/
- Oxygen delivery and Fick equations: https://pmc.ncbi.nlm.nih.gov/articles/PMC5775968/
- Lung dead space: https://www.ncbi.nlm.nih.gov/books/NBK482501/
- OpenStax Anatomy and Physiology 2e: https://openstax.org/details/books/anatomy-and-physiology-2e (respiration, blood, digestion, metabolism, endocrine regulation, movement and development chapters).

The choice of fixed input profiles, fractions, heat conductance and feedback
constants is illustrative, not fitted to measurements. The water and nutrient
mass balances, oxygen extraction, ventilation direction and deterministic
report digest are tested. Neither these tests nor two code reviews establish
scientific clinical validity. Disease-specific content, medications, diagnostic
thresholds, psychiatric diagnoses, patient-specific predictions, infectious
disease simulation and medical decisions are intentionally out of scope.
Future quantitative models require independent scientific review, published
calibration and verification datasets, age/gestation-specific parameters,
uncertainty analysis, consent/privacy and appropriate clinical governance.

## Developer and player workflow

1. Open the existing game and move through its ten development stages from
   one cell. Each transition uses the existing native sprint and review gate.
2. Select a reviewed snapshot; open **Физиология**. The organ inspector and
   physiology tab show mechanisms, quantities when available, and cited
   source pages. A historical snapshot without a stored report is only a
   preview. For an adult snapshot choose a reference experiment and send it
   to agents. No personal measurements are needed.
3. The agent receives a bounded task marker with model/version, stage,
   profile and a SHA-256 report challenge. From a trusted pinned installation
   (not untrusted code from a candidate worktree), run:
   `python -m tools.evaluate_temporal_twin_task --workspace /assigned/worktree`.
   Review the report and commit `twin-evolution-result.json` and
   `twin-physiology-result.json` using the normal native protocol. Do not
   rewrite the task or copy credentials into Git.
4. Each distinct reviewer independently examines the change and can run
   `python -m tools.evaluate_temporal_twin_task --workspace /review/worktree --verify-only`.
   Reviewers retain their own separate credentials and may reject.
5. Even two approvals cannot publish an incorrect calculation: the bridge
   verifies task ancestry, exact committed marker and report, and the game
   recomputes the versioned report before atomically storing it with the
   immutable scenario. Per-node workers receive only the scoped projection
   and independently verify their module quantities. Previous snapshots
   and the actual branch are unchanged.

Version `physiology-reference-v1` must stay reproducible for pending replay.
Future equation/format changes must use versioned dispatch, not change the
historical calculation. A dense free-form graph may omit the duplicated
link annotation (explicit link_scope); the original graph retains every edge.
If embedding the new report would exceed the original artifact quota, the
compact proposal format 2 binds the same derived reference-v1 challenge
without increasing the pre-existing proposal envelope. The output report
and reviewers are still required; no size or authorization gate is disabled. No raw PDF content, observations or person identity
is put into the new challenge. Original observations remain governed by the
existing consent/security boundary.

## Qualification

Local targeted tests:
```sh
python -m unittest discover -s tests -p '*temporal_twin*.py' -v
```

The existing PostgreSQL + Playwright CI test drives the real native Git,
phone API and review workflow with deterministic fixture executors, including
every milestone, rejection/rework, two reviewer identities, an adult activity
experiment and deliberately corrupted physiology even after two approvals.
The kind/K3s workflow deploys the scoped workers. Full matrix and SAST/SCA
remain required. The fixture does not call an LLM.

Live qualification on a **disposable synthetic twin only**, already at a
reviewed adult snapshot with native workers and two independent actual
review agents polling. Player and admin tokens must be distinct, scoped,
stored as protected files, not supplied to Git or printed:
```sh
python -m tools.qualify_temporal_twin_agents \
  --confirm-disposable --endpoint https://YOUR-STAGING-SERVER \
  --twin synthetic-person --adult-snapshot YOUR_REVIEWED_SNAPSHOT_SHA256 \
  --player-token-file /private/player.token --admin-token-file /private/admin.token
```
TLS is required except explicitly permitted disposable loopback HTTP. Reuse
the generated request ID via `--request-id` after interruption. The driver
queues the experiment and waits without impersonating workers/reviewers,
then verifies distinct review receipts, immutable artifacts and actual
branch. It does not require a provider API key itself. A phone identity is
not evidence of an LLM invocation: operator-side provider/job provenance
for all three independent agents is a separate mandatory gate. Do not
declare real-AI or clinical qualification from this test alone.
