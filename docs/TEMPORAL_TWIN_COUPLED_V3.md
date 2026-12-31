# P0 — Coupled developmental physiology v3

## Scope and evidence

Additive extension of the existing Temporal Twin → native Git task → Intake →
Build → two phone Reviews → exact immutable report → scoped workers. New
curriculum scenarios use `physiology-coupled-v3`. The task challenge pins the
version, stage, fictional adult profile and report digest. A worker cannot
substitute another version. V1 and V2 are not removed, changed or silently
recalculated. 26 pre-change digests cover all course stages and all adult
profiles in the automated replay test. Generic graphs retain V1. Existing
pending tasks and applied artifacts retain their original report version.

**Not a clinical or fully scientific model of a person.** The six synchronous
control updates and sequential, bounded compartment transfers are a
deterministic teaching experiment, not days of physiological development,
a trained patient model, medical ranges, disease predictions or a validated
simulation of all organ anatomy. Volume/mass/heat/exposure amounts use
explicitly fictional model units; no clinical time base or conversion into
human quantities is supplied. The separate adult V1 reference lab retains
exactly its historical physical-unit values and is labelled separately.

All 18 supplied PDFs (809 physical pages) were checked; the hormone sheet
is image-only and was visually inspected. Page numbers below refer to the
original PDF pages. The supplied textbooks establish mechanisms, not the
fixed-point coefficients, solver accuracy, rates or calibrated development.
Original summaries and page pointers, not PDFs or extracted text, are stored.

| Source | Relevant pages | V3 mechanism / remaining limitation |
|---|---|---|
| 12 Auge - Ohr  neu 25 .pdf | 3, 6–10, 23–27 | Distinct abstract visual, auditory, vestibular signals, no optical/anatomical sensor solver |
| 13 Haut.pdf | 3–5, 41 | Barrier, water and heat transfer, no layered skin regeneration |
| 17 Infektionskrankheiten.pdf | 6–8 | Fictional exposure growth and clearance, no organism-specific infection or treatment dynamics |
| 5 NiereHarnwege.pdf | 7–13, 19–20 | Filtration, reabsorption, excretion, water-retention feedback, no nephron or solute/pH solver |
| 6 Gynäkologie.pdf | 3–4, 14 | Placental exchange, maturity-gated reproductive feedback; no fertility, pregnancy prediction or cycle solver |
| 7 Blut.pdf | 3–6, 13–14 | Carrier flow, O2/CO2 transfer; no clotting/hematopoiesis |
| 8 Immunologie.pdf | 7–13 | Innate/adaptive clearance and barrier exposure; no cell populations/antibody kinetics |
| Bewegungsapparat2023.pdf | 3–14 | Mechanical activation and support signals; no joint-specific mechanics |
| Blut.pdf | 3–6, 13–14 | Second supplied blood edition; same transport mechanisms |
| Herz-Kreislauf2022.pdf | 7, 15, 23–29, 74 | Heart-dependent carrier flow; separate fictional fetal bypass, placental and pulmonary routes. Not a four-chamber or anatomical shunt solver |
| HormoneÜbersicht.pdf | 1 | Axis/negative feedback concept; no hormone concentrations |
| Hormonsystem.pdf | 5, 9, 14 | Water-retention and reproductive feedback; not biochemical RAAS or thyroid kinetics |
| LeberStoffwechsel2024.pdf | 4, 11, 22–23, 30–35 | Portal nutrient intake/storage/release; no biochemical or drug metabolism |
| LungeAtmung2024.pdf | 14–19 | Ventilation and gas exchange; no calibrated diffusion or ventilation/perfusion solver |
| Nervensystem.pdf | 8–13, 32, 37–39 | Sensory processing, pump/ventilation/muscle control; no action-potential model |
| NiereHarnwege.pdf | 7–13, 19–20 | Second supplied renal edition |
| Psychiatrie.pdf | 4–10 | Context for abstract attention/short-term signal retention; no estimation of cognition, mental state or diagnosis |
| Verdauungsorgane26.pdf | 3, 9, 11, 13, 16–21 | Ingestion, absorption and portal transfer; no enzymes or microbiome |

## Coupling algorithm and audit contract

`nginx_qa/temporal_twin_coupled.py` implements the solver. Input is the exact
course topology plus each module's bounded level/gain, stage and optional
fictional profile. No observations, identity, source files or credentials enter
the solver. Integer milli-unit arithmetic avoids platform-dependent rounding
in the transport loop. Each experiment starts defined fictional pools, not an
integration of real elapsed time or a carry-over of actual observations.
Capacity uses the declared stage coefficient, level, and gain with a bounded fictional scaling factor. The six control updates use the preceding step's signals (including sensory → neural,
neural → pump/ventilation/muscle, water deficit → endocrine → renal retention,
and reproductive ↔ endocrine). The typed physical routes are a separate
versioned model from the legacy generic signal graph: only existing nodes may
participate. The historical graph and graph review contract do not change.

For each resource and module the ledger row is
`[initial, source, received, sent, sink, final]`.
Every transfer is bounded by the donor's available pool, debited once and
credited once. External sources and sinks are explicit. Require
initial + source + received = sent + sink + final at every module and
initial + source = sink + final over the entire graph, with received = sent.
All amounts are nonnegative integers. The global typed routes are reconciled
against both endpoints. Oxygen use, nutrient use, CO2 and heat production
are separate recorded sources/sinks: no assertion of chemical stoichiometry.

- Heart-controlled carrier flow splits into a coarse prenatal pulmonary
  fraction and bypass (before lungs exist, all bypass); at birth the bypass
  closes, placental model is retired and pulmonary exchange becomes active.
  Prenatal air ventilation is zero. Placental delivery has its own carrier
  loop. The ratios are fictional, not anatomical fetal shunt measurements.
- Tissue O2/nutrient transfer is pump/demand limited, with explicit return
  of unused amounts and CO2 elimination through the active exchanger.
- Intake, gut absorption, portal nutrient transport, hepatic storage/release,
  water input, renal filtration/reabsorption/excretion, and skin water/heat
  loss share the same pools. Lower pump capacity reduces renal filtration.
- Skin barrier gates an abstract external exposure; the immune compartment
  has fictional growth and separate innate/adaptive removal. No disease
  or pathogen-specific claims. Mechanical, cell, genomic, sensory, neural,
  endocrine and reproductive controls are explicitly bounded signals;
  not physical counts, forces, hormone levels, genetic sequence or cognition.
- Adult rest/activity/warm-room/absorption alter declared fictional inputs.
  The V1 adult lab remains separate and exactly reproducible.

Report `coupled_contract` includes stage-dependent route, steps, fields, unit
map, aggregate totals and typed routes. Each node has `coupled_proof`:
its own parameters, local control outputs and ledger rows. Node workers
verify their own parameters, ledger arithmetic, selected local invariants
and recompute display quantities, without access to the global graph.
Native Build and Review independently reconstruct the full calculation
from their existing immutable task marker. The bridge compares the full
committed report and game re-evaluates it before atomically storing it.
Scoped verification alone does not prove the global ledger's origin; the
native report/commit verification is mandatory.

The local LLM retains its original bounded authority: real model decisions
for Build and two distinct Review role identities, no silent reference
fallback, no arbitrary code or patient data. V3 uses a new prompt contract
`synthetic-review-coupled-v1`. V1/V2 prompt/receipt contracts remain readable.
Compact V3 review projection preserves numeric quantities, evidence IDs,
module-local ledger, typed routes and independent graph endpoint comparisons
without duplicating legacy edge labels. The full uncompressed report is
still compared byte-for-byte; no artifact, network or context limit is raised.
The opt-in AI author can propose a bounded level/gain correction that follows
the same native reviews; it cannot invent scientific equations and publish
them without review.

## Verification and remaining research

Targeted tests exercise every stage/profile, exact V1/V2 digest replay,
input extremes, conservation, local proof tampering, fetal/postnatal route
switch, cross-organ effects, actual-source immutability, artifact/hash
challenge and bounded prompts. The pre-existing PostgreSQL + browser
native test, local installer reference and actual LLM qualification, kind
and K3s, Windows/Linux full regression and SAST/SCA remain mandatory.
The installer gate checks V3 and local conservation at every transition,
two distinct reviews, actual model receipts (if LLM mode), author
correction, abrupt restart, and backup/restore. No tests are disabled.

A true clinical model would require calibrated, validated age-dependent
parameters, published scientific ODE/PDE/compartment models, independent
datasets, experimental uncertainty, multidisciplinary review, and privacy
and clinical governance. Do not infer a person's condition or treatment
from V3. Do not substitute model units for physical physiological values.
