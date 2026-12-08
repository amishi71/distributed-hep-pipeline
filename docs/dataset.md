# Dataset

## What the pipeline runs on here

**Synthetic data, not CMS data.** `dhp make-data` writes 100 000 generated dimuon events (continuum, J/ψ, ψ(2S), Υ, Z)
to a CSV whose columns mirror what `dhp ingest` expects; `dhp ingest` then converts it to `data/source.npz`. The generator
makes resonances slightly harder in pT than the continuum so the demo classifier has something to learn. Every number in
`results/` comes from this data.

## The intended real data

CMS Open Data record 700 (opendata.cern.ch/record/700), derived from the 2010 Run B Mu primary dataset. When I looked,
the record was a small CSV of dimuon events (about 100k events), **not** the AOD files, so a pure-ROOT pipeline can read it
but it is far too small to need a cluster.

**Not verified:** the exact header of the real CSV. `dhp ingest` therefore does not guess: it requires `Run, Event, Q1, Q2`
and either `M` or the two muon 4-vectors, derives pt/eta/phi when absent, cross-checks `M` against the 4-vectors, and fails
loudly listing the columns it found. Run `dhp ingest --csv FILE --print-header` first.

## Synthetic scale-up

`data.replicas = R` replicates the source R times with `event` shifted by `replica · 2^40`, so `(run, event, replica)`
stays unique. Replicas are identical events. The `cost.cpu_iters` / `cost.sleep_s` options give each job a duration. This
exists to exercise the infrastructure; it is not a bigger dataset, and any write-up should say "synthetically scaled".

## Selection, histograms, classifier

- Selection: opposite charge, pT > 2 GeV, |η| < 2.4, 2 ≤ m ≤ 110 GeV.
- Histograms: 512-bin mass (2–110), 128-bin J/ψ window, 100-bin score.
- Classifier: logistic regression on (pT₁, pT₂, η₁, η₂, Δφ); labels from mass windows (J/ψ vs sidebands), mass excluded
  from the features. **A pipeline demonstration, not a physics result.** Known weakness: it extrapolates linearly beyond
  its 2–4 GeV training domain, so ~25 % of scores saturate near 1.
