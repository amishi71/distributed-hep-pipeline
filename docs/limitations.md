# Limitations

- **Shared filesystem assumed.** Inputs, attempts and commits live under one directory visible to every worker. Real
  grid sites use remote storage and file transfer; none of that is modelled (no XRootD, storage elements, pilots,
  certificates, or CRAB/WMAgent-style layers).
- **Synthetic data**, and synthetic scale-up by replication (see `dataset.md`).
- **Single-host evidence.** No multi-node run was ever done.
- **Scale untested:** largest run is 24 chunks. The engine polls every running attempt each tick from one thread, and
  replays the whole state log in a few places; both would need work for thousands of tasks.
- **Disk growth:** failed and losing attempts are kept for forensics and never garbage-collected.
- **No authentication/authorization**, no multi-user isolation, no secrets handling.
- **Classifier** is a deliberately simple demo (saturates on high-pT events; labels are mass windows).
- **Speculation costs capacity**: in the sweep it halves makespan under stragglers but raises wasted attempt time (the
  killed straggler's time counts as waste).
- **Canaries** detect only non-reproducible errors, and only on the sampled tasks.
- **DAG mode** lacks speculation/canaries; Slurm and HTCondor adapters never saw a real scheduler.
