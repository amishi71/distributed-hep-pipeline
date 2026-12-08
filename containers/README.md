# Containers

No images are provided, on purpose: I had no container runtime in the build environment and will not ship Dockerfiles
for HTCondor/Slurm that have never been built or run.

What is known to work: the pure-Python parts (local backend, all 64 tests) need only `python>=3.10`, `numpy`, `pyyaml`
(`matplotlib` for plots). A `python:3.12-slim` image with `pip install numpy pyyaml matplotlib` is sufficient for
`make test`, `make demo` and `make chaos` (not built or tested here).

To test the scheduler paths for real, start a single-node HTCondor ("personal condor") or a Slurm test cluster of your
choice, put a shared directory on every node, and run
`python -m dhp run --backend condor|slurm --workdir <shared path> ...`. Expect to fix things: the adapters were only tested
against fake command runners. Record what you change in `docs/verification.md`.
