PY ?= python3

.PHONY: data test demo chaos matrix experiments plots clean

data:
	$(PY) -m dhp make-data --out data/dimuon_synthetic.csv
	$(PY) -m dhp ingest --csv data/dimuon_synthetic.csv --out data/source.npz

test:
	$(PY) -m unittest discover -s tests -t .

demo:
	$(PY) -m dhp demo

chaos: data/source.npz
	$(PY) -m dhp chaos --config configs/ci.yaml --source data/source.npz --out .work/chaos --rerun-baseline
	mkdir -p results/chaos && cp .work/chaos/*.result.json results/chaos/

matrix:
	$(PY) scripts/build_matrix.py

experiments: data/source.npz
	$(PY) -m dhp experiments --config configs/experiment.yaml --source data/source.npz --which sweep --set data.max_chunks=16 --set exec.slots=8 --rates 0,0.05,0.1,0.2 --seeds 1,2,3
	$(PY) -m dhp experiments --config configs/experiment.yaml --source data/source.npz --which sensitivity --set data.max_chunks=16 --set exec.slots=8 --floors 1.2,2,4,8 --seeds 1,2,3
	$(PY) -m dhp experiments --config configs/experiment.yaml --source data/source.npz --which canary --set data.max_chunks=16 --set exec.slots=8 --fractions 0,0.1,0.25,0.5,1.0 --seeds 1,2,3

plots:
	$(PY) -m dhp plots --exp results/experiments --out results/plots

data/source.npz:
	$(MAKE) data

clean:
	rm -rf .work runs data/dimuon_synthetic.csv
	find . -name __pycache__ -type d -prune -exec rm -rf {} +
