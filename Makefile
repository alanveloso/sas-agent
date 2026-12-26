# Preexisting benchmark suite helpers (optional).
# Prefer: .venv/bin/python benchmarks/run_campaign.py
# Evaluation pipeline: ./scripts/evaluate.sh pipeline plan

.PHONY: test evaluation-smoke evaluation-run tables figures

test:
	.venv/bin/python -m unittest discover -s tests -v

evaluation-smoke:
	.venv/bin/python benchmarks/run_campaign.py --smoke

evaluation-run:
	.venv/bin/python benchmarks/run_campaign.py --allow-dirty

tables:
	.venv/bin/python analysis/generate_tables.py

figures:
	@echo "Pass --campaign-id explicitly:"; \
	 .venv/bin/python analysis/generate_figures.py --help
