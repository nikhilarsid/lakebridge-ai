.PHONY: install data demo test lint eval clean
install:
	python -m pip install -e '.[dev]'
data:
	python -m scripts.generate_data
demo: data
	python -m src.cli --local --batch 001 all
	python -m src.cli --local --batch 002 all
test:
	python -m pytest
lint:
	ruff check .
eval:
	python -m evals.run_evals --local
clean:
	rm -rf data reports
