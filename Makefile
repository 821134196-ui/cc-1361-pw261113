.PHONY: test bench quick demo drill clean

PY ?= python3

test:
	$(PY) -m unittest discover -s tests -t . -v

bench:
	$(PY) -m broker.cli bench --repeats 2 --out reports

quick:
	$(PY) -m broker.cli bench --quick --out reports/quick

demo:
	$(PY) -m broker.cli demo --out reports/quick

drill:
	$(PY) -m broker.cli drill --write-report --out reports

clean:
	rm -rf var __pycache__ broker/__pycache__ tests/__pycache__
