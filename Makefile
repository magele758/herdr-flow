PYTHON ?= python3

.PHONY: test-l0 test-l1 test test-l2 test-formal build install release ci

test-l0:
	$(PYTHON) scripts/check.py --tier l0

test-l1:
	$(PYTHON) scripts/check.py --tier l1 --jobs 4

test:
	$(PYTHON) scripts/check.py --tier all --jobs 4

test-l2:
	PYTHONPATH=src $(PYTHON) -m hflow.cli selftest --tier l2

test-formal:
	$(PYTHON) scripts/formal_check.py --require-stla

build:
	$(PYTHON) scripts/build.py --verify

install:
	$(PYTHON) scripts/build.py --install --verify

release:
	$(PYTHON) scripts/check.py --tier all --jobs 4 --build-verify
	$(PYTHON) scripts/build.py --install --verify --sync-nodes

ci:
	$(PYTHON) scripts/check.py --tier all --jobs 4 --build-verify
