.PHONY: test cli-help lint up-4x4 up-3x2 up-4x2 up-dual-3x2 run-4x4 run-3x2 run-4x2 run-dual-3x2 run-scanner-full up-6x2 up-2site run-6x2 run-2site down

test:
	lein test

cli-help:
	lein run test --help

lint:
	shellcheck docker/entrypoint.sh scripts/*.sh

up-4x4:
	./scripts/up.sh 4x4

up-3x2:
	./scripts/up.sh 3x2

up-4x2:
	./scripts/up.sh 4x2

up-dual-3x2:
	./scripts/up.sh dual-3x2

run-4x4:
	./scripts/run-suite.sh 4x4

run-3x2:
	./scripts/run-suite.sh 3x2

run-4x2:
	./scripts/run-suite.sh 4x2

run-dual-3x2:
	./scripts/run-suite.sh dual-3x2 scanner

run-scanner-full:
	./scripts/run-suite.sh dual-3x2 scanner-full

up-6x2 up-2site:
	./scripts/up.sh $(@:up-%=%)

run-6x2 run-2site:
	./scripts/run-suite.sh $(@:run-%=%)

down:
	./scripts/down.sh
