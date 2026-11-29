.PHONY: test cli-help up-4x4 up-3x2 up-4x2 up-6x2 up-2site run-4x4 run-3x2 run-4x2 run-6x2 run-2site down

test:
	lein test

cli-help:
	lein run test --help

up-4x4:
	./scripts/up.sh 4x4

up-3x2:
	./scripts/up.sh 3x2

up-4x2:
	./scripts/up.sh 4x2

up-6x2:
	./scripts/up.sh 6x2

up-2site:
	./scripts/up.sh 2site

run-4x4:
	./scripts/run-suite.sh 4x4

run-3x2:
	./scripts/run-suite.sh 3x2

run-4x2:
	./scripts/run-suite.sh 4x2

run-6x2:
	./scripts/run-suite.sh 6x2

run-2site:
	./scripts/run-suite.sh 2site

down:
	./scripts/down.sh
