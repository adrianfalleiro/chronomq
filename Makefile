release:
	@echo "Latest 3 tags: "; \
	git ls-remote --tags | awk '{print $$2}' | sort -V | tail -n 3; \
	read -p "Enter New Tag:" tag; \
	echo "Releasing new tag: $$tag"; \
	git tag $$tag; \
	git push origin $$tag -f; \
	goreleaser --rm-dist

release-snapshot:
	goreleaser --snapshot --rm-dist

test:
	go vet
	ginkgo -r --race --randomizeAllSpecs

# Benchmark the SQL frontend at a given queue size, e.g. make sql-bench JOBS=5000000
# See pkg/sqlfront/scale_test.go for the other SQLFRONT_BENCH_* settings.
sql-bench:
	SQLFRONT_BENCH_JOBS=$(or $(JOBS),1000000) go test -run TestScale -v -count=1 -timeout 60m ./pkg/sqlfront

build-dev-dockerfile:
	docker build . -f docker/dev/Dockerfile

build:
	goreleaser --snapshot --rm-dist
