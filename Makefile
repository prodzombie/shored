BENCH ?= .
TIME ?= 1s
COUNT ?= 1
CPU ?= 1

.PHONY: bench
bench:
	@go test -run='^$$' -bench='$(value BENCH)' -benchmem -benchtime='$(TIME)' -count='$(COUNT)' -cpu='$(CPU)' .

.PHONY: bench-compare
bench-compare:
	@benchstat "$(BASE)" "$(NEW)"
