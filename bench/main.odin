// Coroutine throughput/memory smoke benchmark.
//
//   odin run bench -o:speed
//
// Small stacks on purpose: this runs on machines with limited RAM.
package main

import "core:fmt"
import "core:time"

import "../async/coro"

BENCH_RESERVE :: 64 * 1024
BENCH_COMMIT :: 4096
SWITCH_COUNT :: 1_000_000

empty_entry :: proc(co: ^coro.Coro) {}

yield_entry :: proc(co: ^coro.Coro) {
	for _ in 0 ..< SWITCH_COUNT - 1 {
		_ = coro.yield()
	}
}

bench_create_destroy :: proc(n: int) -> time.Duration {
	opts := coro.Options {
		stack_reserve = BENCH_RESERVE,
		stack_commit  = BENCH_COMMIT,
	}
	start := time.now()
	for _ in 0 ..< n {
		co, err := coro.create(empty_entry, opts)
		assert(err == .None && co != nil)
		assert(coro.resume(co) == .None)
		assert(coro.status(co) == .Dead)
		assert(coro.destroy(co) == .None)
	}
	return time.since(start)
}

bench_pool_reuse :: proc(n: int) -> time.Duration {
	pool: coro.Pool
	assert(coro.pool_init(&pool, coro.Pool_Options{
		stack_reserve = BENCH_RESERVE,
		stack_commit  = BENCH_COMMIT,
		max_idle      = 64,
	}) == .None)
	defer coro.pool_deinit(&pool)

	start := time.now()
	for _ in 0 ..< n {
		co, err := coro.pool_acquire(&pool, empty_entry)
		assert(err == .None && co != nil)
		assert(coro.resume(co) == .None)
		assert(coro.status(co) == .Dead)
		assert(coro.pool_release(&pool, co) == .None)
	}
	return time.since(start)
}

bench_switches :: proc() -> (time.Duration, int) {
	co, err := coro.create(yield_entry, coro.Options{
		stack_reserve = BENCH_RESERVE,
		stack_commit  = BENCH_COMMIT,
	})
	assert(err == .None && co != nil)
	defer coro.destroy(co)

	switches := SWITCH_COUNT
	start := time.now()
	for _ in 0 ..< switches {
		assert(coro.resume(co) == .None)
	}
	elapsed := time.since(start)
	assert(coro.status(co) == .Dead)
	return elapsed, switches
}

main :: proc() {
	{
		n := 10_000
		d := bench_create_destroy(n)
		fmt.printf("create+run+destroy: %d ops in %v (%.1f ns/op)\n",
			n, d, f64(time.duration_nanoseconds(d)) / f64(n))
	}
	{
		n := 100_000
		d := bench_pool_reuse(n)
		fmt.printf("pool acquire+run+release: %d ops in %v (%.1f ns/op)\n",
			n, d, f64(time.duration_nanoseconds(d)) / f64(n))
	}
	{
		d, n := bench_switches()
		fmt.printf("resume/yield pairs: %d in %v (%.1f ns/pair)\n",
			n, d, f64(time.duration_nanoseconds(d)) / f64(n))
	}
}
