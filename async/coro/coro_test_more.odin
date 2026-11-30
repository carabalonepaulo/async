package coro

import "base:runtime"
import "core:testing"

@(private = "file")
consume_stack :: #force_no_inline proc(depth: int) -> u64 {
	buf: [192 * 1024]u8
	for i in 0 ..< len(buf) {
		buf[i] = u8(i + depth)
	}
	sum: u64
	for b in buf {
		sum += u64(b)
	}
	return sum
}

@(test)
test_large_frame_grows_stack :: proc(t: ^testing.T) {
	Counters :: struct {
		t:    ^testing.T,
		co:   ^Coro,
		seen: int,
	}

	counters: Counters

	entry :: proc(co: ^Coro) {
		c := (^Counters)(get_user_data(co))
		c.seen += 1
		_ = consume_stack(1)
		_ = yield()
		c.seen += 1
		_ = consume_stack(2)
	}

	co, err := create(entry, Options{user_data = &counters})
	testing.expect_value(t, err, Error.None)
	if co == nil {
		return
	}
	counters.co = co

	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, counters.seen, 1)
	testing.expect_value(t, status(co), State.Suspended)

	when ODIN_DEBUG && ODIN_OS == .Windows {
		// The kernel moved StackLimit down while the 192 KiB frame ran.
		testing.expect(t, co.ctx.limit < co.stack.initial_limit)
	}

	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, counters.seen, 2)
	testing.expect_value(t, status(co), State.Dead)
	testing.expect_value(t, destroy(co), Error.None)
}

@(test)
test_yield_on_root_is_invalid :: proc(t: ^testing.T) {
	testing.expect_value(t, running(), nil)
	testing.expect_value(t, yield(), Error.Invalid_State)
}

@(test)
test_pool_reuse :: proc(t: ^testing.T) {
	Runs :: struct {
		n: int,
	}

	runs: Runs

	entry :: proc(co: ^Coro) {
		r := (^Runs)(get_user_data(co))
		r.n += 1
		_ = yield()
		r.n += 10
	}

	pool: Pool
	testing.expect_value(t, pool_init(&pool), Error.None)
	defer pool_deinit(&pool)

	co, err := pool_acquire(&pool, entry, &runs)
	testing.expect_value(t, err, Error.None)
	if co == nil {
		return
	}
	testing.expect_value(t, pool_active_count(&pool), 1)
	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, status(co), State.Suspended)

	// A suspended coroutine is not releasable.
	testing.expect_value(t, pool_release(&pool, co), Error.Invalid_State)

	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, status(co), State.Dead)
	testing.expect_value(t, pool_release(&pool, co), Error.None)
	testing.expect_value(t, pool_active_count(&pool), 0)
	testing.expect_value(t, pool_idle_count(&pool), 1)

	co2, err2 := pool_acquire(&pool, entry, &runs)
	testing.expect_value(t, err2, Error.None)
	if co2 == nil {
		return
	}
	testing.expect_value(t, pool_idle_count(&pool), 0)
	testing.expect_value(t, pool_active_count(&pool), 1)

	testing.expect_value(t, resume(co2), Error.None)
	testing.expect_value(t, resume(co2), Error.None)
	testing.expect_value(t, status(co2), State.Dead)
	testing.expect_value(t, pool_release(&pool, co2), Error.None)
	testing.expect_value(t, pool_active_count(&pool), 0)
	testing.expect_value(t, pool_idle_count(&pool), 1)
}

@(test)
test_pool_cap :: proc(t: ^testing.T) {
	entry :: proc(co: ^Coro) {}

	pool: Pool
	testing.expect_value(t, pool_init(&pool, Pool_Options{max_idle = 2}), Error.None)
	defer pool_deinit(&pool)

	cos: [3]^Coro
	for i in 0 ..< len(cos) {
		co, err := pool_acquire(&pool, entry)
		testing.expect_value(t, err, Error.None)
		if co == nil {
			return
		}
		cos[i] = co
		testing.expect_value(t, resume(co), Error.None)
	}
	testing.expect_value(t, pool_active_count(&pool), 3)

	for co in cos {
		testing.expect_value(t, pool_release(&pool, co), Error.None)
	}

	testing.expect_value(t, pool_active_count(&pool), 0)
	testing.expect_value(t, pool_idle_count(&pool), 2)
}

@(test)
test_context_propagation_across_yield :: proc(t: ^testing.T) {
	check_context :: proc(expected: ^int) -> bool {
		return context.user_ptr == rawptr(expected) && context.user_index == expected^
	}

	Ctx_State :: struct {
		marker: int,
		n:      int,
	}

	a: Ctx_State
	b: Ctx_State
	a.marker = 111
	b.marker = 222

	ctx_a := runtime.default_context()
	ctx_b := runtime.default_context()
	ctx_a.user_ptr = &a.marker
	ctx_a.user_index = a.marker
	ctx_b.user_ptr = &b.marker
	ctx_b.user_index = b.marker

	entry :: proc(co: ^Coro) {
		s := (^Ctx_State)(get_user_data(co))
		for _ in 0 ..< 3 {
			assert(check_context(&s.marker))
			s.n += 1
			_ = yield()
			assert(check_context(&s.marker))
			s.n += 1
		}
	}

	// The library captures the context of the create/pool_acquire caller;
	// the entry and every yield must keep seeing that same context.
	old_context := context

	context = ctx_a
	ca, err_a := create(entry, Options{user_data = &a})
	context = old_context
	testing.expect_value(t, err_a, Error.None)
	if ca == nil {
		return
	}

	context = ctx_b
	cb, err_b := create(entry, Options{user_data = &b})
	context = old_context
	testing.expect_value(t, err_b, Error.None)
	if cb == nil {
		destroy(ca)
		return
	}

	for _ in 0 ..< 4 {
		testing.expect_value(t, resume(ca), Error.None)
		testing.expect_value(t, resume(cb), Error.None)
	}

	testing.expect_value(t, status(ca), State.Dead)
	testing.expect_value(t, status(cb), State.Dead)
	testing.expect_value(t, a.n, 6)
	testing.expect_value(t, b.n, 6)

	testing.expect_value(t, destroy(ca), Error.None)
	testing.expect_value(t, destroy(cb), Error.None)
}

@(test)
test_pool_deinit_while_active :: proc(t: ^testing.T) {
	entry :: proc(co: ^Coro) {}

	pool: Pool
	testing.expect_value(t, pool_init(&pool), Error.None)

	co, err := pool_acquire(&pool, entry)
	testing.expect_value(t, err, Error.None)
	if co == nil {
		return
	}
	testing.expect_value(t, pool_deinit(&pool), Error.Pool_In_Use)

	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, pool_release(&pool, co), Error.None)
	testing.expect_value(t, pool_deinit(&pool), Error.None)
}

@(test)
test_pool_growth_and_reset :: proc(t: ^testing.T) {
	entry :: proc(co: ^Coro) {
		_ = consume_stack(1)
		_ = yield()
		_ = consume_stack(2)
	}

	pool: Pool
	testing.expect_value(t, pool_init(&pool), Error.None)
	defer pool_deinit(&pool)

	co, err := pool_acquire(&pool, entry)
	testing.expect_value(t, err, Error.None)
	if co == nil {
		return
	}
	testing.expect_value(t, resume(co), Error.None)
	when ODIN_DEBUG && ODIN_OS == .Windows {
		testing.expect(t, co.ctx.limit < co.stack.initial_limit)
	}
	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, pool_release(&pool, co), Error.None)

	// Reuse after the reset; the frame must run again without stale state.
	co2, err2 := pool_acquire(&pool, entry)
	testing.expect_value(t, err2, Error.None)
	if co2 == nil {
		return
	}
	testing.expect_value(t, resume(co2), Error.None)
	testing.expect_value(t, resume(co2), Error.None)
	testing.expect_value(t, status(co2), State.Dead)
	testing.expect_value(t, pool_release(&pool, co2), Error.None)
}

Fpu_State :: struct #align(16) {
	data: [512]u8,
}

@(private = "file")
test_fxrstor :: asm(p: rawptr) [
	#volatile,
	#clobber memory,
] {
	fxrstor [p]
}

@(private = "file")
set_mxcsr_rounding :: proc(st: ^Fpu_State, mode: u32) {
	mx := (^u32)(&st.data[24])^
	mx = (mx & ~(u32(3) << 13)) | ((mode & 3) << 13)
	(^u32)(&st.data[24])^ = mx
}

@(private = "file")
get_mxcsr_rounding :: proc(st: ^Fpu_State) -> u32 {
	mx := (^u32)(&st.data[24])^
	return (mx >> 13) & 3
}

@(test)
test_fpu_state_across_yield :: proc(t: ^testing.T) {
	original: Fpu_State
	fxsave_state(&original.data)
	defer test_fxrstor(&original.data)

	// Start the coroutine with round-down.
	down := original
	set_mxcsr_rounding(&down, 1)
	test_fxrstor(&down.data)

	State_Check :: struct {
		t: ^testing.T,
	}
	state := State_Check{t = t}

	entry :: proc(co: ^Coro) {
		s := (^State_Check)(get_user_data(co))
		st: Fpu_State
		fxsave_state(&st.data)
		testing.expect_value(s.t, get_mxcsr_rounding(&st), u32(1))
		_ = yield()

		fxsave_state(&st.data)
		testing.expect_value(s.t, get_mxcsr_rounding(&st), u32(1))
		_ = yield()

		fxsave_state(&st.data)
		testing.expect_value(s.t, get_mxcsr_rounding(&st), u32(1))
	}

	co, err := create(entry, Options{user_data = &state})
	testing.expect_value(t, err, Error.None)
	if co == nil {
		return
	}

	// Change the creator's rounding mode after create; the coroutine must keep
	// its own captured state and the creator must get its state back on yield.
	up := original
	set_mxcsr_rounding(&up, 2)
	test_fxrstor(&up.data)

	check_main_rounding :: proc(t: ^testing.T) {
		st: Fpu_State
		fxsave_state(&st.data)
		testing.expect_value(t, get_mxcsr_rounding(&st), u32(2))
	}

	testing.expect_value(t, resume(co), Error.None)
	check_main_rounding(t)
	testing.expect_value(t, resume(co), Error.None)
	check_main_rounding(t)
	testing.expect_value(t, resume(co), Error.None)
	check_main_rounding(t)

	testing.expect_value(t, status(co), State.Dead)
	testing.expect_value(t, destroy(co), Error.None)
}

@(test)
test_no_guard :: proc(t: ^testing.T) {
	State_No_Guard :: struct {
		n: int,
	}
	state: State_No_Guard

	entry :: proc(co: ^Coro) {
		s := (^State_No_Guard)(get_user_data(co))
		s.n += 1
		_ = yield()
		s.n += 10
	}

	opts := Options {
		stack_reserve = 256 * 1024,
		stack_commit  = 64 * 1024,
		no_guard      = true,
		user_data     = &state,
	}
	co, err := create(entry, opts)
	testing.expect_value(t, err, Error.None)
	if co == nil {
		return
	}
	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, state.n, 1)
	testing.expect_value(t, status(co), State.Suspended)
	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, state.n, 11)
	testing.expect_value(t, status(co), State.Dead)
	testing.expect_value(t, destroy(co), Error.None)

	// Fixed stacks must also survive a pool round-trip.
	pool: Pool
	testing.expect_value(t, pool_init(&pool, Pool_Options{
		stack_reserve = 256 * 1024,
		stack_commit  = 64 * 1024,
		no_guard      = true,
		max_idle      = 2,
	}), Error.None)
	defer pool_deinit(&pool)

	state.n = 0
	co2, err2 := pool_acquire(&pool, entry, &state)
	testing.expect_value(t, err2, Error.None)
	if co2 == nil {
		return
	}
	testing.expect_value(t, resume(co2), Error.None)
	testing.expect_value(t, resume(co2), Error.None)
	testing.expect_value(t, status(co2), State.Dead)
	testing.expect_value(t, pool_release(&pool, co2), Error.None)

	co3, err3 := pool_acquire(&pool, entry, &state)
	testing.expect_value(t, err3, Error.None)
	if co3 == nil {
		return
	}
	testing.expect_value(t, resume(co3), Error.None)
	testing.expect_value(t, resume(co3), Error.None)
	testing.expect_value(t, status(co3), State.Dead)
	testing.expect_value(t, pool_release(&pool, co3), Error.None)
}

@(test)
test_stress_many_coroutines :: proc(t: ^testing.T) {
	N :: 2000
	entry :: proc(co: ^Coro) {
		_ = yield()
	}

	cos := make([]^Coro, N)
	defer delete(cos)

	opts := Options {
		stack_reserve = 64 * 1024,
		stack_commit  = 4096,
	}
	for i in 0 ..< N {
		co, err := create(entry, opts)
		testing.expect_value(t, err, Error.None)
		if co == nil {
			return
		}
		cos[i] = co
	}

	for co in cos {
		testing.expect_value(t, resume(co), Error.None)
	}
	for co in cos {
		testing.expect_value(t, status(co), State.Suspended)
	}
	for co in cos {
		testing.expect_value(t, resume(co), Error.None)
	}
	for co in cos {
		testing.expect_value(t, status(co), State.Dead)
		testing.expect_value(t, destroy(co), Error.None)
	}
}

@(test)
test_stress_pool_reuse :: proc(t: ^testing.T) {
	N :: 10000
	entry :: proc(co: ^Coro) {}

	pool: Pool
	testing.expect_value(t, pool_init(&pool, Pool_Options{
		stack_reserve = 64 * 1024,
		stack_commit  = 4096,
		max_idle      = 64,
	}), Error.None)
	defer pool_deinit(&pool)

	for _ in 0 ..< N {
		co, err := pool_acquire(&pool, entry)
		testing.expect_value(t, err, Error.None)
		if co == nil {
			return
		}
		testing.expect_value(t, resume(co), Error.None)
		testing.expect_value(t, status(co), State.Dead)
		testing.expect_value(t, pool_release(&pool, co), Error.None)
	}

	testing.expect_value(t, pool_active_count(&pool), 0)
	testing.expect(t, pool_idle_count(&pool) <= 64)
}
