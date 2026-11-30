package coro

import "core:testing"

@(test)
test_basic_resume_yield :: proc(t: ^testing.T) {
	Test_State :: struct {
		n: int,
	}

	state: Test_State

	entry :: proc(co: ^Coro) {
		s := (^Test_State)(get_user_data(co))
		s.n += 1
		_ = yield()
		s.n += 10
		_ = yield()
		s.n += 100
	}

	testing.expect_value(t, running(), nil)

	co, err := create(entry, Options{user_data = &state})
	testing.expect_value(t, err, Error.None)
	if co == nil {
		return
	}

	testing.expect_value(t, status(co), State.Suspended)
	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, state.n, 1)
	testing.expect_value(t, status(co), State.Suspended)

	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, state.n, 11)
	testing.expect_value(t, status(co), State.Suspended)

	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, state.n, 111)
	testing.expect_value(t, status(co), State.Dead)
	testing.expect_value(t, running(), nil)

	testing.expect_value(t, destroy(co), Error.None)
}

@(test)
test_state_rules :: proc(t: ^testing.T) {
	entry :: proc(co: ^Coro) {}

	co, err := create(entry)
	testing.expect_value(t, err, Error.None)
	if co == nil {
		return
	}

	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, status(co), State.Dead)
	testing.expect_value(t, resume(co), Error.Invalid_State)

	// destroy only accepts dead coroutines; this one is dead now.
	testing.expect_value(t, destroy(co), Error.None)
}

@(test)
test_destroy_suspended_is_invalid :: proc(t: ^testing.T) {
	entry :: proc(co: ^Coro) {
		_ = yield()
	}

	co, err := create(entry)
	testing.expect_value(t, err, Error.None)
	if co == nil {
		return
	}
	testing.expect_value(t, resume(co), Error.None)
	testing.expect_value(t, status(co), State.Suspended)
	testing.expect_value(t, destroy(co), Error.Invalid_State)
	testing.expect_value(t, abandon(co), Error.None)
}

@(test)
test_nested :: proc(t: ^testing.T) {
	Inner :: struct {
		order: ^[dynamic]int,
	}

	order: [dynamic]int
	defer delete(order)

	inner_entry :: proc(co: ^Coro) {
		s := (^Inner)(get_user_data(co))
		append(s.order, 2)
		_ = yield()
		append(s.order, 4)
	}

	outer_entry :: proc(co: ^Coro) {
		s := (^Inner)(get_user_data(co))
		append(s.order, 1)

		inner, err := create(inner_entry, Options{user_data = s})
		assert(err == .None && inner != nil)
		defer destroy(inner)

		assert(resume(inner) == .None) // inner runs to yield
		append(s.order, 3)
		assert(resume(inner) == .None) // inner finishes
		append(s.order, 5)
	}

	state := Inner{order = &order}
	outer, err := create(outer_entry, Options{user_data = &state})
	testing.expect_value(t, err, Error.None)
	if outer == nil {
		return
	}
	defer destroy(outer)

	testing.expect_value(t, resume(outer), Error.None)
	testing.expect_value(t, status(outer), State.Dead)

	testing.expect_value(t, len(order), 5)
	for v, i in order {
		testing.expect_value(t, v, i + 1)
	}
}
