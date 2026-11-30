package coro

// Explicit coroutine pool.
//
// The pool recycles the *stack allocation* (reservation + guard + header),
// never execution state. `pool_acquire` always returns a fresh logical
// coroutine: new entry, new user_data, new state.
//
// `pool_release` only accepts dead coroutines. A suspended coroutine still has
// live frames and pending defers; use `abandon` explicitly if you really want
// to throw it away (it is not valid for pooled coroutines).

POOL_MAGIC :: 0xC0F0_900D

Pool :: struct {
	free:   ^Coro,
	idle:   int,
	active: int,
	opts:   Pool_Options,
	magic:  u32,
}

Pool_Options :: struct {
	stack_reserve: uint,
	stack_commit:  uint,
	no_guard:      bool,
	max_idle:      int, // 0 = default; < 0 = no caching
}

pool_init :: proc(pool: ^Pool, opts: Pool_Options = {}) -> Error {
	if pool == nil {
		return .Invalid_Argument
	}
	opts := opts
	if opts.stack_reserve == 0 {
		opts.stack_reserve = CORO_DEFAULT_STACK_RESERVE
	}
	if opts.stack_commit == 0 {
		opts.stack_commit = CORO_DEFAULT_STACK_COMMIT
	}
	if opts.max_idle == 0 {
		opts.max_idle = CORO_POOL_MAX_IDLE
	}

	pool^ = {}
	pool.opts = opts
	pool.magic = POOL_MAGIC
	return .None
}

pool_acquire :: proc(pool: ^Pool, entry: proc(co: ^Coro), user_data: rawptr = nil) -> (^Coro, Error) {
	if pool == nil || pool.magic != POOL_MAGIC {
		return nil, .Invalid_Argument
	}
	if entry == nil {
		return nil, .Invalid_Argument
	}

	if pool.free != nil {
		co := pool.free
		pool.free = co.next_free
		pool.idle -= 1

		stack := co.stack
		header_init(co, stack, entry, user_data)
		co.pool = pool
		pool.active += 1
		return co, .None
	}

	opts := Options {
		stack_reserve = pool.opts.stack_reserve,
		stack_commit  = pool.opts.stack_commit,
		no_guard      = pool.opts.no_guard,
		user_data     = user_data,
	}

	co, err := create(entry, opts)
	if err != .None {
		return nil, err
	}
	co.pool = pool
	pool.active += 1
	return co, .None
}

pool_release :: proc(pool: ^Pool, co: ^Coro) -> Error {
	if pool == nil || pool.magic != POOL_MAGIC {
		return .Invalid_Argument
	}
	if co == nil || co.magic != MAGIC {
		return .Invalid_Coroutine
	}
	if co.pool != pool {
		return .Invalid_State
	}
	if co.state != .Dead {
		return .Invalid_State
	}
	if co.flags & {.Pooled} != {} {
		return .Invalid_State
	}

	pool.active -= 1

	if pool.opts.max_idle < 0 || pool.idle >= pool.opts.max_idle {
		stack := co.stack
		co.magic = 0
		stack_destroy(stack)
		return .None
	}

	if err := stack_reset(co); err != .None {
		// The stack is no longer reusable; free it rather than leak.
		stack := co.stack
		co.magic = 0
		stack_destroy(stack)
		return err
	}

	stack := co.stack
	header_init(co, stack, nil, nil)
	co.state = .Dead
	co.flags += {.Pooled}
	co.pool = pool
	co.next_free = pool.free
	pool.free = co
	pool.idle += 1
	return .None
}

pool_deinit :: proc(pool: ^Pool) -> Error {
	if pool == nil || pool.magic != POOL_MAGIC {
		return .Invalid_Argument
	}
	if pool.active != 0 {
		return .Pool_In_Use
	}

	co := pool.free
	for co != nil {
		next := co.next_free
		stack := co.stack
		co.magic = 0
		stack_destroy(stack)
		co = next
	}

	pool.free = nil
	pool.idle = 0
	pool.magic = 0
	return .None
}

pool_idle_count :: proc(pool: ^Pool) -> int {
	return pool != nil ? pool.idle : 0
}

pool_active_count :: proc(pool: ^Pool) -> int {
	return pool != nil ? pool.active : 0
}
