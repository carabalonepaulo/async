package coro

// Lightweight cooperative coroutines for Odin.
//
// Layout inside each stack reservation, low to high:
//
//   [ reserved ... | guard | stack page(s) -> | Coro header ]
//
// The header lives in the top page, above the initial rsp, so an idle
// coroutine touches exactly one page. On Windows the guard page adds 4 KiB of
// commit charge but no resident memory until the stack grows.
//
// There is no `init`/`deinit`: the per-thread state is just `current` (nil
// outside a coroutine) and `root_ctx`, both lazy.

import "base:runtime"

CORO_DEFAULT_STACK_RESERVE :: #config(CORO_DEFAULT_STACK_RESERVE, 1 * 1024 * 1024)
CORO_DEFAULT_STACK_COMMIT  :: #config(CORO_DEFAULT_STACK_COMMIT, 4096)
CORO_POOL_MAX_IDLE         :: #config(CORO_POOL_MAX_IDLE, 256)

MAGIC :: 0xC0F0_FFEE

State :: enum u8 {
	Suspended,
	Running,
	Normal,
	Dead,
}

Coro_Flag :: enum u8 {
	Pooled,
	Overflowed,
}
Coro_Flags :: bit_set[Coro_Flag; u8]

Error :: enum u8 {
	None,
	Out_Of_Memory,
	Invalid_Argument,
	Invalid_Coroutine,
	Invalid_State,
	Pool_In_Use,
	Pooled,
	Unsupported,
}

Options :: struct {
	stack_reserve: uint,
	stack_commit:  uint,
	no_guard:      bool, // explicit opt-out; guard is on by default
	user_data:     rawptr,
}

Coro :: struct {
	ctx:          Ctx,
	odin_context: runtime.Context,
	prev:         ^Coro,
	entry:        proc(co: ^Coro),
	user_data:    rawptr,
	stack:        Stack,
	state:        State,
	flags:        Coro_Flags,
	magic:        u32,
	pool:         ^Pool,
	next_free:    ^Coro,
}

@(thread_local)
current: ^Coro

// Context of the normal thread stack. The first switch saves the real thread
// context here and the matching restore brings it back.
@(thread_local)
root_ctx: Ctx

create :: proc(entry: proc(co: ^Coro), opts: Options = {}) -> (^Coro, Error) {
	if entry == nil {
		return nil, .Invalid_Argument
	}
	opts := opts
	if opts.stack_reserve == 0 {
		opts.stack_reserve = CORO_DEFAULT_STACK_RESERVE
	}
	if opts.stack_commit == 0 {
		opts.stack_commit = CORO_DEFAULT_STACK_COMMIT
	}

	stack, err := stack_create(uintptr(opts.stack_reserve), uintptr(opts.stack_commit), !opts.no_guard)
	if err != .None {
		return nil, err
	}

	co, err2 := coro_from_stack(stack, entry, opts.user_data)
	if err2 != .None {
		stack_destroy(stack)
		return nil, err2
	}
	return co, .None
}

destroy :: proc(co: ^Coro) -> Error {
	if co == nil {
		return .Invalid_Argument
	}
	if co.magic != MAGIC {
		return .Invalid_Coroutine
	}
	if co.pool != nil {
		return .Pooled
	}
	if co.state != .Dead {
		return .Invalid_State
	}
	stack := co.stack
	co.magic = 0
	stack_destroy(stack)
	return .None
}

// Explicitly discard a suspended coroutine. Frames are abandoned: `defer`s do
// not run. Use `destroy` for the normal (dead) path.
abandon :: proc(co: ^Coro) -> Error {
	if co == nil {
		return .Invalid_Argument
	}
	if co.magic != MAGIC {
		return .Invalid_Coroutine
	}
	if co.pool != nil {
		return .Pooled
	}
	if co.state != .Suspended {
		return .Invalid_State
	}
	stack := co.stack
	co.magic = 0
	stack_destroy(stack)
	return .None
}

resume :: proc(co: ^Coro) -> Error {
	if co == nil {
		return .Invalid_Argument
	}
	if co.magic != MAGIC {
		return .Invalid_Coroutine
	}
	if co.state != .Suspended {
		return .Invalid_State
	}

	co.state = .Running
	prev := current
	co.prev = prev
	current = co

	if prev != nil {
		prev.state = .Normal
		switch_ctx(&prev.ctx, &co.ctx)
	} else {
		switch_ctx(&root_ctx, &co.ctx)
	}

	current = prev
	if prev != nil {
		prev.state = .Running
	}
	return .None
}

yield :: proc() -> Error {
	co := current
	if co == nil {
		return .Invalid_State
	}

	prev := co.prev
	co.state = .Suspended
	if prev != nil {
		prev.state = .Running
	}
	current = prev

	if prev != nil {
		switch_ctx(&co.ctx, &prev.ctx)
	} else {
		switch_ctx(&co.ctx, &root_ctx)
	}

	current = co
	return .None
}

running :: proc() -> ^Coro {
	return current
}

status :: proc(co: ^Coro) -> State {
	if co == nil {
		return .Dead
	}
	return co.state
}

get_user_data :: proc(co: ^Coro) -> rawptr {
	if co == nil {
		return nil
	}
	return co.user_data
}

set_user_data :: proc(co: ^Coro, user_data: rawptr) {
	if co != nil {
		co.user_data = user_data
	}
}

@(private = "file")
header_size :: proc() -> uintptr {
	return (uintptr(size_of(Coro)) + 15) & ~uintptr(15)
}

@(private = "file")
coro_from_stack :: proc(stack: Stack, entry: proc(co: ^Coro), user_data: rawptr) -> (^Coro, Error) {
	hdr := header_size()
	if hdr + 16 > stack.top - stack.initial_limit {
		return nil, .Invalid_Argument
	}

	co := (^Coro)(stack.top - hdr)
	header_init(co, stack, entry, user_data)
	return co, .None
}

@(private)
header_init :: proc(co: ^Coro, stack: Stack, entry: proc(co: ^Coro), user_data: rawptr) {
	co.ctx = {}
	// Capture the creator's x87/SSE control state (including MXCSR and the
	// x87 control word). fxrstor will install it when this coroutine starts.
	fxsave_state(&co.ctx.fpu)

	frame := uintptr(co) - 16
	(^uintptr)(frame)^ = transmute(uintptr)wrap_main

	co.ctx.rsp = frame
	co.ctx.r13 = uintptr(co)
	when ODIN_OS == .Windows {
		co.ctx.base = stack.top
		co.ctx.limit = stack.initial_limit
		co.ctx.dealloc = stack.base
	}

	co.prev = nil
	co.entry = entry
	co.user_data = user_data
	co.odin_context = context
	co.stack = stack
	co.state = .Suspended
	co.flags = {}
	co.magic = MAGIC
	co.pool = nil
	co.next_free = nil
}

@(private = "file")
wrap_main :: #force_no_inline proc "c" (co: ^Coro) {
	// `wrap_main` is entered through `ret`, so it has no Odin hidden context
	// parameter. Install the context captured by create/pool_acquire; the
	// entry inherits it exactly like a normal Odin call.
	context = co.odin_context
	co.entry(co)
	co.state = .Dead

	if co.prev != nil {
		switch_ctx(&co.ctx, &co.prev.ctx)
	} else {
		switch_ctx(&co.ctx, &root_ctx)
	}
	for {}
}
