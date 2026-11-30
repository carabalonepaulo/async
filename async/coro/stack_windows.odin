#+build windows amd64
package coro

import "core:mem"
import "core:sys/windows"

PAGE_SIZE :: uintptr(4096)

Stack :: struct {
	base:          uintptr, // start of the reservation
	top:           uintptr, // base + reserve (page aligned)
	reserve:       uintptr,
	initial_limit: uintptr, // lowest committed non-guard page
	commit:        uintptr, // bytes initially committed
	guard:         bool,
}

align_up_page :: proc(n: uintptr) -> uintptr {
	return (n + PAGE_SIZE - 1) & ~(PAGE_SIZE - 1)
}

stack_create :: proc(reserve, commit: uintptr, guard: bool) -> (Stack, Error) {
	if reserve == 0 || commit == 0 {
		return {}, .Invalid_Argument
	}

	reserve := align_up_page(reserve)
	commit := align_up_page(commit)
	if commit > reserve {
		return {}, .Invalid_Argument
	}
	if guard && commit + PAGE_SIZE > reserve {
		return {}, .Invalid_Argument
	}

	base := uintptr(windows.VirtualAlloc(nil, uint(reserve), windows.MEM_RESERVE, windows.PAGE_NOACCESS))
	if base == 0 {
		return {}, .Out_Of_Memory
	}

	top := base + reserve
	initial_limit := top - commit

	if windows.VirtualAlloc(rawptr(initial_limit), uint(commit), windows.MEM_COMMIT, windows.PAGE_READWRITE) == nil {
		_ = windows.VirtualFree(rawptr(base), 0, windows.MEM_RELEASE)
		return {}, .Out_Of_Memory
	}

	if guard {
		guard_page := initial_limit - PAGE_SIZE
		if windows.VirtualAlloc(rawptr(guard_page), uint(PAGE_SIZE), windows.MEM_COMMIT, windows.PAGE_READWRITE | windows.PAGE_GUARD) == nil {
			_ = windows.VirtualFree(rawptr(base), 0, windows.MEM_RELEASE)
			return {}, .Out_Of_Memory
		}
	}

	return Stack {
		base          = base,
		top           = top,
		reserve       = reserve,
		initial_limit = initial_limit,
		commit        = commit,
		guard         = guard,
	}, .None
}

stack_destroy :: proc(stack: Stack) {
	if stack.base != 0 {
		_ = windows.VirtualFree(rawptr(stack.base), 0, windows.MEM_RELEASE)
	}
}

// Decommits everything the coroutine grew past `initial_limit`, re-arms the
// guard, and zeroes the initial commit area (up to the header at `co`).
stack_reset :: proc(co: ^Coro) -> Error {
	stack := co.stack
	limit := co.ctx.limit

	if limit < stack.initial_limit {
		start := limit - PAGE_SIZE
		if start < stack.base {
			start = stack.base
		}
		size := stack.initial_limit - start
		if size > 0 {
			if windows.VirtualFree(rawptr(start), uint(size), windows.MEM_DECOMMIT) == windows.FALSE {
				return .Out_Of_Memory
			}
		}
		if stack.guard {
			guard_page := stack.initial_limit - PAGE_SIZE
			if windows.VirtualAlloc(rawptr(guard_page), uint(PAGE_SIZE), windows.MEM_COMMIT, windows.PAGE_READWRITE | windows.PAGE_GUARD) == nil {
				return .Out_Of_Memory
			}
		}
	}

	// Keep the header (`Coro`) intact; clean the stack area of the initial
	// commit so a reused coroutine does not observe stale data.
	low := stack.initial_limit
	high := uintptr(co)
	if high > low {
		mem.zero(rawptr(low), int(high - low))
	}

	co.ctx.limit = stack.initial_limit
	return .None
}
