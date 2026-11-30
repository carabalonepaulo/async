#+build linux amd64
package coro

import "core:mem"
import "core:sys/linux"

PAGE_SIZE :: uintptr(4096)

Stack :: struct {
	base:          uintptr, // start of the mapping
	top:           uintptr, // base + reserve
	reserve:       uintptr,
	initial_limit: uintptr, // first usable page (above the guard)
	commit:        uintptr, // ignored on Linux; kept for API symmetry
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
	if guard && reserve < 2 * PAGE_SIZE {
		return {}, .Invalid_Argument
	}

	addr, errno := linux.mmap(0, uint(reserve), {.READ, .WRITE}, {.PRIVATE, .ANONYMOUS, .NORESERVE})
	if errno != .NONE {
		return {}, .Out_Of_Memory
	}

	base := uintptr(addr)
	top := base + reserve
	initial_limit := base
	if guard {
		initial_limit = base + PAGE_SIZE
		if errno := linux.mprotect(rawptr(base), uint(PAGE_SIZE), {}); errno != .NONE {
			_ = linux.munmap(rawptr(base), uint(reserve))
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
		_ = linux.munmap(rawptr(stack.base), uint(stack.reserve))
	}
}

// Linux has no TEB stack-limit to track. The whole mapping is demand-zero;
// MADV_DONTNEED returns the used physical pages and leaves the guard armed.
// The top page contains the Coro header, so it is excluded from madvise and
// only its stack area is zeroed.
stack_reset :: proc(co: ^Coro) -> Error {
	stack := co.stack
	low := stack.initial_limit
	top_page := stack.top - PAGE_SIZE

	if top_page > low {
		if errno := linux.madvise(rawptr(low), uint(top_page - low), .DONTNEED); errno != .NONE {
			return .Out_Of_Memory
		}
	}

	high := uintptr(co)
	if high > top_page {
		mem.zero(rawptr(top_page), int(high - top_page))
	}
	return .None
}
