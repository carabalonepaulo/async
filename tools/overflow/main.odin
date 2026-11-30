// Stack overflow probe. Run this as a separate process; it is expected to
// die with STATUS_STACK_OVERFLOW (0xC00000FD) on Windows or SIGSEGV on Linux.
//
//   odin run tools/overflow
//
package main

import "core:fmt"

import "../../async/coro"

when ODIN_OS == .Windows {
	foreign import kernel32 "system:Kernel32.lib"

	@(default_calling_convention = "system")
	foreign kernel32 {
		SetErrorMode :: proc(uMode: u32) -> u32 ---
	}

	SEM_NOGPFAULTERRORBOX :: 0x0002
}

recurse :: #force_no_inline proc(n: int) -> u64 {
	buf: [256 * 1024]u8
	buf[0] = u8(n)
	buf[len(buf) - 1] = u8(n)
	return u64(buf[0]) + recurse(n + 1)
}

entry :: proc(co: ^coro.Coro) {
	_ = recurse(0)
}

main :: proc() {
	when ODIN_OS == .Windows {
		_ = SetErrorMode(SEM_NOGPFAULTERRORBOX)
	}

	co, err := coro.create(entry, coro.Options{
		stack_reserve = 64 * 1024,
		stack_commit  = 4096,
	})
	if err != .None {
		fmt.println("create failed:", err)
		return
	}

	fmt.println("resuming; expected stack overflow (0xC00000FD / SIGSEGV)")
	_ = coro.resume(co)
	fmt.println("unexpected: resume returned without overflowing")
}
