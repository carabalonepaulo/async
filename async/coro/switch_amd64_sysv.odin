#+build linux amd64
package coro

// System V x86-64 context and switch (Linux).
//
// Context-switch design inspired by minicoro (Eduardo Bart) and Coco
// (Mike Pall), both MIT licensed. See LICENSE in this directory.
//
// Only rsp and the callee-saved GPRs need to be saved; all xmm registers are
// caller-saved on SysV. The same `ret` trick as the Windows backend is used.

Ctx :: struct {
	rsp: uintptr, // 0
	rbx: uintptr, // 8
	rbp: uintptr, // 16
	r12: uintptr, // 24
	r13: uintptr, // 32   also carries `co` into wrap_main
	r14: uintptr, // 40
	r15: uintptr, // 48
}

#assert(size_of(Ctx) == 56)
#assert(offset_of(Ctx, rsp) == 0)
#assert(offset_of(Ctx, r13) == 32)

switch_body :: asm() -> ! [
	#volatile,
	#clobber memory,
	#align_stack,
	#preserve %rsp,
	#preserve %rbx,
	#preserve %rbp,
	#preserve %r12,
	#preserve %r13,
	#preserve %r14,
	#preserve %r15,
] {
	mov [%rdi + 0], %rsp
	mov [%rdi + 8], %rbx
	mov [%rdi + 16], %rbp
	mov [%rdi + 24], %r12
	mov [%rdi + 32], %r13
	mov [%rdi + 40], %r14
	mov [%rdi + 48], %r15

	mov %r15, [%rsi + 48]
	mov %r14, [%rsi + 40]
	mov %r13, [%rsi + 32]
	mov %r12, [%rsi + 24]
	mov %rbp, [%rsi + 16]
	mov %rbx, [%rsi + 8]
	mov %rdi, [%rsi + 32]
	mov %rsp, [%rsi + 0]
	ret
}

naked_switch :: #force_no_inline proc "naked" () {
	switch_body()
}

call_naked_switch :: asm(from, to: ^Ctx, f: proc "naked" ()) [
	from = %rdi,
	to   = %rsi,
	#volatile,
	#clobber memory,
	#clobber %rax,
	#clobber %r11,
	#align_stack,
] {
	mov %rax, from
	mov %r11, to
	call f
}

switch_ctx :: #force_no_inline proc "c" (from, to: ^Ctx) {
	call_naked_switch(from, to, naked_switch)
}
