#+build linux amd64
package coro

// System V x86-64 context and switch (Linux).
//
// Context-switch design inspired by minicoro (Eduardo Bart) and Coco
// (Mike Pall).
//
// Only rsp and the callee-saved GPRs need to be saved; all xmm registers are
// caller-saved on SysV. fxsave/fxrstor also preserves MXCSR and the x87
// control word, which are callee-saved on both Windows and SysV.
// The same `ret` trick as the Windows backend is used.

Ctx :: struct #align(16) {
	fpu: [512]u8, // 0   FXSAVE area: x87, MXCSR, xmm0..15
	rsp: uintptr, // 512
	rbx: uintptr, // 520
	rbp: uintptr, // 528
	r12: uintptr, // 536
	r13: uintptr, // 544   also carries `co` into wrap_main
	r14: uintptr, // 552
	r15: uintptr, // 560
}

#assert(size_of(Ctx) == 576)
#assert(offset_of(Ctx, fpu) == 0)
#assert(offset_of(Ctx, rsp) == 512)
#assert(offset_of(Ctx, r13) == 544)

fxsave_state :: asm(p: rawptr) [
	#volatile,
	#clobber memory,
] {
	fxsave [p]
}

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
	fxsave [%rdi]

	mov [%rdi + 512], %rsp
	mov [%rdi + 520], %rbx
	mov [%rdi + 528], %rbp
	mov [%rdi + 536], %r12
	mov [%rdi + 544], %r13
	mov [%rdi + 552], %r14
	mov [%rdi + 560], %r15

	fxrstor [%rsi]

	mov %r15, [%rsi + 560]
	mov %r14, [%rsi + 552]
	mov %r13, [%rsi + 544]
	mov %r12, [%rsi + 536]
	mov %rbp, [%rsi + 528]
	mov %rbx, [%rsi + 520]
	mov %rdi, [%rsi + 544]
	mov %rsp, [%rsi + 512]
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
