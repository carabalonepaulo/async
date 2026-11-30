#+build windows amd64
package coro

// Windows x64 context and switch.
//
// Context-switch design inspired by minicoro (Eduardo Bart) and Coco
// (Mike Pall).
//
// The saved `rsp` points at the return address pushed by `call naked_switch`.
// Restoring `to.rsp` and executing `ret` resumes the other side right after
// its own call, so no saved RIP is needed. A fresh coroutine has a synthetic
// return address pointing at `wrap_main`.
//
// `naked_switch` must take no parameters: LLVM forbids using arguments of a
// naked function. The pointers arrive in %rcx/%rdx through `call_naked_switch`.

Ctx :: struct #align(16) {
	fpu:     [512]u8, // 0   FXSAVE area: x87, MXCSR, xmm0..15
	rsp:     uintptr, // 512
	rbx:     uintptr, // 520
	rbp:     uintptr, // 528
	r12:     uintptr, // 536
	r13:     uintptr, // 544   also carries `co` into wrap_main
	r14:     uintptr, // 552
	r15:     uintptr, // 560
	rdi:     uintptr, // 568
	rsi:     uintptr, // 576
	dealloc: uintptr, // 584   TEB.DeallocationStack (gs:0x1478)
	limit:   uintptr, // 592   NtTib.StackLimit (gs:0x10)
	base:    uintptr, // 600   NtTib.StackBase (gs:0x08)
}

#assert(size_of(Ctx) == 608)
#assert(offset_of(Ctx, fpu) == 0)
#assert(offset_of(Ctx, rsp) == 512)
#assert(offset_of(Ctx, r13) == 544)
#assert(offset_of(Ctx, rdi) == 568)
#assert(offset_of(Ctx, dealloc) == 584)
#assert(offset_of(Ctx, base) == 600)

// TEB.DeallocationStack on Windows x64 (Windows 10/11). Undocumented; if this
// ever needs to support another Windows generation, make it detectable.
TEB_DEALLOCATION_STACK :: 0x1478

// fxsave/fxrstor need a 16-byte aligned 512-byte area. Ctx is 16-aligned and
// `fpu` is at offset 0.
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
	#preserve %rdi,
	#preserve %rsi,
] {
	fxsave [%rcx]

	mov [%rcx + 512], %rsp
	mov [%rcx + 520], %rbx
	mov [%rcx + 528], %rbp
	mov [%rcx + 536], %r12
	mov [%rcx + 544], %r13
	mov [%rcx + 552], %r14
	mov [%rcx + 560], %r15
	mov [%rcx + 568], %rdi
	mov [%rcx + 576], %rsi

	mov %r10, [%gs:0x30]
	mov %r11, [%r10 + 0x1478]
	mov [%rcx + 584], %r11
	mov %r11, [%r10 + 0x10]
	mov [%rcx + 592], %r11
	mov %r11, [%r10 + 0x08]
	mov [%rcx + 600], %r11

	mov %r11, [%rdx + 600]
	mov [%r10 + 0x08], %r11
	mov %r11, [%rdx + 592]
	mov [%r10 + 0x10], %r11
	mov %r11, [%rdx + 584]
	mov [%r10 + 0x1478], %r11

	fxrstor [%rdx]

	mov %r15, [%rdx + 560]
	mov %r14, [%rdx + 552]
	mov %r13, [%rdx + 544]
	mov %r12, [%rdx + 536]
	mov %rbp, [%rdx + 528]
	mov %rbx, [%rdx + 520]
	mov %rdi, [%rdx + 568]
	mov %rsi, [%rdx + 576]
	mov %rcx, [%rdx + 544]
	mov %rsp, [%rdx + 512]
	ret
}

naked_switch :: #force_no_inline proc "naked" () {
	switch_body()
}

call_naked_switch :: asm(from, to: ^Ctx, f: proc "naked" ()) [
	from = %rcx,
	to   = %rdx,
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
