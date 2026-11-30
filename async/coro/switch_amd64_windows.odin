#+build windows amd64
package coro

// Windows x64 context and switch.
//
// Context-switch design inspired by minicoro (Eduardo Bart) and Coco
// (Mike Pall), both MIT licensed. See LICENSE in this directory.
//
// The saved `rsp` points at the return address pushed by `call naked_switch`.
// Restoring `to.rsp` and executing `ret` resumes the other side right after
// its own call, so no saved RIP is needed. A fresh coroutine has a synthetic
// return address pointing at `wrap_main`.
//
// `naked_switch` must take no parameters: LLVM forbids using arguments of a
// naked function. The pointers arrive in %rcx/%rdx through `call_naked_switch`.

Ctx :: struct {
	rsp:     uintptr, // 0
	rbx:     uintptr, // 8
	rbp:     uintptr, // 16
	r12:     uintptr, // 24
	r13:     uintptr, // 32   also carries `co` into wrap_main
	r14:     uintptr, // 40
	r15:     uintptr, // 48
	rdi:     uintptr, // 56
	rsi:     uintptr, // 64
	xmm6:    [2]u64, // 72
	xmm7:    [2]u64, // 88
	xmm8:    [2]u64, // 104
	xmm9:    [2]u64, // 120
	xmm10:   [2]u64, // 136
	xmm11:   [2]u64, // 152
	xmm12:   [2]u64, // 168
	xmm13:   [2]u64, // 184
	xmm14:   [2]u64, // 200
	xmm15:   [2]u64, // 216
	dealloc: uintptr, // 232  TEB.DeallocationStack (gs:0x1478)
	limit:   uintptr, // 240  NtTib.StackLimit (gs:0x10)
	base:    uintptr, // 248  NtTib.StackBase (gs:0x08)
}

#assert(size_of(Ctx) == 256)
#assert(offset_of(Ctx, rsp) == 0)
#assert(offset_of(Ctx, r13) == 32)
#assert(offset_of(Ctx, rdi) == 56)
#assert(offset_of(Ctx, xmm6) == 72)
#assert(offset_of(Ctx, dealloc) == 232)
#assert(offset_of(Ctx, base) == 248)

// TEB.DeallocationStack on Windows x64 (Windows 10/11). Undocumented; if this
// ever needs to support another Windows generation, make it detectable.
TEB_DEALLOCATION_STACK :: 0x1478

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
	#preserve %xmm6,
	#preserve %xmm7,
	#preserve %xmm8,
	#preserve %xmm9,
	#preserve %xmm10,
	#preserve %xmm11,
	#preserve %xmm12,
	#preserve %xmm13,
	#preserve %xmm14,
	#preserve %xmm15,
] {
	mov [%rcx + 0], %rsp
	mov [%rcx + 8], %rbx
	mov [%rcx + 16], %rbp
	mov [%rcx + 24], %r12
	mov [%rcx + 32], %r13
	mov [%rcx + 40], %r14
	mov [%rcx + 48], %r15
	mov [%rcx + 56], %rdi
	mov [%rcx + 64], %rsi
	movups [%rcx + 72], %xmm6
	movups [%rcx + 88], %xmm7
	movups [%rcx + 104], %xmm8
	movups [%rcx + 120], %xmm9
	movups [%rcx + 136], %xmm10
	movups [%rcx + 152], %xmm11
	movups [%rcx + 168], %xmm12
	movups [%rcx + 184], %xmm13
	movups [%rcx + 200], %xmm14
	movups [%rcx + 216], %xmm15

	mov %r10, [%gs:0x30]
	mov %r11, [%r10 + 0x1478]
	mov [%rcx + 232], %r11
	mov %r11, [%r10 + 0x10]
	mov [%rcx + 240], %r11
	mov %r11, [%r10 + 0x08]
	mov [%rcx + 248], %r11

	mov %r11, [%rdx + 248]
	mov [%r10 + 0x08], %r11
	mov %r11, [%rdx + 240]
	mov [%r10 + 0x10], %r11
	mov %r11, [%rdx + 232]
	mov [%r10 + 0x1478], %r11

	movups %xmm6, [%rdx + 72]
	movups %xmm7, [%rdx + 88]
	movups %xmm8, [%rdx + 104]
	movups %xmm9, [%rdx + 120]
	movups %xmm10, [%rdx + 136]
	movups %xmm11, [%rdx + 152]
	movups %xmm12, [%rdx + 168]
	movups %xmm13, [%rdx + 184]
	movups %xmm14, [%rdx + 200]
	movups %xmm15, [%rdx + 216]

	mov %r15, [%rdx + 48]
	mov %r14, [%rdx + 40]
	mov %r13, [%rdx + 32]
	mov %r12, [%rdx + 24]
	mov %rbp, [%rdx + 16]
	mov %rbx, [%rdx + 8]
	mov %rdi, [%rdx + 56]
	mov %rsi, [%rdx + 64]
	mov %rcx, [%rdx + 32]
	mov %rsp, [%rdx + 0]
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
