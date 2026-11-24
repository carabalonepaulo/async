package async

import "base:builtin"
import "base:runtime"
import "core:c"
import "core:container/queue"
import "core:fmt"
import "core:mem"
import "core:time"

import "coro"
import "storage"
import tw "time_wheel"
import "vmem"

INITIAL_CAPACITY :: #config(ASYNC_INITIAL_CAPACITY, 64)

RESOURCE_INLINE_STORAGE :: 16
CASE_INLINE_STORAGE :: 5

DEFAULT_STACK_SIZE :: #config(ASYNC_DEFAULT_STACK_SIZE, 2 * mem.Megabyte)

Internal_Resource :: enum {
	Unknown,
	Coroutine,
	Timer,
	Channel,
	Cancel_Token,
	Semaphore,
	One_Shot,
	Wait_Group,
	Broadcaster,
}

Resource :: struct {
	id:   int,
	ud:   [RESOURCE_INLINE_STORAGE]rawptr,
	drop: proc(self: ^Resource),
}

Ref :: struct($T: typeid) {
	id:      u64,
	_marker: [0]T,
}

@(private)
Hook :: enum {
	Exit,
}

@(private)
Closure :: struct {
	ud: rawptr,
	fn: proc(ud: rawptr),
}

@(private)
Task :: struct {
	ud: [CASE_INLINE_STORAGE]rawptr,
	fn: proc(ud: ^[CASE_INLINE_STORAGE]rawptr) -> bool,
}

@(private)
Internal_State :: struct {
	ctx:    runtime.Context,
	co:     ^coro.Coro,
	fn:     rawptr,
	id:     u64,
	hooks:  [Hook]Closure,
	winner: Maybe(int),
	args:   u64,
	queued: bool,
}

Handle :: distinct u64

Scheduler :: struct {
	scheduled:         queue.Queue(Task),
	resources:         storage.Storage(Resource),
	refs:              storage.Storage(rawptr),
	ready:             queue.Queue(u64),
	active_coroutines: uint,
	time_wheel:        tw.Time_Wheel,
	finished:          [dynamic]tw.Task,
	allocator:         mem.Allocator,
}

@(private, thread_local)
scheduler: Scheduler

scheduler_init :: proc(allocator := context.allocator) -> (err: mem.Allocator_Error) {
	defer if err != .None do scheduler = {}

	storage.init(&scheduler.resources, INITIAL_CAPACITY) or_return
	defer if err != .None do storage.deinit(&scheduler.resources)

	storage.init(&scheduler.refs, INITIAL_CAPACITY) or_return
	defer if err != .None do storage.deinit(&scheduler.refs)

	queue.init(&scheduler.scheduled) or_return
	defer if err != .None do queue.destroy(&scheduler.scheduled)

	queue.init(&scheduler.ready) or_return
	defer if err != .None do queue.destroy(&scheduler.ready)

	tw.init(&scheduler.time_wheel, 1 * time.Millisecond)
	scheduler.finished = make([dynamic]tw.Task) or_return
	defer if err != .None do delete(scheduler.finished)

	scheduler.allocator = allocator

	return .None
}

scheduler_deinit :: proc() {
	context.allocator = scheduler.allocator

	storage.retain(&scheduler.resources, nil, proc(id: u64, res: ^Resource, ud: rawptr) -> bool {
		if res.drop != nil {
			res.drop(res)
			return false
		}
		fmt.printfln("resource leak: %v", res.id)
		return true
	})
	assert(storage.count(&scheduler.resources) == 0, "scheduler has active resources")

	queue.destroy(&scheduler.scheduled)
	queue.destroy(&scheduler.ready)
	storage.deinit(&scheduler.resources)
	storage.deinit(&scheduler.refs)

	tw.deinit(&scheduler.time_wheel)
	delete(scheduler.finished)

	scheduler = {}
}

run :: proc(sleep: time.Duration = 0) {
	for get_pending() > 0 {
		poll()
		if sleep > 0 do time.sleep(sleep)
	}
}

block :: proc(handle: Handle, sleep: time.Duration = 0) {
	for {
		storage.get_ptr(&scheduler.resources, u64(handle)) or_break
		poll()
		if sleep > 0 do time.sleep(sleep)
	}
}

poll :: proc() {
	len := queue.len(scheduler.scheduled)
	for _ in 0 ..< len {
		meta := queue.dequeue(&scheduler.scheduled)
		if meta.fn(&meta.ud) do queue.enqueue(&scheduler.scheduled, meta)
	}

	ready_count := queue.len(scheduler.ready)
	for _ in 0 ..< ready_count {
		handle := queue.pop_front(&scheduler.ready)
		res := try_get_resource(handle) or_continue

		ud := transmute(^Internal_State)(res.ud[0])
		ud.queued = false
		coro.check(coro.resume(ud.co))

		if coro.status(ud.co) == .Dead {
			try_remove_resource(handle)
			coro.check(coro.destroy(ud.co))
			free(ud, scheduler.allocator)
			scheduler.active_coroutines -= 1
		}
	}

	tw.spin(&scheduler.time_wheel, &scheduler.finished)
	if builtin.len(scheduler.finished) > 0 {
		for id in scheduler.finished {
			if res, ok := storage.remove(&scheduler.resources, id); ok {
				closure := load_inline(&res.ud, Closure)
				closure.fn(closure.ud)
			}
		}
	}
	runtime.clear(&scheduler.finished)
}

join :: proc(handle: Handle) {
	state, ok := get_internal_state(handle)
	if !ok do return

	assert(state.hooks[.Exit].fn == nil, "multiple join calls on the same handle")
	state.hooks[.Exit] = Closure {
		ud = transmute(rawptr)(get_handle()),
		fn = auto_cast proc(handle: Handle) {wake(handle)},
	}
	yield()
}

join_many :: proc(handles: []Handle) {
	wg := create_wait_group()
	defer destroy(wg)
	for handle in handles {
		state := get_internal_state(handle) or_continue
		assert(state.hooks[.Exit].fn == nil, "multiple join calls on the same handle")
		state.hooks[.Exit] = Closure {
			ud = transmute(rawptr)(wg),
			fn = auto_cast proc(wg: Wait_Group) {done(wg)},
		}
		add(wg)
	}
	wait(wg)
}

timer :: proc(n: time.Duration, fn: proc(ud: rawptr), ud: rawptr = nil) -> u64 {
	res := Resource {
		id = auto_cast Internal_Resource.Timer,
		drop = proc(self: ^Resource) {},
	}
	load_inline(&res.ud, Closure)^ = Closure{ud, fn}
	id := storage.add(&scheduler.resources, res)
	tw.after(&scheduler.time_wheel, n, tw.Task(id))
	return id
}

sleep :: proc(n: time.Duration) {
	ud := get_current_internal_state()
	fn := proc(ud: rawptr) {wake(Handle(transmute(u64)(ud)))}
	timer(n, fn, transmute(rawptr)(ud.id))
	yield()
}

sleep_or_cancel :: proc(n: time.Duration, cancel: Cancel_Token) -> (ok: bool) {
	return select({branch(cancel)}, timeout = n) == -1
}

reschedule :: #force_inline proc() {
	wake(get_handle())
	yield()
}

wake :: proc(self: Handle) {
	ud, ok := get_internal_state(self)
	assert(ok, "invalid task id")
	// Two branches of the same select can become ready in the same turn. The
	// coroutine must be resumed once; the last winner is kept by wake_case.
	if ud.queued do return
	ud.queued = true
	queue.enqueue(&scheduler.ready, u64(self))
}

yield :: #force_inline proc() {
	coro.check(coro.yield(coro.running()))
}

@(private)
get_current_internal_state :: #force_inline proc() -> ^Internal_State {
	return (^Internal_State)(coro.get_user_data(coro.running()))
}

@(private)
get_internal_state :: #force_inline proc(handle: Handle) -> (state: ^Internal_State, ok: bool) {
	res := storage.get_ptr(&scheduler.resources, u64(handle)) or_return
	return transmute(^Internal_State)(res.ud[0]), true
}

get_scheduler :: #force_inline proc() -> ^Scheduler {
	return &scheduler
}

get_handle :: #force_inline proc() -> Handle {
	ud := get_current_internal_state()
	return Handle(ud.id)
}

get_pending :: #force_inline proc() -> uint {
	return scheduler.active_coroutines
}

@(private)
create_ud :: proc(fn: rawptr, args: u64 = 0) -> ^Internal_State {
	context.allocator = scheduler.allocator
	entry := storage.entry(&scheduler.resources)

	ud := new(Internal_State)
	ud.ctx = context
	ud.fn = fn
	ud.id = storage.get_id(&entry)
	ud.args = args
	ud.queued = false

	res := Resource{}
	res.id = auto_cast Internal_Resource.Coroutine
	res.ud[0] = ud
	storage.insert(&entry, res)

	scheduler.active_coroutines += 1
	return ud
}

@(private)
create_desc :: proc(raw_fn: proc "c" (co: ^coro.Coro), ud: ^Internal_State) -> (desc: coro.Desc) {
	desc = coro.desc_init(raw_fn, DEFAULT_STACK_SIZE)
	desc.user_data = ud
	desc.storage_size = 0
	desc.allocator_data = ud
	desc.alloc_cb = proc "c" (size: c.size_t, allocator_data: rawptr) -> rawptr {
		context = runtime.default_context()
		when ODIN_DEBUG && ODIN_OS == .Windows {
			ptr, _ := mem.alloc(int(size), allocator = runtime.default_allocator())
			return ptr
		} else {
			ud := (^Internal_State)(allocator_data)
			buf, _ := vmem.reserve(uint(size))
			return raw_data(buf)
		}
	}
	desc.dealloc_cb = proc "c" (ptr: rawptr, size: c.size_t, allocator_data: rawptr) {
		context = runtime.default_context()
		when ODIN_DEBUG && ODIN_OS == .Windows {
			mem.free_with_size(ptr, int(size), allocator = runtime.default_allocator())
		} else {
			vmem.release((cast([^]u8)(ptr))[:size])
		}
	}
	return
}

handle_into_rawptr :: #force_inline proc(handle: Handle) -> rawptr {
	return transmute(rawptr)(handle)
}

handle_from_rawptr :: #force_inline proc(ptr: rawptr) -> Handle {
	return transmute(Handle)(ptr)
}

@(private)
call_hook :: proc(state: ^Internal_State, hook: Hook) {
	closure := state.hooks[hook]
	if closure.fn != nil do closure.fn(closure.ud)
}

load_inline :: #force_inline proc(storage: ^[$N]rawptr, $T: typeid) -> ^T {
	#assert(size_of(T) <= N * size_of(rawptr))
	#assert(align_of(T) <= align_of(rawptr))
	return (^T)(&storage[0])
}

store_inline :: #force_inline proc(storage: ^[$N]rawptr, value: $T) {
	#assert(size_of(T) <= N * size_of(rawptr))
	#assert(align_of(T) <= align_of(rawptr))
	(^T)(&storage[0])^ = value
}

try_get_resource :: #force_inline proc(id: u64) -> (^Resource, bool) {
	return storage.get_ptr(&scheduler.resources, id)
}

add_resource :: #force_inline proc(res: Resource) -> u64 {
	return storage.add(&scheduler.resources, res)
}

try_remove_resource :: #force_inline proc(id: u64) -> (Resource, bool) {
	return storage.remove(&scheduler.resources, id)
}

has_resource :: #force_inline proc(id: u64) -> bool {
	_, ok := storage.get_ptr(&scheduler.resources, id)
	return ok
}

try_get_ref :: #force_inline proc(ref: Ref($T)) -> (ptr: ^T, ok: bool) {
	ud := storage.get(&scheduler.refs, ref.id) or_return
	return (^T)(ud), true
}

add_ref :: #force_inline proc(ptr: ^$T) -> Ref(T) {
	id := storage.add(&scheduler.refs, ptr)
	return Ref(T){id = id}
}

try_remove_ref :: #force_inline proc(ref: Ref($T)) -> (ptr: ^T, ok: bool) {
	raw_ptr := storage.remove(&scheduler.refs, ref.id) or_return
	return (^T)(raw_ptr), true
}

has_ref :: #force_inline proc(ref: Ref($T)) -> bool {
	_, ok := storage.get_ptr(&scheduler.refs, ref.id)
	return ok
}

as_ref :: #force_inline proc(id: u64, $T: typeid) -> Ref(T) {
	return Ref(T){id = id}
}
