package async

import "core:container/queue"
import "core:mem"
import "core:testing"

CHAN_INITIAL_CAPACITY :: 16

@(private = "file")
Inner_Chan :: struct($T: typeid) {
	waiters: Waiters,
	items:   queue.Queue(T),
}

Chan :: struct($T: typeid) {
	id:      u64,
	_marker: [0]T,
}

create_chan :: proc(
	$T: typeid,
	cap: int = CHAN_INITIAL_CAPACITY,
) -> (
	ch: Chan(T),
	err: mem.Allocator_Error,
) {
	inner := new(Inner_Chan(T), scheduler.allocator) or_return
	init_waiters(&inner.waiters, scheduler.allocator)
	queue.init(&inner.items, cap, scheduler.allocator)

	ref := add_ref(inner)
	return Chan(T){id = ref.id}, .None
}

chan_destroy :: proc(self: Chan($T)) {
	inner, ok := try_remove_ref(Ref(Inner_Chan(T)){id = self.id})
	assert(ok, "attempt to destroy invalid channel")

	deinit_waiters(&inner.waiters)
	queue.destroy(&inner.items)
	free(inner, scheduler.allocator)
}

chan_try_send :: proc(self: Chan($T), value: T) -> (ok: bool) {
	inner := get_inner(self)
	if handle, case_idx, ok := try_remove_waiter(&inner.waiters); ok {
		queue.enqueue(&inner.items, value)
		wake_waiter(Handle(handle), case_idx, true)
		return true
	}
	return false
}

chan_send :: proc(self: Chan($T), value: T) {
	inner := get_inner(self)
	queue.enqueue(&inner.items, value)

	if handle, case_idx, ok := try_remove_waiter(&inner.waiters); ok {
		wake_waiter(Handle(handle), case_idx, true)
	}
}

chan_try_recv :: proc(self: Chan($T)) -> (value: T, ok: bool) {
	inner := try_get_inner(self) or_return
	return queue.pop_front_safe(&inner.items)
}

chan_recv :: proc(self: Chan($T)) -> (value: T, ok: bool) {
	{
		inner := try_get_inner(self) or_return
		if queue.len(inner.items) == 0 {
			add_waiter(&inner.waiters, get_handle(), -1)
			yield()
		}
	}

	inner := try_get_inner(self) or_return
	return queue.pop_front_safe(&inner.items)
}

chan_clear :: proc(self: Chan($T), destroy_item: Maybe(proc(item: ^T)) = nil) {
	inner := get_inner(self)
	if fn, ok := destroy_item.(proc(item: ^T)); ok {
		for {
			item := queue.pop_front_safe(&inner.items) or_break
			fn(&item)
		}
	} else do queue.clear(&inner.items)
}

chan_len :: proc(self: Chan($T)) -> int {
	inner, ok := try_get_inner(self)
	return ok ? queue.len(&inner.items) : 0
}

chan_branch :: proc(self: Chan($T), out: ^T = nil, out_ok: ^bool = nil) -> Case {
	State :: struct {
		ch:     Chan(T),
		out:    ^T,
		out_ok: ^bool,
		waiter: Waiter,
	}

	ud := [CASE_INLINE_STORAGE]rawptr{}
	load_inline(&ud, State)^ = State{self, out, out_ok, {}}

	return Case {
		ud = ud,
		//
		is_alive = proc(self: ^Case) -> bool {
			state := load_inline(&self.ud, State)
			_, ok := try_get_ref(Ref(Inner_Chan(T)){id = state.ch.id})
			return ok
		},
		try = proc(self: ^Case) -> bool {
			state := load_inline(&self.ud, State)
			inner := get_inner(state.ch)

			if item, ok := queue.pop_front_safe(&inner.items); ok {
				if state.out != nil do state.out^ = item
				if state.out_ok != nil do state.out_ok^ = true
				return true
			}

			return false
		},
		complete = proc(self: ^Case, ok: bool) {
			state := load_inline(&self.ud, State)
			inner := get_inner(state.ch)

			if ok {
				value, value_ok := queue.pop_front_safe(&inner.items)
				if state.out != nil do state.out^ = value
				if state.out_ok != nil do state.out_ok^ = value_ok
			} else if state.out_ok != nil do state.out_ok^ = false
		},
		subscribe = proc(self: ^Case, handle: Handle, case_idx: int) {
			state := load_inline(&self.ud, State)
			inner := get_inner(state.ch)
			state.waiter = add_waiter(&inner.waiters, handle, case_idx)
		},
		unsubscribe = proc(self: ^Case, handle: Handle) {
			state := load_inline(&self.ud, State)
			inner := get_inner(state.ch)
			try_remove_waiter_by_id(&inner.waiters, state.waiter)
		},
	}
}

chan_into_rawptr :: #force_inline proc(self: Chan($T)) -> rawptr {
	return transmute(rawptr)(self.id)
}

chan_from_rawptr :: #force_inline proc($T: typeid, ptr: rawptr) -> Chan(T) {
	return Chan(T){id = transmute(u64)(ptr)}
}

@(private = "file")
try_get_inner :: proc(self: Chan($T)) -> (inner: ^Inner_Chan(T), ok: bool) {
	return try_get_ref(Ref(Inner_Chan(T)){id = self.id})
}

@(private = "file")
get_inner :: proc(self: Chan($T)) -> ^Inner_Chan(T) {
	inner, ok := try_get_inner(self)
	assert(ok, "invalid chan")
	return inner
}

@(test)
test_normal :: proc(t: ^testing.T) {
	init()
	defer deinit()

	ch, _ := create_chan(int)
	defer chan_destroy(ch)

	VALUE :: 123

	producer :: proc(t: ^testing.T, ch: Chan(int)) {
		chan_send(ch, VALUE)
	}
	a := spawn(t, ch, producer)

	consumer :: proc(t: ^testing.T, ch: Chan(int)) {
		value, ok := chan_recv(ch)
		testing.expect(t, ok)
		testing.expect(t, value == VALUE)
	}
	b := spawn(t, ch, consumer)

	block(spawn([]Handle{a, b}, proc(handles: []Handle) {
			join_many(handles)
		}))
}

@(test)
test_fail_to_recv :: proc(t: ^testing.T) {
	init()
	defer deinit()

	ch, _ := create_chan(int)

	consumer :: proc(t: ^testing.T, ch: Chan(int)) {
		value, ok := chan_recv(ch)
		testing.expect(t, ok == false)
		testing.expect(t, value == 0)
	}
	a := spawn(t, ch, consumer)

	block(spawn(a, ch, proc(a: Handle, ch: Chan(int)) {
			chan_destroy(ch)
			join(a)
		}))
}

@(test)
test_try_recv :: proc(t: ^testing.T) {
	init()
	defer deinit()

	VALUE :: 123

	ch, _ := create_chan(int)
	defer chan_destroy(ch)

	chan_send(ch, VALUE)

	value, ok := chan_try_recv(ch)
	testing.expect(t, ok)
	testing.expect(t, value == VALUE)
}

@(test)
test_try_send_success :: proc(t: ^testing.T) {
	init()
	defer deinit()

	VALUE :: 123

	ch, _ := create_chan(int)
	defer chan_destroy(ch)

	consumer :: proc(t: ^testing.T, ch: Chan(int)) {
		value, ok := chan_recv(ch)
		testing.expect(t, ok)
		testing.expect(t, value == VALUE)
	}
	a := spawn(t, ch, consumer)

	producer :: proc(t: ^testing.T, ch: Chan(int)) {
		ok := chan_try_send(ch, VALUE)
		testing.expect(t, ok)
	}
	b := spawn(t, ch, producer)

	block(spawn([]Handle{a, b}, proc(handles: []Handle) {
			join_many(handles)
		}))
}

@(test)
test_try_send_fail :: proc(t: ^testing.T) {
	init()
	defer deinit()

	VALUE :: 123

	ch, _ := create_chan(int)
	defer chan_destroy(ch)

	producer :: proc(t: ^testing.T, ch: Chan(int)) {
		ok := chan_try_send(ch, VALUE)
		testing.expect(t, ok == false)
	}
	a := spawn(t, ch, producer)

	block(spawn(a, proc(a: Handle) {join(a)}))
}

@(test)
test_chan_select_alone_win :: proc(t: ^testing.T) {
	init()
	defer deinit()

	VALUE :: 123

	ch, _ := create_chan(int)
	defer chan_destroy(ch)

	consumer :: proc(t: ^testing.T, ch: Chan(int)) {
		value: int
		ok: bool

		idx := select({chan_branch(ch, &value, &ok)})
		testing.expect(t, idx == 0)
		testing.expect(t, ok)
		testing.expect(t, value == VALUE)
	}
	a := spawn(t, ch, consumer)

	producer :: proc(ch: Chan(int)) {
		chan_send(ch, VALUE)
	}
	b := spawn(ch, producer)

	block(spawn([]Handle{a, b}, proc(handles: []Handle) {
			join_many(handles)
		}))
}
