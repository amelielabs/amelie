#pragma once

//
// amelie.
//
// Real-Time SQL OLTP Database.
//
// Copyright (c) 2024 Dmitry Simonenko.
// Copyright (c) 2024 Amelie Labs.
//
// AGPL-3.0 Licensed.
//

typedef struct Channel Channel;

struct Channel
{
	Ring       ring;
	Mailbox    mailbox;
	atomic_u32 sleep;
	Notify     notify;
};

static inline void
channel_init(Channel* self)
{
	self->sleep = 0;
	ring_init(&self->ring);
	ring_prepare(&self->ring, 8192);
	mailbox_init(&self->mailbox);
	notify_init(&self->notify);
}

static inline void
channel_free(Channel* self)
{
	ring_free(&self->ring);
}

static inline int
channel_open(Channel* self, Poller* poller)
{
	return notify_open(&self->notify, poller, NULL, NULL);
}

static inline void
channel_close(Channel* self)
{
	notify_close(&self->notify);
}

static inline void
channel_set_sleep(Channel* self, int value)
{
	atomic_u32_set(&self->sleep, value);
}

static inline void
channel_attach(Channel* self, Event* event)
{
	event_set_channel(event, self);
}

hot static inline void
channel_send(Channel* self, Ipc* ipc)
{
	if (! ipc_ref(ipc))
		return;
	ring_write(&self->ring, ipc);

	if (atomic_u32_of(&self->sleep))
		notify_signal(&self->notify);
}

hot static inline void
channel_process(Channel* self)
{
	Event* event;
	Ipc* ipc;
	while ((ipc = ring_read(&self->ring)))
	{
		if (ipc->id == IPC_EVENT) {
			event = (Event*)ipc;
		} else {
			auto msg = (Msg*)ipc;
			mailbox_append(&self->mailbox, msg);
			event = &self->mailbox.event;
		}
		event_signal_local(event);
		ipc_unref(ipc);
	}
}

static inline uint64_t
channel_pending(Channel* self)
{
	return ring_pending(&self->ring);
}
