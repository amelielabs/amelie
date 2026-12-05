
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

#include <amelie_base.h>
#include <amelie_io.h>
#include <amelie_lib.h>
#include <amelie_data.h>
#include <amelie_bus.h>

void
bus_init(Bus* self)
{
	self->current    = NULL;
	self->list       = NULL;
	self->list_count = 0;
	self->id         = 0;
	self->waiters    = NULL;
	self->list_count = 0;
	self->subs_count = 0;
	self->errors     = 0;
	spinlock_init(&self->lock);
	list_init(&self->subs);
}

void
bus_free(Bus* self)
{
	auto page = self->list;
	while (page)
	{
		auto next = page->next;
		bus_page_free(page);
		page = next;
	}
	spinlock_free(&self->lock);
}

void
bus_attach(Bus* self, Subscriber* sub)
{
	spinlock_lock(&self->lock);
	list_append(&self->subs, &sub->link);
	self->subs_count++;
	spinlock_unlock(&self->lock);
}

void
bus_detach(Bus* self, Subscriber* sub)
{
	spinlock_lock(&self->lock);

	if (sub->page)
		bus_page_unref(sub->page);

	// update subscribers
	list_unlink(&sub->link);
	self->subs_count--;

	// update waiters
	auto        wait = false;
	Subscriber* prev = NULL;
	Subscriber* ref  = self->waiters;
	for (; ref; ref = ref->wait_next)
	{
		if (ref == sub)
		{
			if (prev == NULL)
				self->waiters = ref->wait_next;
			else
				prev->wait_next = ref->wait_next;
			ref->wait_next = NULL;
			wait = true;
			break;
		}
		prev = ref;
	}

	sub->shutdown = true;
	spinlock_unlock(&self->lock);

	if (wait)
		event_signal(&sub->event);
}

hot void
bus_add(Bus*      self, ActionType type,
        Uuid*     db,
        Complete* complete,
        uint32_t  data_size,
        void*     data)
{
	// ensure size can fit the page
	auto size_page = 2 * 1024 * 1024;
	auto size = sizeof(Action) + data_size;

	if (unlikely(size > (size_page - sizeof(BusPage))))
		error("bus: max page capacity {d} exceeded", size_page);

	spinlock_lock(&self->lock);

	// add new page
	auto page = self->current;
	if (unlikely(!page || (page->size - page->position) < size))
	{
		page = bus_page_allocate(size_page);
		if (unlikely(! page))
		{
			spinlock_unlock(&self->lock);
			error_system();
		}
		if (self->current)
			self->current->next = page;
		else
			self->list = page;
		self->list_count++;
		self->current = page;
	}

	// write action
	assert((page->size - page->position) >= size);
	auto action = (Action*)((uint8_t*)page + page->position);
	action->id   = self->id++;
	action->type = type;
	if (db)
		action->db = *db;
	else
		uuid_init(&action->db);
	action->complete  = complete;
	action->data_size = data_size;
	if (data_size > 0)
		memcpy(action->data, data, data_size);
	page->last      = action;
	page->position += size;

	// resume waiters
	auto sub = self->waiters;
	self->waiters = NULL;

	spinlock_unlock(&self->lock);

	// resume waiters
	while (sub)
	{
		auto next = sub->wait_next;
		sub->wait_next = NULL;
		event_signal(&sub->event);
		sub = next;
	}
}

static inline BusPage*
bus_gc(Bus* self)
{
	if (likely(!self->list || self->list->refs > 0))
		return NULL;

	BusPage* head = self->list;
	BusPage* page = head;
	BusPage* prev = NULL;
	auto count = 0;
	while (page != self->current && !page->refs)
	{
		prev = page;
		page = page->next;
		count++;
	}

	self->list = page;
	self->list_count -= count;
	if (prev)
		prev->next = NULL;

	return head;
}

Action*
bus_next(Bus* self, Subscriber* sub)
{
	// iterate current page slice
	if (likely(sub->pos < sub->end))
	{
		sub->pos = (Action*)(sub->pos->data + sub->pos->data_size);
		return sub->pos;
	}

	auto event = &sub->event;
	event_attach(&sub->event);

	BusPage* gc = NULL;
	for (;;)
	{
		spinlock_lock(&self->lock);

		if (unlikely(sub->shutdown))
		{
			sub->pos = NULL;
			spinlock_unlock(&self->lock);
			break;
		}

		if (likely(sub->end))
		{
			assert(sub->pos == sub->end);

			// iterate current page
			auto page = sub->page;
			if (sub->end < page->last)
			{
				sub->pos = (Action*)(sub->pos->data + sub->pos->data_size);
				sub->end = page->last;
				spinlock_unlock(&self->lock);
				break;
			}

			// next page
			if (page->next)
			{
				bus_page_unref(sub->page);

				sub->page = page->next;
				sub->pos  = (Action*)sub->page->data;
				sub->end  = (Action*)sub->page->last;

				bus_page_ref(sub->page);

				// collect pages ready for gc
				gc = bus_gc(self);
				spinlock_unlock(&self->lock);
				break;
			}

		} else
		{
			// first iteration
			if (self->list)
			{
				sub->page = self->list;
				sub->pos  = (Action*)sub->page->data;
				sub->end  = (Action*)sub->page->last;

				bus_page_ref(sub->page);
				spinlock_unlock(&self->lock);
				break;
			}
		}

		// (wait for updates)
		sub->wait_next = self->waiters;
		self->waiters  = sub;

		spinlock_unlock(&self->lock);

		// wait
		event_wait(event, -1);
	}

	// cleanup
	if (unlikely(gc))
	{
		while (gc)
		{
			auto next = gc->next;
			bus_page_free(gc);
			gc = next;
		}
	}

	return sub->pos;
}
