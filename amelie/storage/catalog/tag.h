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

typedef struct Tag Tag;

struct Tag
{
	Rel        rel;
	TagConfig* config;
	Buf        refs;
};

bool tag_create(Catalog*, Tr*, TagConfig*, bool);

always_inline static inline Tag*
tag_of(Rel* self)
{
	return (Tag*)self;
}

static inline void
tag_ref(Tag* self, Rel* rel)
{
	buf_write(&self->refs, &rel, sizeof(Rel**));
}

static inline void
tag_unref(Tag* self, Rel* rel)
{
	auto pos = (Rel**)self->refs.start;
	auto end = (Rel**)self->refs.position;
	while (pos < end)
	{
		if (*pos == rel)
		{
			auto n = end - pos - 1;
			if (n > 0)
				memmove(pos, pos + 1, n * sizeof(Rel**));
			buf_truncate(&self->refs, sizeof(Rel**));
			break;
		}
		pos++;
	}
}
