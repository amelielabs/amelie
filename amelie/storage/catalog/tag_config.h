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

typedef struct TagConfig TagConfig;

struct TagConfig
{
	Str  name;
	Str  description;
	Uuid id;
};

static inline TagConfig*
tag_config_allocate()
{
	TagConfig* self;
	self = am_malloc(sizeof(TagConfig));
	str_init(&self->name);
	str_init(&self->description);
	uuid_init(&self->id);
	return self;
}

static inline void
tag_config_free(TagConfig* self)
{
	str_free(&self->name);
	str_free(&self->description);
	am_free(self);
}

static inline void
tag_config_set_name(TagConfig* self, Str* value)
{
	str_assign(&self->name, value);
}

static inline void
tag_config_set_description(TagConfig* self, Str* value)
{
	str_assign(&self->description, value);
}

static inline void
tag_config_set_id(TagConfig* self, Uuid* id)
{
	self->id = *id;
}

static inline TagConfig*
tag_config_copy(TagConfig* self)
{
	auto copy = tag_config_allocate();
	tag_config_set_name(copy, &self->name);
	tag_config_set_description(copy, &self->description);
	tag_config_set_id(copy, &self->id);
	return copy;
}

static inline TagConfig*
tag_config_read(uint8_t** pos)
{
	auto self = tag_config_allocate();
	errdefer(tag_config_free, self);
	Decode obj[] =
	{
		{ DECODE_STR,  "name",        &self->name        },
		{ DECODE_STR,  "description", &self->description },
		{ DECODE_UUID, "id",          &self->id          },
		{ 0,            NULL,          NULL              },
	};
	decode_obj(obj, "tag", pos);
	return self;
}

static inline void
tag_config_write(TagConfig* self, Buf* buf, int flags)
{
	unused(flags);

	// obj
	encode_obj(buf);

	// name
	encode_raw(buf, "name", 4);
	encode_str(buf, &self->name);

	// description
	encode_raw(buf, "description", 11);
	encode_str(buf, &self->description);

	if (flags_has(flags, FMINIMAL))
	{
		encode_obj_end(buf);
		return;
	}

	// id
	encode_raw(buf, "id", 2);
	encode_uuid(buf, &self->id);

	encode_obj_end(buf);
}
