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

typedef struct Volume Volume;

typedef enum
{
	VOLUME_UNDEF,
	VOLUME_CHECKPOINT,
	VOLUME_CHECKPOINT_FULL
} VolumeType;

struct Volume
{
	VolumeType type;
	uint64_t   id;
	Uuid       archive;
	File       file;
	List       link;
};

static inline Volume*
volume_allocate(uint64_t id, Uuid* archive, VolumeType type)
{
	auto self = (Volume*)am_malloc(sizeof(Volume));
	self->type    = type;
	self->id      = id;
	self->archive = *archive;
	file_init(&self->file);
	list_init(&self->link);
	return self;
}

static inline void
volume_free(Volume* self)
{
	file_close(&self->file);
	am_free(self);
}

static inline VolumeType
volume_id_of(const char* name, uint64_t* id, bool* incomplete)
{
	// <id>[.type]
	*incomplete = false;
	*id         = 0;
	while (*name && *name != '.')
	{
		if (unlikely(! isdigit(*name)))
			goto error;
		if (unlikely(uint64_mul_add_overflow(id, *id, 10, *name - '0')))
			goto error;
		name++;
	}
	if (! *name)
		return VOLUME_CHECKPOINT;

	// <id>[.incomplete]
	*incomplete = !strcmp(name, ".incomplete");
	if (*incomplete)
		return VOLUME_CHECKPOINT;

	// <id>[.full]
	if (! strcmp(name, ".full"))
		return VOLUME_CHECKPOINT_FULL;

error:
	return VOLUME_UNDEF;
}

static inline void
volume_open(Volume* self)
{
	// storage/<archive>/<id>[.type]
	char uuid[UUID_SZ];
	char path[PATH_MAX];
	uuid_get(&self->archive, uuid, sizeof(uuid));
	format(path, sizeof(path), "{s}/storage/{s}/{u64}{s}",
	       state_directory(), uuid,
	       self->id,
	       self->type == VOLUME_CHECKPOINT_FULL ? ".full" : "");
	file_open_as(&self->file, path, O_RDONLY, 0);
}

static inline void
volume_close(Volume* self)
{
	file_close(&self->file);
}

static inline void
volume_drop(Volume* self)
{
	// storage/<archive>/<id>[.full]
	char uuid[UUID_SZ];
	uuid_get(&self->archive, uuid, sizeof(uuid));
	fs_unlink("{s}/storage/{s}/{u64}{s}",
	          state_directory(), uuid,
	          self->id,
	          self->type == VOLUME_CHECKPOINT_FULL ? ".full" : "");
}

static inline void
volume_drop_schema(Volume* self)
{
	// storage/<archive>/<id>.sql
	char uuid[UUID_SZ];
	uuid_get(&self->archive, uuid, sizeof(uuid));
	fs_unlink("{s}/storage/{s}/{u64}.sql",
	          state_directory(), uuid,
	          self->id);
}
