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
	VOLUME_SCHEMA,
	VOLUME_SCHEMA_INCOMPLETE,
	VOLUME_CHECKPOINT,
	VOLUME_CHECKPOINT_DIFF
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
volume_id_of(const char* name, uint64_t* id)
{
	// <id>[.type]
	*id = 0;
	while (*name && *name != '.')
	{
		if (unlikely(! isdigit(*name)))
			goto error;
		if (unlikely(uint64_mul_add_overflow(id, *id, 10, *name - '0')))
			goto error;
		name++;
	}
	if (! *name)
		return VOLUME_SCHEMA;

	// <id>.incomplete
	if (! strcmp(name, ".incomplete"))
		return VOLUME_SCHEMA_INCOMPLETE;

	// <id>.checkpoint
	if (! strcmp(name, ".checkpoint"))
		return VOLUME_CHECKPOINT;

	// <id>.diff
	if (! strcmp(name, ".diff"))
		return VOLUME_CHECKPOINT_DIFF;

error:
	return VOLUME_UNDEF;
}

static inline const char*
volume_type_of(VolumeType type)
{
	switch (type) {
	case VOLUME_SCHEMA:            return "";
	case VOLUME_SCHEMA_INCOMPLETE: return ".incomplete";
	case VOLUME_CHECKPOINT:        return ".checkpoint";
	case VOLUME_CHECKPOINT_DIFF:   return ".diff";
	default:
		break;
	}
	return "";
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
	       volume_type_of(self->type));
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
	// storage/<archive>/<id>[.checkpoint]
	// storage/<archive>/<id>[.diff]
	char uuid[UUID_SZ];
	uuid_get(&self->archive, uuid, sizeof(uuid));
	fs_unlink("{s}/storage/{s}/{u64}{s}",
	          state_directory(), uuid,
	          self->id,
	          volume_type_of(self->type));
}

static inline void
volume_drop_schema(Volume* self)
{
	// storage/<archive>/<id>
	char uuid[UUID_SZ];
	uuid_get(&self->archive, uuid, sizeof(uuid));
	fs_unlink("{s}/storage/{s}/{u64}{s}",
	          state_directory(), uuid,
	          self->id,
	          volume_type_of(VOLUME_SCHEMA));
}
