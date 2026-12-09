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
	VOLUME_CHECKPOINT_DIFF,
	VOLUME_ARCHIVE
} VolumeType;

struct Volume
{
	VolumeType type;
	uint64_t   id;
	Uuid       id_archive;
	File       file;
	List       link;
};

static inline Volume*
volume_allocate(VolumeType type,
                uint64_t   id,
                Uuid*      id_archive)
{
	auto self = (Volume*)am_malloc(sizeof(Volume));
	self->type       = type;
	self->id         = id;
	self->id_archive = *id_archive;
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

	// <id>.archive
	if (! strncmp(name, ".archive.", 9))
		return VOLUME_ARCHIVE;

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
	case VOLUME_ARCHIVE:           return ".archive";
	default:
		break;
	}
	return "";
}

static inline void
volume_path(Volume* self, VolumeType type, char* path)
{
	// storage/<id_archive>/<id>[.type]
	char uuid[UUID_SZ];
	uuid_get(&self->id_archive, uuid, sizeof(uuid));

	// <id>.incomplete
	// <id>
	// <id>.checkpoint
	// <id>.diff
	// <id>.archive
	format(path, PATH_MAX, "{s}/storage/{s}/{u64}{s}",
	       state_directory(), uuid,
	       self->id,
	       volume_type_of(type));
}

static inline void
volume_open(Volume* self)
{
	// storage/<id_archive>/<id>[.type]
	char path[PATH_MAX];
	volume_path(self, self->type, path);
	file_open_rdonly(&self->file, path);
}

static inline void
volume_create(Volume* self)
{
	// storage/<id_archive>/<id>[.type]
	char path[PATH_MAX];
	volume_path(self, self->type, path);
	file_create(&self->file, path);
}

static inline void
volume_close(Volume* self)
{
	file_close(&self->file);
}

static inline void
volume_drop(Volume* self)
{
	char path[PATH_MAX];
	volume_path(self, self->type, path);
	fs_unlink_if_exists("{s}", path);
}

static inline void
volume_drop_schema(Volume* self)
{
	char path[PATH_MAX];
	volume_path(self, VOLUME_SCHEMA, path);
	fs_unlink_if_exists("{s}", path);
}
