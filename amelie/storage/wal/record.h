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

typedef struct Record Record;

enum
{
	RECORD_SYSTEM     = 1ul << 0,
	RECORD_PUBLISH    = 1ul << 1,
	RECORD_PUBLISH_TO = 1ul << 2,
	RECORD_DEPLOY     = 1ul << 3,
	RECORD_DEPLOY_ON  = 1ul << 4
};

struct Record
{
	uint32_t crc;
	uint32_t size;
	uint64_t lsn;
	Uuid     id;
	uint8_t  flags;
} packed;

static inline uint8_t*
record_data(Record* self)
{
	return (uint8_t*)self + sizeof(Record);
}

static inline uint32_t
record_data_size(Record* self)
{
	return self->size - sizeof(Record);
}

static inline void
record_seal(Record* self, uint64_t lsn)
{
	self->lsn = lsn;
	if (config()->wal_crc)
		self->crc = runtime()->crc(0, &self->size, self->size - sizeof(uint32_t));
}

static inline bool
record_validate(Record* self)
{
	auto crc = runtime()->crc(0, &self->size, self->size - sizeof(self->crc));
	return crc == self->crc;
}
