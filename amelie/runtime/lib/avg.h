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

typedef struct Avg Avg;

struct Avg
{
	union {
		int64_t  sum_int;
		double   sum_double;
		uint64_t sum_decimal;
	};
	int64_t count;
};

static inline void
avg_init(Avg* self)
{
	memset(self, 0, sizeof(*self));
}

static inline int64_t
avg_int(Avg* self)
{
	return self->sum_int / self->count;
}

static inline double
avg_double(Avg* self)
{
	return self->sum_double / self->count;
}

static inline uint64_t
avg_decimal(Avg* self)
{
	return decimal_div(self->sum_decimal, self->count);
}
