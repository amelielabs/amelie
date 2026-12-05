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

typedef struct WalContext WalContext;

enum
{
	WAL_SYNC       = 1ul << 0,
	WAL_SYNC_CLOSE = 1ul << 1,
	WAL_CHECKPOINT = 1ul << 2
};

struct WalContext
{
	bool          recover;
	struct iovec* iov;
	int           iov_count;
	uint64_t      lsn;
	uint32_t      flags;
};

void wal_write(Wal*, WalContext*);
