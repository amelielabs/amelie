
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

#include <amelie_runtime>
#include <amelie_heap>
#include <amelie_transaction.h>
#include <amelie_part.h>

static inline void
rollback(LogOp* op)
{
	auto index = (Index*)op->iface_arg;
	if (op->row_prev)
		index_replace(index, op->row_prev, NULL);
	else
		index_delete(index, op->row, NULL);
}

hot static void
primary_if_commit(Log* self, LogOp* op)
{
	unused(self);
	auto part = op->part;

	// mark row as commited
	op->row->commited = true;
	if (op->row_prev)
		row_free(part->heap, &part->flats, op->row_prev);
}

static void
primary_if_abort(Log* self, LogOp* op)
{
	unused(self);
	auto part = op->part;
	if (op->iface_arg)
		rollback(op);

	if (! op->row->deleted)
		row_free(part->heap, &part->flats, op->row);

	if (op->row_prev)
	{
		// delete/update
		op->row_prev->deleted = false;

		// unfilter vector columns
		row_filter(&part->flats, op->row_prev, false);
	}
}

hot static void
secondary_if_commit(Log* self, LogOp* op)
{
	unused(self);
	unused(op);
	// do nothing
}

static void
secondary_if_abort(Log* self, LogOp* op)
{
	unused(self);
	rollback(op);
}

static LogIf primary_if =
{
	.commit = primary_if_commit,
	.abort  = primary_if_abort
};

static LogIf secondary_if =
{
	.commit = secondary_if_commit,
	.abort  = secondary_if_abort
};

hot void
part_insert(Part* self, Tr* tr, Row* row)
{
	// add log record
	auto primary = part_primary(self);
	auto op = log_dml(&tr->log, &primary_if, primary, self, row);

	// ensure write limit
	if (tr->write)
		usage_add(tr->write, 1);

	if (! primary)
		return;

	// update primary index
	op->row_prev = index_replace(primary, row, NULL);
	if (op->row_prev)
		error("index '{str}': unique key constraint violation",
		      &primary->config->name);

	// update secondary indexes
	for (auto index = primary->next; index; index = index->next)
	{
		// add log record (not persisted)
		op = log_dml(&tr->log, &secondary_if, index, self, row);
		op->row_prev = index_replace(index, row, NULL);
		if (op->row_prev)
			error("index '{str}': unique key constraint violation",
				  &index->config->name);
	}
}

hot bool
part_upsert(Part* self, Tr* tr, Iterator* it, Row* row)
{
	// ensure primary key is defined
	auto primary = part_primary(self);
	assert(primary);

	// get if exists (iterator is openned in both cases)
	if (index_upsert(primary, row, it))
	{
		assert(iterator_at(it));
		row_free(self->heap, &self->flats, row);
		return true;
	}

	// insert

	// add log record
	auto op = log_dml(&tr->log, &primary_if, primary, self, row);

	// ensure write limit
	if (tr->write)
		usage_add(tr->write, 1);

	// update secondary indexes
	for (auto index = primary->next; index; index = index->next)
	{
		// add log record (not persisted)
		op = log_dml(&tr->log, &secondary_if, index, self, row);
		op->row_prev = index_replace(index, row, NULL);
		if (op->row_prev)
			error("index '{str}': unique key constraint violation",
			      &index->config->name);
	}

	return false;
}

hot void
part_update(Part* self, Tr* tr, Iterator* it, Row* row)
{
	// add log record
	auto primary = part_primary(self);
	auto op = log_dml(&tr->log, &primary_if, primary, self, row);

	// ensure write limit
	if (tr->write)
		usage_add(tr->write, 1);

	op->row_prev = iterator_at(it);
	op->row_prev->deleted = true;

	// filter vector columns
	row_filter(&self->flats, op->row_prev, true);

	if (! primary)
		return;

	// update primary index
	index_replace(primary, row, it);

	// update secondary indexes
	for (auto index = primary->next; index; index = index->next)
	{
		// add log record (not persisted)
		op = log_dml(&tr->log, &secondary_if, index, self, row);
		op->row_prev = index_replace(index, row, NULL);
	}
}

hot void
part_delete(Part* self, Tr* tr, Iterator* it)
{
	// add log record
	auto primary = part_primary(self);
	auto row = iterator_at(it);
	auto op = log_dml(&tr->log, &primary_if, primary, self, row);

	// ensure write limit
	if (tr->write)
		usage_add(tr->write, 1);

	row->deleted = true;
	op->row_prev = row;

	// filter vector columns
	row_filter(&self->flats, op->row_prev, true);

	if (! primary)
		return;

	// update primary index
	index_delete(primary, NULL, it);

	// secondary indexes
	for (auto index = primary->next; index; index = index->next)
	{
		// add log record (not persisted)
		op = log_dml(&tr->log, &secondary_if, index, self, row);
		op->row_prev = index_delete(index, row, NULL);
	}
}
