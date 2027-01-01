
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
#include <amelie_server>
#include <amelie_heap>
#include <amelie_storage>
#include <amelie_repl>
#include <amelie_value.h>
#include <amelie_set.h>
#include "base/overflow_fp.h"

hot static inline void
agg_compute(Agg* self, Value* src, Value* data)
{
	switch (self->type) {
	case AGG_INT_COUNT:
	{
		if (likely(src->type == TYPE_INT))
			src->integer++;
		else
			value_set_int(src, 1);
		break;
	}
	case AGG_INT_MIN:
	{
		int64_t value = data->integer;
		if (likely(src->type == TYPE_INT))
		{
			if (value < src->integer)
				src->integer = value;
		} else {
			value_set_int(src, value);
		}
		break;
	}
	case AGG_INT_MAX:
	{
		int64_t value = data->integer;
		if (likely(src->type == TYPE_INT))
		{
			if (value > src->integer)
				src->integer = value;
		} else {
			value_set_int(src, value);
		}
		break;
	}
	case AGG_INT_SUM:
	{
		int64_t value = data->integer;
		if (likely(src->type == TYPE_INT))
		{
			if (unlikely(int64_add_overflow(&src->integer, src->integer, value)))
				error("sum(): int overflow");
		} else
		{
			value_set_int(src, value);
		}
		break;
	}
	case AGG_INT_AVG:
	{
		int64_t value = data->integer;
		if (unlikely(src->type == TYPE_NULL))
		{
			src->type = TYPE_AVG;
			avg_init(&src->avg);
		}
		if (unlikely(int64_add_overflow(&src->avg.sum_int, src->avg.sum_int, value)))
			error("avg(): int overflow");
		src->avg.count++;
		break;
	}
	case AGG_DOUBLE_MIN:
	{
		double value = data->dbl;
		if (likely(src->type == TYPE_DOUBLE))
		{
			if (value < src->dbl)
				src->dbl = value;
		} else {
			value_set_double(src, value);
		}
		break;
	}
	case AGG_DOUBLE_MAX:
	{
		double value = data->dbl;
		if (likely(src->type == TYPE_DOUBLE))
		{
			if (value > src->dbl)
				src->dbl = value;
		} else {
			value_set_double(src, value);
		}
		break;
	}
	case AGG_DOUBLE_SUM:
	{
		double value = data->dbl;
		if (likely(src->type == TYPE_DOUBLE))
		{
			if (unlikely(double_add_overflow(&src->dbl, src->dbl, value)))
				error("sum(): double overflow");
		} else {
			value_set_double(src, value);
		}
		break;
	}
	case AGG_DOUBLE_AVG:
	{
		double value = data->dbl;
		if (unlikely(src->type == TYPE_NULL))
		{
			src->type = TYPE_AVG;
			avg_init(&src->avg);
		}
		if (unlikely(double_add_overflow(&src->avg.sum_double, src->avg.sum_double, value)))
			error("avg(): double overflow");
		src->avg.count++;
		break;
	}
	case AGG_DECIMAL_MIN:
	{
		auto value = data->decimal;
		if (likely(src->type == TYPE_DECIMAL))
		{
			if (decimal_compare(value, src->decimal) < 0)
				src->decimal = value;
		} else {
			value_set_decimal(src, value);
		}
		break;
	}
	case AGG_DECIMAL_MAX:
	{
		auto value = data->decimal;
		if (likely(src->type == TYPE_DECIMAL))
		{
			if (decimal_compare(value, src->decimal) > 0)
				src->decimal = value;
		} else {
			value_set_decimal(src, value);
		}
		break;
	}
	case AGG_DECIMAL_SUM:
	{
		auto value = data->decimal;
		if (likely(src->type == TYPE_DECIMAL))
			src->decimal = decimal_add(src->decimal, value);
		else
			value_set_decimal(src, value);
		break;
	}
	case AGG_DECIMAL_AVG:
	{
		auto value = data->decimal;
		if (unlikely(src->type == TYPE_NULL))
		{
			src->type = TYPE_AVG;
			avg_init(&src->avg);
		}
		src->avg.sum_decimal = decimal_add(src->avg.sum_decimal, value);
		src->avg.count++;
		break;
	}
	case AGG_LAMBDA:
	{
		value_move(src, data);
		break;
	}
	default:
		abort();
	}
}

hot void
agg_write(Agg* aggs, Value* values, Set* set, int set_row_pos)
{
	// process aggregates values from stack
	auto row = set_row(set, set_row_pos);
	for (int col = 0; col < set->store.columns; col++)
	{
		if (values[col].type == TYPE_NULL)
			continue;

		// track and exclude existing distinct aggregates keys
		if (aggs[col].distinct)
		{
			// [group_by, agg_expr, agg_order] = row_pos

			// group_by
			auto   keys_count = set->store.keys;
			Value* keys[keys_count + 2];
			for (int i = 0; i < keys_count; i++)
				keys[i] = set_key(set, set_row_pos, i);

			// agg_expr
			keys[keys_count] = &values[col];

			// agg_order
			Value order;
			value_init(&order);
			value_set_int(&order, col);
			keys[keys_count + 1] = &order;

			// create or get the distinct record
			bool exists;
			auto ref = set_upsert_ptr(set->distinct_aggs, keys, 0, &exists);
			if (exists)
				continue;

			// save set_row_pos
			value_set_int(set_column(set->distinct_aggs, ref, 0), set_row_pos);
		}

		// compute aggregate
		agg_compute(&aggs[col], &row[col], &values[col]);
	}
}

hot static inline void
agg_merge(Agg* self, Value* a, Value* b)
{
	// merge b into a
	if (b->type == TYPE_NULL)
		return;
	if (a->type == TYPE_NULL)
	{
		value_move(a, b);
		return;
	}
	switch (self->type) {
	case AGG_INT_COUNT:
		a->integer += b->integer;
		break;
	case AGG_INT_MIN:
		if (b->integer < a->integer)
			a->integer = b->integer;
		break;
	case AGG_INT_MAX:
		if (b->integer > a->integer)
			a->integer = b->integer;
		break;
	case AGG_INT_SUM:
		if (unlikely(int64_add_overflow(&a->integer, a->integer, b->integer)))
			error("sum(): int overflow");
		break;
	case AGG_INT_AVG:
		if (unlikely(int64_add_overflow(&a->avg.sum_int, a->avg.sum_int, b->avg.sum_int)))
			error("avg(): int overflow");
		a->avg.count += b->avg.count;
		break;
	case AGG_DOUBLE_MIN:
		if (b->dbl < a->dbl)
			a->dbl = b->dbl;
		break;
	case AGG_DOUBLE_MAX:
		if (b->dbl > a->dbl)
			a->dbl = b->dbl;
		break;
	case AGG_DOUBLE_SUM:
		if (unlikely(double_add_overflow(&a->dbl, a->dbl, b->dbl)))
			error("sum(): double overflow");
		break;
	case AGG_DOUBLE_AVG:
		if (unlikely(double_add_overflow(&a->avg.sum_double, a->avg.sum_double, b->avg.sum_double)))
			error("avg(): double overflow");
		a->avg.count += b->avg.count;
		break;
	case AGG_DECIMAL_MIN:
		if (decimal_compare(b->decimal, a->decimal) < 0)
			a->decimal = b->decimal;
		break;
	case AGG_DECIMAL_MAX:
		if (decimal_compare(b->decimal, a->decimal) > 0)
			a->decimal = b->decimal;
		break;
	case AGG_DECIMAL_SUM:
		a->decimal = decimal_add(a->decimal, b->decimal);
		break;
	case AGG_DECIMAL_AVG:
		a->avg.sum_decimal = decimal_add(a->avg.sum_decimal, b->avg.sum_decimal);
		a->avg.count += b->avg.count;
		break;
	default:
		abort();
	}
	value_set_null(b);
}

hot static inline void
agg_merge_set(Agg* aggs, Set* set, Set* with)
{
	// merge aggregates states
	//
	// [group_by] = agg0, agg1, ...
	//
	for (auto pos = 0; pos < with->hash.hash_size; pos++)
	{
		auto at = &with->hash.hash[pos];
		if (at->row == UINT32_MAX)
			continue;

		// get or create aggregate in the set
		auto at_row     = set_row(with, at->row);
		auto at_row_key = set_key(with, at->row, 0);
		auto row_ref    = set_upsert(set, at_row_key, at->hash, NULL);
		auto row        = set_row(set, row_ref);

		// merge states
		for (int col = 0; col < set->store.columns; col++)
		{
			if (aggs[col].distinct)
				continue;
			agg_merge(&aggs[col], &row[col], &at_row[col]);
		}

		// free with row
		for (auto i = 0; i < with->store.columns_row; i++)
			value_free(at_row + i);
	}
}

hot static inline void
agg_merge_set_distinct(Agg* aggs, Set* set, Set* with)
{
	auto distinct_set  = set->distinct_aggs;
	auto distinct_with = with->distinct_aggs;

	// merge distinct_set records
	//
	// [group_by, agg_expr, agg_order] = row_pos
	//
	for (auto pos = 0; pos < distinct_with->hash.hash_size; pos++)
	{
		auto at = &distinct_with->hash.hash[pos];
		if (at->row == UINT32_MAX)
			continue;

		// get or create distinct_aggs record in the set
		bool exists;
		auto at_row = set_row(distinct_with, at->row);
		auto at_key = set_key(distinct_with, at->row, 0);
		auto ref    = set_upsert(distinct_set, at_key, at->hash, &exists);
		if (! exists)
		{
			// for a new distinct record, match and save the
			// original row_pos
			//
			// [group_by] = agg0, ...
			//
			auto row_pos = set_upsert(set, at_key, 0, &exists);
			assert(exists);

			// set the row_pos
			value_set_int(set_column(distinct_set, ref, 0), row_pos);

			// compute aggregate
			auto agg_order = &at_key[distinct_with->store.keys - 1];
			auto agg_expr  = &at_key[distinct_with->store.keys - 2];
			auto state     = set_column(set, row_pos, agg_order->integer);
			agg_compute(&aggs[agg_order->integer], state, agg_expr);
		}

		// free with row
		for (auto i = 0; i < distinct_with->store.columns_row; i++)
			value_free(at_row + i);
	}
}

hot void
agg_merge_sets(Agg* aggs, Value** values, int count)
{
	if (! count)
		return;

	// merge all sets into the first one
	auto set = (Set*)values[0]->store;
	if (count > 1)
	{
		for (auto order = 1; order < count; order++)
		{
			auto with = (Set*)values[order]->store;
			if (with->count > 0)
			{
				agg_merge_set(aggs, set, with);
				if (set->distinct_aggs)
					agg_merge_set_distinct(aggs, set, with);
			}
			set_free(with, false);
			value_init(values[order]);
		}
	}

	// free distinct set
	if (set->distinct_aggs)
	{
		store_free(&set->distinct_aggs->store);
		set->distinct_aggs = NULL;
	}

	// free set hash
	set_hash_free(&set->hash);
}
