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

always_inline hot static inline bool
value_is_true(Value* a)
{
	switch (a->type) {
	case TYPE_NULL:
		return false;
	case TYPE_INT:
	case TYPE_BOOL:
	case TYPE_DATE:
	case TYPE_TIMESTAMP:
		return a->integer > 0;
	case TYPE_DOUBLE:
		return a->dbl > 0.0;
	case TYPE_DECIMAL:
		return decimal_value(a->decimal) > 0;
	case TYPE_INTERVAL:
		return !interval_empty(&a->interval);
	case TYPE_UUID:
		return !uuid_empty(&a->uuid);
	case TYPE_STRING:
		return !str_empty(&a->string);
	case TYPE_JSON:
		break;
	case TYPE_VECTOR:
		return a->vector_dim > 0;
	// TYPE_AVG
	// TYPE_REF
	// TYPE_STORE
	// TYPE_CURSOR
	// TYPE_CURSOR_STORE
	// TYPE_CURSOR_JSON
	default:
		break;
	}
	return true;
}

always_inline hot static inline int
value_compare(Value* a, Value* b)
{
	switch (a->type) {
	case TYPE_NULL:
	{
		if (b->type == TYPE_NULL)
			return 0;
		break;
	}
	case TYPE_INT:
	case TYPE_BOOL:
	case TYPE_DATE:
	case TYPE_TIMESTAMP:
	{
		if (b->type == TYPE_INT  ||
		    b->type == TYPE_BOOL ||
		    b->type == TYPE_DATE ||
		    b->type == TYPE_TIMESTAMP)
			return compare_int64(a->integer, b->integer);
		if (b->type == TYPE_DECIMAL)
			return decimal_compareie(a->integer, b->decimal);
		if (b->type == TYPE_DOUBLE)
			return compare_int64(a->integer, (int64_t)b->dbl);
		break;
	}
	case TYPE_DOUBLE:
	{
		if (b->type == TYPE_DOUBLE)
			return compare_double(a->dbl, b->dbl);
		if (b->type == TYPE_INT  ||
		    b->type == TYPE_BOOL ||
		    b->type == TYPE_DATE ||
		    b->type == TYPE_TIMESTAMP)
			return compare_double(a->dbl, (double)b->integer);
		if (b->type == TYPE_DECIMAL)
			return compare_double(a->dbl, decimal_get_double(b->decimal));
		break;
	}
	case TYPE_DECIMAL:
	{
		if (b->type == TYPE_DECIMAL)
			return decimal_compare(a->decimal, b->decimal);
		if (b->type == TYPE_INT  ||
		    b->type == TYPE_BOOL ||
		    b->type == TYPE_DATE ||
		    b->type == TYPE_TIMESTAMP)
			return decimal_compareei(a->decimal, b->integer);
		if (b->type == TYPE_DOUBLE)
			return compare_double(decimal_get_double(a->decimal), b->dbl);
		break;
	}
	case TYPE_INTERVAL:
		if (b->type == TYPE_INTERVAL)
			return interval_compare(&a->interval, &b->interval);
		break;
	case TYPE_UUID:
	{
		if (b->type == TYPE_UUID)
			return uuid_compare(&a->uuid, &b->uuid);
		break;
	}
	case TYPE_STRING:
	{
		if (b->type == TYPE_STRING)
			return str_compare_fn(&a->string, &b->string);
		break;
	}
	case TYPE_JSON:
	{
		if (b->type == TYPE_JSON)
			return data_compare(a->json, b->json);
		break;
	}
	case TYPE_VECTOR:
	{
		if (b->type == TYPE_VECTOR)
			return vector_compare(a->vector_dim, b->vector_dim, a->vector, b->vector);
		break;
	}
	// TYPE_AVG
	// TYPE_REF
	// TYPE_STORE
	// TYPE_CURSOR
	// TYPE_CURSOR_STORE
	// TYPE_CURSOR_JSON
	default:
		// error("unsupported operation");
		break;
	}

	return (a->type > b->type) ? 1 : -1;
}

hot static inline int
store_compare(Store* self, Value* row_a, Value* row_b)
{
	for (int i = 0; i < self->keys; i++)
	{
		auto key_a = row_a + self->columns + i;
		auto key_b = row_b + self->columns + i;
		int rc = value_compare(key_a, key_b);
		if (rc != 0)
			return self->keys_order[i] ? rc : -rc;
	}
	return 0;
}

hot static inline bool
store_compare_keys(Store* self, Value* key_a, Value* key_b)
{
	for (int i = 0; i < self->keys; i++)
	{
		int rc = value_compare(&key_a[i], &key_b[i]);
		if (rc != 0)
			return false;
	}
	return true;
}

hot static inline bool
store_compare_keys_ptr(Store* self, Value* key_a, Value** key_b)
{
	for (int i = 0; i < self->keys; i++)
	{
		int rc = value_compare(&key_a[i], key_b[i]);
		if (rc != 0)
			return false;
	}
	return true;
}
