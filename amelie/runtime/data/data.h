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

enum
{
	DATA_NULL      = 0,

	DATA_TRUE      = 1,
	DATA_FALSE     = 2,
	DATA_REAL32    = 3,
	DATA_REAL64    = 4,
	DATA_DECIMAL   = 5,

	DATA_INTV0     = 6,  // reserved values from 0 .. 31
	DATA_INTV31    = 38,
	DATA_INT8      = 39,
	DATA_INT16     = 40,
	DATA_INT32     = 41,
	DATA_INT64     = 42,

	DATA_STRV0     = 43, // reserved values from 0 .. 31
	DATA_STRV31    = 75,
	DATA_STR8      = 76,
	DATA_STR16     = 77,
	DATA_STR32     = 78,

	DATA_OBJ       = 79,
	DATA_OBJ_END   = 80,
	DATA_ARRAY     = 81,
	DATA_ARRAY_END = 82
};

static inline char*
data_typeof(int type)
{
	switch (type) {
	case DATA_TRUE:
	case DATA_FALSE:
		return "bool";
	case DATA_NULL:
		return "null";
	case DATA_REAL32:
	case DATA_REAL64:
		return "real";
	case DATA_DECIMAL:
		return "decimal";
	case DATA_INTV0 ... DATA_INT64:
		return "int";
	case DATA_STRV0 ... DATA_STR32:
		return "string";
	case DATA_OBJ ... DATA_OBJ_END:
		return "object";
	case DATA_ARRAY ... DATA_ARRAY_END:
		return "array";
	}
	return "<unknown>";
}

always_inline hot static inline void
data_error(uint8_t* data, int type)
{
	error("expected data type '{s}', but got '{s}'",
	      data_typeof(type),
	      data_typeof(*data));
}

always_inline hot static inline void
data_error_read(void)
{
	error_as(ERROR, "json data read error");
}

always_inline hot static inline int
data_size_type(void)
{
	return sizeof(uint8_t);
}

always_inline hot static inline int
data_size8(void)
{
	return data_size_type() + sizeof(uint8_t);
}

always_inline hot static inline int
data_size16(void)
{
	return data_size_type() + sizeof(uint16_t);
}

always_inline hot static inline int
data_size32(void)
{
	return data_size_type() + sizeof(uint32_t);
}

always_inline hot static inline int
data_size64(void)
{
	return data_size_type() + sizeof(uint64_t);
}

always_inline hot static inline int
data_size_of(uint64_t value)
{
	if (value <= 31)
		return data_size_type();
	if (value <= INT8_MAX)
		return data_size8();
	if (value <= INT16_MAX)
		return data_size16();
	if (value <= INT32_MAX)
		return data_size32();
	return data_size64();
}

always_inline hot static inline int
data_size_int(uint64_t value)
{
	return data_size_of(value);
}

always_inline hot static inline int
data_size_str(int value)
{
	return data_size_of(value) + value;
}

always_inline hot static inline int
data_size_str32(void)
{
	return data_size32();
}

always_inline hot static inline int
data_size_bool(void)
{
	return data_size_type();
}

always_inline hot static inline bool
pack_size_is_float(double value)
{
	auto fp = (float)value;
	return ((double)fp == value) &&
	       !(value == 0.0 && (signbit(value) != signbit(fp)));
}

always_inline hot static inline int
data_size_real(double value)
{
	if (pack_size_is_float(value))
		return data_size_type() + sizeof(float);
	return data_size_type() + sizeof(double);
}

always_inline hot static inline int
data_size_decimal(void)
{
	return data_size_type() + sizeof(uint64_t);
}

always_inline hot static inline int
data_size_obj(void)
{
	return data_size_type();
}

always_inline hot static inline int
data_size_obj_end(void)
{
	return data_size_type();
}

always_inline hot static inline int
data_size_array(void)
{
	return data_size_type();
}

always_inline hot static inline int
data_size_array_end(void)
{
	return data_size_type();
}

always_inline hot static inline int
data_size_null(void)
{
	return data_size_type();
}

always_inline hot static inline bool
data_is_int(uint8_t* data)
{
	return *data >= DATA_INTV0 && *data <= DATA_INT64;
}

always_inline hot static inline bool
data_is_str(uint8_t* data)
{
	return *data >= DATA_STRV0 && *data <= DATA_STR32;
}

always_inline hot static inline bool
data_is_bool(uint8_t* data)
{
	return *data == DATA_TRUE || *data == DATA_FALSE;
}

always_inline hot static inline bool
data_is_real(uint8_t* data)
{
	return *data == DATA_REAL32 || *data == DATA_REAL64;
}

always_inline hot static inline bool
data_is_decimal(uint8_t* data)
{
	return *data == DATA_DECIMAL;
}

always_inline hot static inline bool
data_is_obj(uint8_t* data)
{
	return *data == DATA_OBJ;
}

always_inline hot static inline bool
data_is_obj_end(uint8_t* data)
{
	return *data == DATA_OBJ_END;
}

always_inline hot static inline bool
data_is_array(uint8_t* data)
{
	return *data == DATA_ARRAY;
}

always_inline hot static inline bool
data_is_array_end(uint8_t* data)
{
	return *data == DATA_ARRAY_END;
}

always_inline hot static inline bool
data_is_null(uint8_t* data)
{
	return *data == DATA_NULL;
}
