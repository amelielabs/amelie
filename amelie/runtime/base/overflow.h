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

always_inline static inline bool
int32_add_overflow(int32_t* result, int32_t a, int32_t b)
{
	auto result_ptr = result;
	return __builtin_sadd_overflow(a, b, result_ptr);
}

always_inline static inline bool
uint32_add_overflow(uint32_t* result, uint32_t a, uint32_t b)
{
	auto result_ptr = result;
	return __builtin_uadd_overflow(a, b, result_ptr);
}

always_inline static inline bool
int32_sub_overflow(int32_t* result, int32_t a, int32_t b)
{
	auto result_ptr = result;
	return __builtin_ssub_overflow(a, b, result_ptr);
}

always_inline static inline bool
int32_mul_overflow(int32_t* result, int32_t a, int32_t b)
{
	auto result_ptr = result;
	return __builtin_smul_overflow(a, b, result_ptr);
}

always_inline static inline bool
uint32_mul_overflow(uint32_t* result, uint32_t a, uint32_t b)
{
	auto result_ptr = result;
	return __builtin_umul_overflow(a, b, result_ptr);
}

always_inline static inline bool
int32_mul_add_overflow(int32_t* result, int32_t a, int32_t mul, int32_t add)
{
	if (unlikely(int32_mul_overflow(result, a, mul)))
		return true;
	return int32_add_overflow(result, *result, add);
}

always_inline static inline bool
uint32_mul_add_overflow(uint32_t* result, uint32_t a, uint32_t mul, uint32_t add)
{
	if (unlikely(uint32_mul_overflow(result, a, mul)))
		return true;
	return uint32_add_overflow(result, *result, add);
}

always_inline static inline bool
int64_add_overflow(int64_t* result, int64_t a, int64_t b)
{
	auto result_ptr = (long long*)result;
	return __builtin_saddll_overflow(a, b, result_ptr);
}

always_inline static inline bool
int64_sub_overflow(int64_t* result, int64_t a, int64_t b)
{
	auto result_ptr = (long long*)result;
	return __builtin_ssubll_overflow(a, b, result_ptr);
}

always_inline static inline bool
int64_mul_overflow(int64_t* result, int64_t a, int64_t b)
{
	auto result_ptr = (long long*)result;
	return __builtin_smulll_overflow(a, b, result_ptr);
}

always_inline static inline bool
int64_mul_add_overflow(int64_t* result, int64_t a, int64_t mul, int64_t add)
{
	if (unlikely(int64_mul_overflow(result, a, mul)))
		return true;
	return int64_add_overflow(result, *result, add);
}

always_inline static inline bool
int64_mul_sub_overflow(int64_t* result, int64_t a, int64_t mul, int64_t add)
{
	if (unlikely(int64_mul_overflow(result, a, mul)))
		return true;
	return int64_sub_overflow(result, *result, add);
}

always_inline static inline bool
int64_div_overflow(int64_t* result, int64_t a, int64_t b)
{
	if (b == 0 || (a == INT64_MIN && b == -1))
		return true;
	*result = a / b;
	return false;
}

always_inline static inline bool
int64_mod_overflow(int64_t* result, int64_t a, int64_t b)
{
	if (b == 0 || (a == INT64_MIN && b == -1))
		return true;
	*result = a % b;
	return false;
}

always_inline static inline bool
uint64_add_overflow(uint64_t* result, uint64_t a, uint64_t b)
{
	auto result_ptr = (unsigned long long*)result;
	return __builtin_uaddll_overflow(a, b, result_ptr);
}

always_inline static inline bool
uint64_mul_overflow(uint64_t* result, uint64_t a, uint64_t b)
{
	auto result_ptr = (unsigned long long*)result;
	return __builtin_umulll_overflow(a, b, result_ptr);
}

always_inline static inline bool
uint64_mul_add_overflow(uint64_t* result, uint64_t a, uint64_t mul, uint64_t add)
{
	if (unlikely(uint64_mul_overflow(result, a, mul)))
		return true;
	return uint64_add_overflow(result, *result, add);
}
