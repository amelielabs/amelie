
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
#include <amelie_type.h>
#include <amelie_page.h>

uint64_t
page_save(Page* self, File* file, uint64_t file_id, uint32_t file_offset)
{
	if (! self->dirty)
	{
		// reference

		// write page header only as a reference to the page from other file
		PageHeader header;
		header.page = *self;
		header.page.data = 0;
		header.page.reference = true;
		header.crc_data = 0;
		header.crc = runtime()->crc(0, &header.crc_data, sizeof(PageHeader) - sizeof(uint32_t));

		file_pwrite(file, &header, sizeof(PageHeader), file_offset);
		file_offset += sizeof(PageHeader);
		return file_offset;
	}

	// prepare encoder
	Encoder ec;
	encoder_init(&ec);
	defer(encoder_free, &ec);
	encoder_open(&ec, &config()->storage_compression);

	// compress data
	auto page_data = (uint8_t*)self->data;
	auto page_size = self->position;
	encoder_add(&ec, page_data, page_size);
	encoder_encode(&ec);
	auto iov = encoder_iov(&ec);

	// update page
	self->dirty           = false;
	self->file            = file_id;
	self->file_offset     = file_offset;
	self->compression     = encoder_compression(&ec);
	self->size_compressed = iov->iov_len;

	// prepare header
	PageHeader header;
	header.page = *self;
	header.page.data = 0;
	if (config()->storage_crc)
		header.crc_data = encoder_iov_crc(&ec);
	else
		header.crc_data = 0;
	header.crc  = runtime()->crc(0, &header.crc_data, sizeof(PageHeader) - sizeof(uint32_t));

	// write header
	file_pwrite(file, &header, sizeof(PageHeader), file_offset);
	file_offset += sizeof(PageHeader);

	// write data
	page_data = iov->iov_base;
	page_size = iov->iov_len;
	file_pwrite(file, page_data, page_size, file_offset);
	file_offset += page_size;
	return file_offset;
}

uint64_t
page_read_header(PageHeader* self, File* file, uint64_t offset)
{
	// read header
	file_pread(file, self, sizeof(PageHeader), offset);
	offset += sizeof(PageHeader);

	// validate header crc
	uint32_t crc = runtime()->crc(0, &self->crc_data, sizeof(*self) - sizeof(uint32_t));
	if (crc != self->crc)
		error("storage: file '{str}' header crc mismatch", &file->path);

	return offset;
}

uint64_t
page_read(PageHeader* self, Page* page, File* file, uint64_t offset)
{
	// note: page header must be loaded first
	assert(! self->page.reference);

	// copy header
	memcpy(page, &self->page, sizeof(Page));

	// allocate page
	page_allocate(page, page->size);

	// prepare encoder
	Encoder ec;
	encoder_init(&ec);
	defer(encoder_free, &ec);
	encoder_open(&ec, &config()->storage_compression);
	encoder_set_compression(&ec, page->compression);

	// decode page or read page as is
	if (encoder_active(&ec))
	{
		// read into buffer
		auto buf = buf_create();
		defer_buf(buf);
		file_pread_buf(file, buf, page->size_compressed, offset);
		offset += page->size_compressed;

		// validate crc
		if (config()->storage_crc)
		{
			auto crc = runtime()->crc(0, buf->start, buf_size(buf));
			if (crc != self->crc_data)
				error("storage: file '{str}' data crc mismatch", &file->path);
		}

		encoder_decode(&ec, (uint8_t*)page->data, page->position,
		               buf->start,
		               buf_size(buf));
	} else
	{
		// read into page
		assert(page->data != 0);
		auto page_data = (uint8_t*)page->data;
		auto page_size = page->position;
		file_pread(file, page_data, page_size, offset);
		offset += page_size;

		// validate crc
		if (config()->storage_crc)
		{
			auto crc = runtime()->crc(0, page_data, page_size);
			if (crc != self->crc_data)
				error("storage: file '{str}' data crc mismatch",
				      &file->path);
		}
	}

	return offset;
}
