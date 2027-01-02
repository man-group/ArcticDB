Arctic API
==========

The primary API used to access and manage ArcticDB libraries. Use this to get a handle to a
``Library`` instance, which can then be used for subsequent operations as documented in the
Library API section.

| Class                                      | Description |
| ------------------------------------------ | ----------- |
| [Arctic](#arcticdb.Arctic)                 | Top-level library management class. |
| [LibraryOptions](#arcticdb.LibraryOptions) | Configuration options that can be applied when libraries are created. |
| [EnterpriseLibraryOptions](#arcticdb.EnterpriseLibraryOptions) | Configuration options that can be applied when libraries are created when you are using ArcticDB enterprise features. |
| [Lz4Compression](#arcticdb.Lz4Compression) | Compress a library's segments with LZ4, the default. |
| [ZstdCompression](#arcticdb.ZstdCompression) | Compress a library's segments with ZSTD at a chosen level. |

::: arcticdb.Arctic

::: arcticdb.LibraryOptions

::: arcticdb.EnterpriseLibraryOptions

::: arcticdb.Lz4Compression

::: arcticdb.ZstdCompression
