use zarrs::{
    array::{
        Array, ArrayBytes, ArrayShardedExt, ArrayShardedReadableExt, ArrayShardedReadableExtCache,
        ArraySubset, CodecOptions, chunk_shape_to_array_shape,
    },
    storage::ReadableStorageTraits,
};

use crate::{LAST_ERROR, ZarrsResult};

use super::{ZarrsArray, ZarrsArrayEnum, array_fn};

#[doc(hidden)]
pub struct ZarrsShardIndexCache_T(pub ArrayShardedReadableExtCache);

impl std::ops::Deref for ZarrsShardIndexCache_T {
    type Target = ArrayShardedReadableExtCache;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

/// An opaque handle to a zarrs [`ArrayShardedReadableExtCache`].
pub type ZarrsShardIndexCache = *mut ZarrsShardIndexCache_T;

/// Get the shape of the inner chunk grid of a sharded array.
///
/// If the array is not sharded, the contents of `pSubChunkGridShape` will equal the standard chunk grid shape.
///
/// # Errors
/// - Returns `ZarrsResult::ZARRS_ERROR_NULL_PTR` if `array` is a null pointer.
/// - Returns `ZarrsResult::ZARRS_ERROR_INCOMPATIBLE_DIMENSIONALITY` if `dimensionality` does not match the array dimensionality.
///
/// # Safety
/// `array` must be a valid `ZarrsArray` handle.
/// `dimensionality` must match the dimensionality of the array and the length of the array pointed to by `pSubChunkGridShape`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zarrsArrayGetSubChunkGridShape(
    array: ZarrsArray,
    dimensionality: usize,
    pSubChunkGridShape: *mut u64,
) -> ZarrsResult {
    // Validation
    if array.is_null() {
        return ZarrsResult::ZARRS_ERROR_NULL_PTR;
    }
    // SAFETY: array is not null, and the caller guarantees it is a valid ZarrsArray handle.
    let array = unsafe { &**array };

    // Get the subchunk grid shape
    let subchunk_grid_shape = array_fn!(array, subchunk_grid_shape);
    if subchunk_grid_shape.len() != dimensionality {
        return ZarrsResult::ZARRS_ERROR_INCOMPATIBLE_DIMENSIONALITY;
    }
    // SAFETY: pSubChunkGridShape points to an array of length dimensionality per the function's safety contract.
    let pSubChunkShape =
        unsafe { std::slice::from_raw_parts_mut(pSubChunkGridShape, dimensionality) };
    pSubChunkShape.copy_from_slice(&subchunk_grid_shape);
    ZarrsResult::ZARRS_SUCCESS
}

/// Get the decoded inner chunk shape in array dimension order.
///
/// This is the shape read by `zarrsArrayRetrieveSubChunk()`. It accounts for
/// codecs such as transpose that precede sharding.
///
/// `pIsSharded` is set to true if the array is sharded, otherwise false.
/// If the array is not sharded, the contents of `pSubChunkShape` will be undefined.
///
/// # Safety
/// `array` must be a valid `ZarrsArray` handle.
/// `dimensionality` must match the dimensionality of the array and the length of the array pointed to by `pSubChunkShape`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zarrsArrayGetSubChunkShape(
    array: ZarrsArray,
    dimensionality: usize,
    pIsSharded: *mut bool,
    pSubChunkShape: *mut u64,
) -> ZarrsResult {
    // Validation
    if array.is_null() {
        return ZarrsResult::ZARRS_ERROR_NULL_PTR;
    }
    // SAFETY: array is not null, and the caller guarantees it is a valid ZarrsArray handle.
    let array = unsafe { &**array };

    // Get the inner chunk shape
    let subchunk_shape = array_fn!(array, effective_subchunk_shape);
    match subchunk_shape {
        Some(subchunk_shape) => {
            // SAFETY: pSubChunkShape points to an array of length dimensionality per the function's safety contract.
            let pSubChunkShape =
                unsafe { std::slice::from_raw_parts_mut(pSubChunkShape, dimensionality) };
            pSubChunkShape.copy_from_slice(&chunk_shape_to_array_shape(&subchunk_shape));
            // SAFETY: pIsSharded is a valid pointer per the function's safety contract.
            unsafe { *pIsSharded = true };
        }
        None => {
            // SAFETY: pIsSharded is a valid pointer per the function's safety contract.
            unsafe { *pIsSharded = false };
        }
    }
    ZarrsResult::ZARRS_SUCCESS
}

/// Create a handle to a new shard index cache.
///
/// # Errors
/// Returns an error if the array does not have read capability.
///
/// # Safety
/// `array` must be a valid `ZarrsArray` handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zarrsCreateShardIndexCache(
    array: ZarrsArray,
    pShardIndexCache: *mut ZarrsShardIndexCache,
) -> ZarrsResult {
    // Validation
    if array.is_null() {
        return ZarrsResult::ZARRS_ERROR_NULL_PTR;
    }
    // SAFETY: array is not null, and the caller guarantees it is a valid ZarrsArray handle.
    let array = unsafe { &**array };

    match array {
        ZarrsArrayEnum::R(array) => {
            // SAFETY: pShardIndexCache is a valid pointer per the function's safety contract.
            unsafe {
                *pShardIndexCache = Box::into_raw(Box::new(ZarrsShardIndexCache_T(
                    ArrayShardedReadableExtCache::new(array),
                )));
            }
        }
        ZarrsArrayEnum::RW(array) => {
            // SAFETY: pShardIndexCache is a valid pointer per the function's safety contract.
            unsafe {
                *pShardIndexCache = Box::into_raw(Box::new(ZarrsShardIndexCache_T(
                    ArrayShardedReadableExtCache::new(array),
                )));
            }
        }
        ZarrsArrayEnum::RWL(array) => {
            // SAFETY: pShardIndexCache is a valid pointer per the function's safety contract.
            unsafe {
                *pShardIndexCache = Box::into_raw(Box::new(ZarrsShardIndexCache_T(
                    ArrayShardedReadableExtCache::new(array),
                )));
            }
        }
        _ => {
            *LAST_ERROR.lock().unwrap() = "storage does not have read capability".to_string();
            return ZarrsResult::ZARRS_ERROR_STORAGE_CAPABILITY;
        }
    }

    ZarrsResult::ZARRS_SUCCESS
}

/// Destroy a shard index cache.
///
/// # Errors
/// Returns `ZarrsResult::ZARRS_ERROR_NULL_PTR` if `shardIndexCache` is a null pointer.
///
/// # Safety
/// If not null, `shardIndexCache` must be a valid `ZarrsShardIndexCache` handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zarrsDestroyShardIndexCache(
    shardIndexCache: ZarrsShardIndexCache,
) -> ZarrsResult {
    if shardIndexCache.is_null() {
        ZarrsResult::ZARRS_ERROR_NULL_PTR
    } else {
        // SAFETY: shardIndexCache is not null, and the caller guarantees it is a valid ZarrsShardIndexCache handle.
        drop(unsafe { Box::from_raw(shardIndexCache) });
        ZarrsResult::ZARRS_SUCCESS
    }
}

fn zarrsArrayRetrieveSubChunkImpl<T: ReadableStorageTraits + ?Sized + 'static>(
    array: &Array<T>,
    cache: &ArrayShardedReadableExtCache,
    chunk_indices: &[u64],
    chunk_bytes_length: usize,
    chunk_bytes: *mut u8,
) -> ZarrsResult {
    match array.retrieve_subchunk_opt::<ArrayBytes>(cache, chunk_indices, &CodecOptions::default())
    {
        Ok(bytes) => {
            let Ok(bytes) = bytes.into_fixed() else {
                *LAST_ERROR.lock().unwrap() =
                    "variable size data types are not supported".to_string();
                return ZarrsResult::ZARRS_ERROR_UNSUPPORTED_DATA_TYPE;
            };
            if bytes.len() != chunk_bytes_length {
                *LAST_ERROR.lock().unwrap() = format!(
                    "chunk_bytes_length {chunk_bytes_length} does not match decoded chunk size {}",
                    bytes.len()
                );
                ZarrsResult::ZARRS_ERROR_BUFFER_LENGTH
            } else {
                unsafe { std::ptr::copy(bytes.as_ptr(), chunk_bytes, chunk_bytes_length) };
                ZarrsResult::ZARRS_SUCCESS
            }
        }
        Err(err) => {
            *LAST_ERROR.lock().unwrap() = err.to_string();
            ZarrsResult::ZARRS_ERROR_ARRAY
        }
    }
}

/// Retrieve an inner chunk from a sharded array (or outer chunk for an unsharded array).
///
/// `pChunkIndices` is a pointer to an array of length `dimensionality` holding the chunk indices.
/// `pChunkBytes` must point to a buffer of exactly `chunkBytesCount` bytes.
/// For a sharded array, pass the shape from `zarrsArrayGetSubChunkShape()` to
/// `zarrsArrayGetSubsetSize()` to get this byte count. For an unsharded array,
/// use `zarrsArrayGetChunkSize()`.
///
/// # Errors
/// Returns an error if the array does not have read capability.
///
/// # Safety
/// `array` must be a valid `ZarrsArray` handle.
/// `dimensionality` must match the dimensionality of the array and the length of the array pointed to by `pChunkIndices`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zarrsArrayRetrieveSubChunk(
    array: ZarrsArray,
    cache: ZarrsShardIndexCache,
    dimensionality: usize,
    pChunkIndices: *const u64,
    chunkBytesCount: usize,
    pChunkBytes: *mut u8,
) -> ZarrsResult {
    if array.is_null() || cache.is_null() {
        return ZarrsResult::ZARRS_ERROR_NULL_PTR;
    }
    // SAFETY: array is not null, and the caller guarantees it is a valid ZarrsArray handle.
    let array = unsafe { &**array };
    // SAFETY: cache is not null, and the caller guarantees it is a valid ZarrsShardIndexCache handle.
    let cache = unsafe { &**cache };
    // SAFETY: pChunkIndices points to an array of length dimensionality per the function's safety contract.
    let chunk_indices = unsafe { std::slice::from_raw_parts(pChunkIndices, dimensionality) };

    // Get the chunk bytes
    match array {
        ZarrsArrayEnum::R(array) => zarrsArrayRetrieveSubChunkImpl(
            array,
            cache,
            chunk_indices,
            chunkBytesCount,
            pChunkBytes,
        ),
        ZarrsArrayEnum::RL(array) => zarrsArrayRetrieveSubChunkImpl(
            array,
            cache,
            chunk_indices,
            chunkBytesCount,
            pChunkBytes,
        ),
        ZarrsArrayEnum::RW(array) => zarrsArrayRetrieveSubChunkImpl(
            array,
            cache,
            chunk_indices,
            chunkBytesCount,
            pChunkBytes,
        ),
        ZarrsArrayEnum::RWL(array) => zarrsArrayRetrieveSubChunkImpl(
            array,
            cache,
            chunk_indices,
            chunkBytesCount,
            pChunkBytes,
        ),
        _ => {
            *LAST_ERROR.lock().unwrap() = "storage does not have read capability".to_string();
            ZarrsResult::ZARRS_ERROR_STORAGE_CAPABILITY
        }
    }
}

fn zarrsArrayRetrieveSubsetShardedImpl<T: ReadableStorageTraits + ?Sized + 'static>(
    array: &Array<T>,
    cache: &ArrayShardedReadableExtCache,
    array_subset: &ArraySubset,
    subset_bytes_length: usize,
    subset_bytes: *mut u8,
) -> ZarrsResult {
    match array.retrieve_array_subset_sharded_opt::<ArrayBytes>(
        cache,
        array_subset,
        &CodecOptions::default(),
    ) {
        Ok(bytes) => {
            let Ok(bytes) = bytes.into_fixed() else {
                *LAST_ERROR.lock().unwrap() =
                    "variable size data types are not supported".to_string();
                return ZarrsResult::ZARRS_ERROR_UNSUPPORTED_DATA_TYPE;
            };
            if bytes.len() != subset_bytes_length {
                *LAST_ERROR.lock().unwrap() = format!(
                    "subset_bytes_length {subset_bytes_length} does not match decoded subset size {}",
                    bytes.len()
                );
                ZarrsResult::ZARRS_ERROR_BUFFER_LENGTH
            } else {
                unsafe { std::ptr::copy(bytes.as_ptr(), subset_bytes, subset_bytes_length) };
                ZarrsResult::ZARRS_SUCCESS
            }
        }
        Err(err) => {
            *LAST_ERROR.lock().unwrap() = err.to_string();
            ZarrsResult::ZARRS_ERROR_ARRAY
        }
    }
}

// TODO: Retrieve inner chunks

/// Retrieve a subset from an array (with a shard index cache).
///
/// `pSubsetStart` and `pSubsetShape` are pointers to arrays of length `dimensionality` holding the chunk start and shape respectively.
/// `pSubsetBytes` is a pointer to an array of bytes of length `subsetBytesCount` that must match the expected size of the subset as returned by `zarrsArrayGetSubsetSize()`.
///
/// # Errors
/// Returns an error if the array does not have read capability.
///
/// # Safety
/// `array` must be a valid `ZarrsArray` handle.
/// `dimensionality` must match the dimensionality of the array and the length of the arrays pointed to by `pSubsetStart` and `pSubsetShape`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn zarrsArrayRetrieveSubsetSharded(
    array: ZarrsArray,
    cache: ZarrsShardIndexCache,
    dimensionality: usize,
    pSubsetStart: *const u64,
    pSubsetShape: *const u64,
    subsetBytesCount: usize,
    pSubsetBytes: *mut u8,
) -> ZarrsResult {
    // Validation
    if array.is_null() || cache.is_null() {
        return ZarrsResult::ZARRS_ERROR_NULL_PTR;
    }
    // SAFETY: array is not null, and the caller guarantees it is a valid ZarrsArray handle.
    let array = unsafe { &**array };
    // SAFETY: cache is not null, and the caller guarantees it is a valid ZarrsShardIndexCache handle.
    let cache = unsafe { &**cache };
    // SAFETY: pSubsetStart and pSubsetShape point to arrays of length dimensionality per the function's safety contract.
    let subset_start = unsafe { std::slice::from_raw_parts(pSubsetStart, dimensionality) };
    let subset_shape = unsafe { std::slice::from_raw_parts(pSubsetShape, dimensionality) };
    let array_subset = ArraySubset::from(
        std::iter::zip(subset_start, subset_shape).map(|(&start, &shape)| start..start + shape),
    );

    // Get the subset bytes
    match array {
        ZarrsArrayEnum::R(array) => zarrsArrayRetrieveSubsetShardedImpl(
            array,
            cache,
            &array_subset,
            subsetBytesCount,
            pSubsetBytes,
        ),
        ZarrsArrayEnum::RL(array) => zarrsArrayRetrieveSubsetShardedImpl(
            array,
            cache,
            &array_subset,
            subsetBytesCount,
            pSubsetBytes,
        ),
        ZarrsArrayEnum::RW(array) => zarrsArrayRetrieveSubsetShardedImpl(
            array,
            cache,
            &array_subset,
            subsetBytesCount,
            pSubsetBytes,
        ),
        ZarrsArrayEnum::RWL(array) => zarrsArrayRetrieveSubsetShardedImpl(
            array,
            cache,
            &array_subset,
            subsetBytesCount,
            pSubsetBytes,
        ),
        _ => {
            *LAST_ERROR.lock().unwrap() = "storage does not have read capability".to_string();
            ZarrsResult::ZARRS_ERROR_STORAGE_CAPABILITY
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transposed_subchunk_shape() -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::Arc;
        use zarrs::{
            array::{
                ArrayBuilder,
                codec::{TransposeCodec, array_to_bytes::sharding::ShardingCodecBuilder},
                data_type,
            },
            metadata_ext::codec::transpose::TransposeOrder,
            storage::{ReadableWritableStorageTraits, store::MemoryStore},
        };

        let store: Arc<dyn ReadableWritableStorageTraits> = Arc::new(MemoryStore::new());
        let sharding = ShardingCodecBuilder::new(
            vec![3u64.try_into()?, 2u64.try_into()?],
            &data_type::uint8(),
        );
        let array = ArrayBuilder::new(vec![12, 12], vec![6, 6], data_type::uint8(), 0u8)
            .array_to_array_codecs(vec![Arc::new(TransposeCodec::new(TransposeOrder::new(
                &[1, 0],
            )?))])
            .array_to_bytes_codec(Arc::new(sharding.build()))
            .build(store, "/")?;
        let mut handle = crate::array::ZarrsArray_T(ZarrsArrayEnum::RW(array));
        let mut sharded = false;
        let mut shape = [0; 2];
        // SAFETY: The handle is live and shape has one entry per array dimension.
        let result =
            unsafe { zarrsArrayGetSubChunkShape(&mut handle, 2, &mut sharded, shape.as_mut_ptr()) };
        assert!(matches!(result, ZarrsResult::ZARRS_SUCCESS));
        assert!(sharded);
        assert_eq!(shape, [2, 3]);
        let mut grid = [0; 2];
        // SAFETY: The handle is live and grid has one entry per array dimension.
        let result = unsafe { zarrsArrayGetSubChunkGridShape(&mut handle, 2, grid.as_mut_ptr()) };
        assert!(matches!(result, ZarrsResult::ZARRS_SUCCESS));
        assert_eq!(grid, [6, 4]);
        Ok(())
    }
}
