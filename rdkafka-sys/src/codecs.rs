//! gzip, Snappy and LZ4 for librdkafka, implemented with Rust crates.
//!
//! librdkafka calls these functions when it is built with `WITH_RUST_CODECS`.
//! `librdkafka/src/rdkafka_rust_codecs.h` declares them and is the reference
//! for their contracts. All input is assumed to be hostile.

use std::io::{self, BufRead, Read, Write};
use std::mem::MaybeUninit;
use std::os::raw::{c_char, c_int, c_void};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::{ptr, slice};

use libc::iovec;
use lz4_flex::frame::{BlockMode, BlockSize, FrameDecoder, FrameEncoder, FrameInfo};
use twox_hash::XxHash32;
use zlib_rs::{Deflate, DeflateConfig, DeflateFlush, Inflate, InflateFlush, Status};

extern "C" {
    fn rd_kafka_rust_codecs_realloc(ptr: *mut c_void, size: usize) -> *mut c_void;
    fn rd_kafka_rust_codecs_free(ptr: *mut c_void);
}

type Result<T> = std::result::Result<T, String>;

/// A growable buffer in memory from librdkafka's allocator.
struct CBuf {
    ptr: *mut u8,
    len: usize,
    cap: usize,
}

impl CBuf {
    fn new() -> CBuf {
        CBuf {
            ptr: ptr::null_mut(),
            len: 0,
            cap: 0,
        }
    }

    fn resize(&mut self, cap: usize) -> Result<()> {
        assert!(cap >= self.len && cap > 0);
        // SAFETY: `self.ptr` is null or came from this function.
        let ptr = unsafe { rd_kafka_rust_codecs_realloc(self.ptr.cast(), cap) };
        if ptr.is_null() {
            return Err(format!("unable to allocate {} bytes", cap));
        }
        self.ptr = ptr.cast();
        self.cap = cap;
        Ok(())
    }

    /// Makes room for `additional` more bytes, growing exponentially.
    fn reserve(&mut self, additional: usize) -> Result<()> {
        if self.cap - self.len >= additional {
            return Ok(());
        }
        let cap = self
            .len
            .checked_add(additional)
            .ok_or("output size overflows")?;
        self.resize(cap.max(self.cap.saturating_mul(2)).min(isize::MAX as usize))
    }

    fn spare(&mut self) -> &mut [MaybeUninit<u8>] {
        if self.ptr.is_null() {
            return &mut [];
        }
        // SAFETY: the allocation is `cap` bytes and `len <= cap`.
        unsafe { slice::from_raw_parts_mut(self.ptr.add(self.len).cast(), self.cap - self.len) }
    }

    /// # Safety
    ///
    /// The first `n` bytes of `spare()` must be initialized.
    unsafe fn advance(&mut self, n: usize) {
        assert!(n <= self.cap - self.len);
        self.len += n;
    }

    /// Appends `n` zero bytes and returns them.
    fn extend_zeroed(&mut self, n: usize) -> Result<&mut [u8]> {
        self.reserve(n)?;
        if n == 0 {
            return Ok(&mut []);
        }
        let start = self.len;
        // SAFETY: `reserve` made room for `n` bytes, which are initialized here.
        unsafe {
            self.ptr.add(start).write_bytes(0, n);
            self.advance(n);
            Ok(slice::from_raw_parts_mut(self.ptr.add(start), n))
        }
    }

    fn extend(&mut self, data: &[u8]) -> Result<()> {
        self.reserve(data.len())?;
        if !data.is_empty() {
            // SAFETY: `reserve` made room for `data`, which cannot overlap an
            // allocation that is mutably borrowed.
            unsafe {
                ptr::copy_nonoverlapping(data.as_ptr(), self.ptr.add(self.len), data.len());
                self.advance(data.len());
            }
        }
        Ok(())
    }

    /// Appends the uncounted nul byte and passes ownership to the caller.
    fn into_raw(mut self) -> Result<(*mut u8, usize)> {
        let len = self.len;
        self.extend(&[0])?;
        if self.cap - self.len > self.cap / 4 {
            self.resize(self.len)?;
        }
        let ptr = self.ptr;
        std::mem::forget(self);
        Ok((ptr, len))
    }
}

impl Drop for CBuf {
    fn drop(&mut self) {
        // SAFETY: `self.ptr` is null or came from librdkafka's allocator.
        unsafe { rd_kafka_rust_codecs_free(self.ptr.cast()) }
    }
}

impl Write for CBuf {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.extend(data).map_err(io::Error::other)?;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Runs `f`, turning a panic into an error, because unwinding into C aborts.
fn catch<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|_| Err("codec panicked".into()))
}

/// Runs `f` and hands the buffer that it filled to C.
unsafe fn produce(
    outbuf: *mut *mut c_void,
    outlenp: *mut usize,
    errstr: *mut c_char,
    errstr_size: usize,
    f: impl FnOnce(&mut CBuf) -> Result<()>,
) -> c_int {
    *outbuf = ptr::null_mut();
    let result = catch(|| {
        let mut out = CBuf::new();
        f(&mut out)?;
        out.into_raw()
    });
    match result {
        Ok((ptr, len)) => {
            *outbuf = ptr.cast();
            *outlenp = len;
            0
        }
        Err(e) => {
            if errstr_size > 0 {
                let n = e.len().min(errstr_size - 1);
                ptr::copy_nonoverlapping(e.as_ptr(), errstr.cast::<u8>(), n);
                *errstr.add(n) = 0;
            }
            -1
        }
    }
}

/// Like `slice::from_raw_parts`, but accepts a null pointer if `len` is 0.
unsafe fn bytes<'a>(data: *const c_void, len: usize) -> &'a [u8] {
    if len == 0 {
        &[]
    } else {
        slice::from_raw_parts(data.cast(), len)
    }
}

/// Zeroes C's output buffer, which may be uninitialized, or null if `len` is 0.
unsafe fn zeroed<'a>(out: *mut c_void, len: usize) -> &'a mut [u8] {
    if len == 0 {
        return &mut [];
    }
    out.cast::<u8>().write_bytes(0, len);
    slice::from_raw_parts_mut(out.cast(), len)
}

unsafe fn segments<'a>(iov: *const iovec, iovcnt: usize) -> Vec<&'a [u8]> {
    (0..iovcnt)
        .map(|i| {
            let v = &*iov.add(i);
            bytes(v.iov_base, v.iov_len)
        })
        .collect()
}

fn gzip_decompress(mut input: &[u8], out: &mut CBuf) -> Result<()> {
    // The last 4 bytes hold the size of the output. They are only a hint, so
    // bound it by DEFLATE's maximum compression ratio.
    let hint = match input.len().checked_sub(4) {
        Some(i) => u32::from_le_bytes([input[i], input[i + 1], input[i + 2], input[i + 3]]),
        None => 0,
    };
    out.reserve((hint as usize).min(input.len().saturating_mul(1032)) + 1)?;

    // 15 bits of window, plus 32 to accept both gzip and zlib headers.
    let mut inflate = Inflate::new(true, 15 + 32);
    loop {
        out.reserve(1)?;
        let (before_in, before_out) = (inflate.total_in(), inflate.total_out());
        let status = inflate
            .decompress_uninit(input, out.spare(), InflateFlush::NoFlush)
            .map_err(|e| e.as_str().to_string())?;
        let read = (inflate.total_in() - before_in) as usize;
        let written = (inflate.total_out() - before_out) as usize;
        input = &input[read..];
        // SAFETY: inflate initialized `written` bytes.
        unsafe { out.advance(written) };
        if status == Status::StreamEnd {
            // Like librdkafka's C implementation, ignore any further members.
            return Ok(());
        }
        if read == 0 && written == 0 {
            return Err("truncated gzip data".into());
        }
    }
}

fn gzip_compress(level: i32, input: &[&[u8]], out: &mut CBuf) -> Result<()> {
    if !(-1..=9).contains(&level) {
        return Err(format!("invalid gzip level {}", level));
    }
    let len = input.iter().map(|s| s.len()).sum();
    out.reserve(zlib_rs::compress_bound(len) + 32)?;

    let mut deflate = Deflate::new_with_config(DeflateConfig {
        level,
        // 15 bits of window, plus 16 for a gzip header.
        window_bits: 15 + 16,
        ..DeflateConfig::default()
    });
    let mut step = |data: &[u8], flush| -> Result<(usize, Status)> {
        out.reserve(64)?;
        let (before_in, before_out) = (deflate.total_in(), deflate.total_out());
        let status = deflate
            .compress_uninit(data, out.spare(), flush)
            .map_err(|e| e.as_str().to_string())?;
        // SAFETY: deflate initialized the bytes that it counts.
        unsafe { out.advance((deflate.total_out() - before_out) as usize) };
        Ok(((deflate.total_in() - before_in) as usize, status))
    };
    for segment in input {
        let mut segment = *segment;
        while !segment.is_empty() {
            let (read, _) = step(segment, DeflateFlush::NoFlush)?;
            segment = &segment[read..];
        }
    }
    while step(&[], DeflateFlush::Finish)?.1 != Status::StreamEnd {}
    Ok(())
}

const LZ4_MAGIC: [u8; 4] = [0x04, 0x22, 0x4d, 0x18];

/// Returns the offset of the header checksum of the LZ4 frame in `frame`.
fn lz4_checksum_offset(frame: &[u8]) -> Result<usize> {
    if frame.len() < 7 || frame[..4] != LZ4_MAGIC {
        return Err("invalid LZ4 frame header".into());
    }
    // Magic number, flags and block descriptor, then the optional content size.
    let offset = if frame[4] & 0x08 != 0 { 14 } else { 6 };
    if offset >= frame.len() {
        return Err("truncated LZ4 frame header".into());
    }
    Ok(offset)
}

fn lz4_header_checksum(data: &[u8]) -> u8 {
    (XxHash32::oneshot(0, data) >> 8) as u8
}

fn lz4_decompress(proper_hc: bool, input: &[u8], out: &mut CBuf) -> Result<()> {
    let offset = lz4_checksum_offset(input)?;
    let mut header = [0; 15];
    let (head, body) = input.split_at(offset + 1);
    let header = &mut header[..head.len()];
    header.copy_from_slice(head);
    if !proper_hc {
        header[offset] = lz4_header_checksum(&header[4..offset]);
    }

    out.reserve(input.len().saturating_mul(4))?;
    let mut decoder = FrameDecoder::new((&*header).chain(body));
    loop {
        let data = decoder.fill_buf().map_err(|e| e.to_string())?;
        if data.is_empty() {
            break;
        }
        out.extend(data)?;
        let n = data.len();
        decoder.consume(n);
    }
    let (_, rest) = decoder.into_inner().into_inner();
    if !rest.is_empty() {
        return Err(format!("{} trailing bytes after LZ4 frame", rest.len()));
    }
    Ok(())
}

fn lz4_compress(proper_hc: bool, input: &[&[u8]], out: &mut CBuf) -> Result<()> {
    // Kafka requires independent blocks.
    let info = FrameInfo::new()
        .block_mode(BlockMode::Independent)
        .block_size(BlockSize::Max64KB);
    let mut encoder = FrameEncoder::with_frame_info(info, &mut *out);
    for segment in input {
        encoder.write_all(segment).map_err(|e| e.to_string())?;
    }
    encoder.finish().map_err(|e| e.to_string())?;

    if !proper_hc {
        // SAFETY: the first `len` bytes are initialized.
        let frame = unsafe { slice::from_raw_parts_mut(out.ptr, out.len) };
        let offset = lz4_checksum_offset(frame)?;
        frame[offset] = lz4_header_checksum(&frame[..offset]);
    }
    Ok(())
}

fn snappy_decompress_len(input: &[u8]) -> Result<usize> {
    let len = snap::raw::decompress_len(input).map_err(|e| e.to_string())?;
    // The decoder needs initialized output, so a false length would cost real
    // memory. A Snappy element is at least 2 bytes and yields at most 64.
    if len > input.len().saturating_mul(64) {
        return Err(format!("implausible Snappy length {}", len));
    }
    Ok(len)
}

fn snappy_java_decompress(mut input: &[u8], out: &mut CBuf) -> Result<()> {
    let mut decoder = snap::raw::Decoder::new();
    while !input.is_empty() {
        if input.len() < 4 {
            return Err(format!(
                "{} trailing bytes in snappy-java data",
                input.len()
            ));
        }
        let (len, rest) = input.split_at(4);
        let len = u32::from_be_bytes([len[0], len[1], len[2], len[3]]) as usize;
        if len > rest.len() {
            return Err(format!(
                "invalid snappy-java chunk length {} > {} available bytes",
                len,
                rest.len()
            ));
        }
        let (chunk, rest) = rest.split_at(len);
        let dst = out.extend_zeroed(snappy_decompress_len(chunk)?)?;
        decoder.decompress(chunk, dst).map_err(|e| e.to_string())?;
        input = rest;
    }
    Ok(())
}

#[no_mangle]
unsafe extern "C" fn rd_rust_gzip_decompress(
    input: *const c_void,
    inlen: usize,
    outbuf: *mut *mut c_void,
    outlenp: *mut usize,
    errstr: *mut c_char,
    errstr_size: usize,
) -> c_int {
    produce(outbuf, outlenp, errstr, errstr_size, |out| {
        gzip_decompress(bytes(input, inlen), out)
    })
}

#[no_mangle]
unsafe extern "C" fn rd_rust_gzip_compress(
    level: c_int,
    iov: *const iovec,
    iovcnt: usize,
    outbuf: *mut *mut c_void,
    outlenp: *mut usize,
    errstr: *mut c_char,
    errstr_size: usize,
) -> c_int {
    produce(outbuf, outlenp, errstr, errstr_size, |out| {
        gzip_compress(level, &segments(iov, iovcnt), out)
    })
}

#[no_mangle]
unsafe extern "C" fn rd_rust_lz4_decompress(
    proper_hc: c_int,
    input: *const c_void,
    inlen: usize,
    outbuf: *mut *mut c_void,
    outlenp: *mut usize,
    errstr: *mut c_char,
    errstr_size: usize,
) -> c_int {
    produce(outbuf, outlenp, errstr, errstr_size, |out| {
        lz4_decompress(proper_hc != 0, bytes(input, inlen), out)
    })
}

#[no_mangle]
unsafe extern "C" fn rd_rust_lz4_compress(
    proper_hc: c_int,
    iov: *const iovec,
    iovcnt: usize,
    outbuf: *mut *mut c_void,
    outlenp: *mut usize,
    errstr: *mut c_char,
    errstr_size: usize,
) -> c_int {
    produce(outbuf, outlenp, errstr, errstr_size, |out| {
        lz4_compress(proper_hc != 0, &segments(iov, iovcnt), out)
    })
}

#[no_mangle]
unsafe extern "C" fn rd_rust_snappy_uncompressed_length(
    input: *const c_void,
    inlen: usize,
    outlenp: *mut usize,
) -> c_int {
    match catch(|| snappy_decompress_len(bytes(input, inlen))) {
        Ok(len) => {
            *outlenp = len;
            0
        }
        Err(_) => -1,
    }
}

#[no_mangle]
extern "C" fn rd_rust_snappy_max_compressed_length(len: usize) -> usize {
    snap::raw::max_compress_len(len)
}

#[no_mangle]
unsafe extern "C" fn rd_rust_snappy_decompress(
    input: *const c_void,
    inlen: usize,
    out: *mut c_void,
    outsize: usize,
) -> c_int {
    let out = zeroed(out, outsize);
    let result = catch(|| {
        snap::raw::Decoder::new()
            .decompress(bytes(input, inlen), out)
            .map_err(|e| e.to_string())
    });
    match result {
        Ok(n) if n == outsize => 0,
        _ => -1,
    }
}

#[no_mangle]
unsafe extern "C" fn rd_rust_snappy_java_decompress(
    input: *const c_void,
    inlen: usize,
    outbuf: *mut *mut c_void,
    outlenp: *mut usize,
    errstr: *mut c_char,
    errstr_size: usize,
) -> c_int {
    produce(outbuf, outlenp, errstr, errstr_size, |out| {
        snappy_java_decompress(bytes(input, inlen), out)
    })
}

#[no_mangle]
unsafe extern "C" fn rd_rust_snappy_compress(
    iov: *const iovec,
    iovcnt: usize,
    out: *mut c_void,
    outsize: usize,
    outlenp: *mut usize,
) -> c_int {
    let out = zeroed(out, outsize);
    let result = catch(|| {
        let segments = segments(iov, iovcnt);
        // The encoder needs contiguous input.
        let joined;
        let input = match segments[..] {
            [segment] => segment,
            _ => {
                joined = segments.concat();
                &joined
            }
        };
        snap::raw::Encoder::new()
            .compress(input, out)
            .map_err(|e| e.to_string())
    });
    match result {
        Ok(n) => {
            *outlenp = n;
            0
        }
        Err(_) => -1,
    }
}

#[no_mangle]
unsafe extern "C" fn rd_rust_crc32(crc: u32, data: *const c_void, len: usize) -> u32 {
    zlib_rs::crc32::crc32(crc, bytes(data, len))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(f: impl FnOnce(&mut CBuf) -> Result<()>) -> Result<Vec<u8>> {
        let mut out = CBuf::new();
        f(&mut out)?;
        let (ptr, len) = out.into_raw()?;
        unsafe {
            let v = slice::from_raw_parts(ptr, len + 1).to_vec();
            rd_kafka_rust_codecs_free(ptr.cast());
            assert_eq!(v[len], 0);
            Ok(v[..len].to_vec())
        }
    }

    /// Compressible data that is larger than one LZ4 or Snappy block.
    fn sample() -> Vec<u8> {
        (0..20_000u32)
            .flat_map(|i| format!("{},{};", i, i.wrapping_mul(2_654_435_761) % 1000).into_bytes())
            .collect()
    }

    fn snappy_java(data: &[u8]) -> Vec<u8> {
        let mut out = vec![];
        for chunk in data.chunks(32 << 10) {
            let c = snap::raw::Encoder::new().compress_vec(chunk).unwrap();
            out.extend_from_slice(&(c.len() as u32).to_be_bytes());
            out.extend_from_slice(&c);
        }
        out
    }

    #[test]
    fn round_trip() {
        let data = sample();
        let (a, b) = data.split_at(777);
        for input in [vec![&data[..]], vec![a, &[], b], vec![&data[..1]]] {
            let expected = input.concat();
            for level in -1..=9 {
                let z = run(|out| gzip_compress(level, &input, out)).unwrap();
                assert_eq!(run(|out| gzip_decompress(&z, out)).unwrap(), expected);
            }
            for proper_hc in [true, false] {
                let z = run(|out| lz4_compress(proper_hc, &input, out)).unwrap();
                let d = run(|out| lz4_decompress(proper_hc, &z, out)).unwrap();
                assert_eq!(d, expected);
                assert!(run(|out| lz4_decompress(true, &z, out)).is_ok() == proper_hc);
            }
        }
        let z = snappy_java(&data);
        assert_eq!(run(|out| snappy_java_decompress(&z, out)).unwrap(), data);
    }

    #[test]
    fn reference_vectors() {
        let gzip = b"\x1f\x8b\x08\x00\x00\x00\x00\x00\x02\x03\xcbH\xcd\xc9\xc9W(\xcf/\xcaI\x01\x00\x85\x11J\x0d\x0b\x00\x00\x00";
        let zlib = b"\x78\x9c\xcbH\xcd\xc9\xc9W(\xcf/\xcaI\x01\x00\x1a\x0b\x04\x5d";
        for z in [&gzip[..], &zlib[..]] {
            assert_eq!(run(|out| gzip_decompress(z, out)).unwrap(), b"hello world");
        }
        let lz4 = b"\x04\x22\x4d\x18\x60\x40\x82\x0b\x00\x00\x80hello world\x00\x00\x00\x00";
        assert_eq!(
            run(|out| lz4_decompress(true, lz4, out)).unwrap(),
            b"hello world"
        );
    }

    #[test]
    fn malformed_input() {
        let data = sample();
        let gzip = run(|out| gzip_compress(-1, &[&data], out)).unwrap();
        for n in [0, 1, 9, 10, 18, gzip.len() / 2, gzip.len() - 1] {
            assert!(run(|out| gzip_decompress(&gzip[..n], out)).is_err());
        }
        let lz4 = run(|out| lz4_compress(true, &[&data], out)).unwrap();
        for n in [0, 3, 6, lz4.len() / 2] {
            assert!(run(|out| lz4_decompress(true, &lz4[..n], out)).is_err());
        }
        let trailing = [&lz4[..], b"x"].concat();
        assert!(run(|out| lz4_decompress(true, &trailing, out)).is_err());
        let java = snappy_java(&data);
        for n in [1, 3, 4, java.len() - 1] {
            assert!(run(|out| snappy_java_decompress(&java[..n], out)).is_err());
        }
    }

    #[test]
    fn false_snappy_length() {
        // Claims 4 GiB - 1.
        let input = b"\xff\xff\xff\xff\x0f\x00a";
        assert!(snappy_decompress_len(input).is_err());
        // The densest valid data: a literal, then copies of 64 bytes.
        let zeros = vec![0; 1 << 20];
        let z = snap::raw::Encoder::new().compress_vec(&zeros).unwrap();
        assert_eq!(snappy_decompress_len(&z), Ok(zeros.len()));
    }
}
