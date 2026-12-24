//! `LD_PRELOAD` access to a volume without a mount.
//!
//! Paths below `S3AFS_ROOT` go to the gateway listening on `S3AFS_SOCKET`.
//! Everything else reaches the next definition of the same symbol.
//!
//! An open file is represented by a real descriptor, the read end of a pipe
//! that the gateway created. It can be duplicated, inherited and closed like
//! any other, and its inode number names the handle. The gateway keeps the
//! shared offset and notices when the last copy closes. Calls that bypass this
//! library fail on such a descriptor instead of reading or writing elsewhere.

#![cfg(target_os = "linux")]
#![allow(clippy::missing_safety_doc)]
// `open` and similar names are variadic in C. A fixed third argument is passed
// in the same register on the supported targets.
#![allow(unknown_lints, invalid_runtime_symbol_definitions)]

mod dirs;
mod files;
mod paths;
mod process;
#[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
mod raw;
mod state;
mod streams;

/// Resolve and call the next definition of a symbol.
#[macro_export]
macro_rules! next {
    ($name:ident ( $($arg:expr => $type:ty),* $(,)? ) -> $result:ty) => {{
        static NEXT: std::sync::atomic::AtomicPtr<libc::c_void> =
            std::sync::atomic::AtomicPtr::new(std::ptr::null_mut());
        let mut symbol = NEXT.load(std::sync::atomic::Ordering::Relaxed);
        if symbol.is_null() {
            symbol = libc::dlsym(
                libc::RTLD_NEXT,
                concat!(stringify!($name), "\0").as_ptr().cast(),
            );
            NEXT.store(symbol, std::sync::atomic::Ordering::Relaxed);
        }
        if symbol.is_null() {
            $crate::state::set_errno(libc::ENOSYS);
            return -1i64 as $result;
        }
        let function: unsafe extern "C" fn($($type),*) -> $result = std::mem::transmute(symbol);
        function($($arg),*)
    }};
}

/// Define several names for one function, such as its large-file variant.
#[macro_export]
macro_rules! export {
    ($($name:ident)|+ ( $($arg:ident : $type:ty),* $(,)? ) -> $result:ty $body:block) => {
        $crate::export!(@each [$($name)|+] ($($arg : $type),*) -> $result $body);
    };
    (@each [$first:ident $(| $rest:ident)*] $args:tt -> $result:ty $body:block) => {
        $crate::export!(@one $first $args -> $result $body);
        $($crate::export!(@one $rest $args -> $result $body);)*
    };
    (@one $name:ident ($($arg:ident : $type:ty),*) -> $result:ty $body:block) => {
        #[no_mangle]
        pub unsafe extern "C" fn $name($($arg: $type),*) -> $result $body
    };
}
