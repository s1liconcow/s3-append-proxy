//! `syscall(2)`, which some programs use for calls that libc does not wrap.

use crate::state::*;
use libc::{c_char, c_int, c_long, size_t};
use std::arch::naked_asm;

#[no_mangle]
#[unsafe(naked)]
#[cfg(target_arch = "x86_64")]
unsafe extern "C" fn syscall() {
    // Everything but `openat2` goes straight to the kernel, on the caller's own
    // frame because the call may create a thread or process.
    naked_asm!(
        "cmp rdi, {openat2}",
        "je {handler}",
        "mov rax, rdi",
        "mov rdi, rsi",
        "mov rsi, rdx",
        "mov rdx, rcx",
        "mov r10, r8",
        "mov r8, r9",
        "mov r9, [rsp + 8]",
        "syscall",
        "cmp rax, -4095",
        "jae 2f",
        "ret",
        "2: neg eax",
        "mov edi, eax",
        "jmp {error}",
        openat2 = const libc::SYS_openat2,
        handler = sym openat2,
        error = sym failed,
    )
}

#[no_mangle]
#[unsafe(naked)]
#[cfg(target_arch = "aarch64")]
unsafe extern "C" fn syscall() {
    naked_asm!(
        "cmp x0, #{openat2}",
        "b.eq {handler}",
        "mov x8, x0",
        "mov x0, x1",
        "mov x1, x2",
        "mov x2, x3",
        "mov x3, x4",
        "mov x4, x5",
        "mov x5, x6",
        "svc #0",
        "cmn x0, #4095",
        "b.cs 2f",
        "ret",
        "2: neg w0, w0",
        "b {error}",
        openat2 = const libc::SYS_openat2,
        handler = sym openat2,
        error = sym failed,
    )
}

extern "C" fn failed(code: c_int) -> c_long {
    fail(code)
}

/// Report `openat2` as missing for managed paths, because the gateway does not
/// implement its restrictions on path resolution. Callers have a fallback.
unsafe extern "C" fn openat2(
    number: c_long,
    dirfd: c_long,
    path: *const c_char,
    how: *const u8,
    size: size_t,
) -> c_long {
    if file(dirfd as c_int).is_some() || matches!(route(dirfd as c_int, path), Route::Managed(_)) {
        return fail(libc::ENOSYS);
    }
    let result;
    #[cfg(target_arch = "x86_64")]
    std::arch::asm!(
        "syscall",
        inlateout("rax") number => result,
        in("rdi") dirfd,
        in("rsi") path,
        in("rdx") how,
        in("r10") size,
        lateout("rcx") _,
        lateout("r11") _,
    );
    #[cfg(target_arch = "aarch64")]
    std::arch::asm!(
        "svc #0",
        in("x8") number,
        inlateout("x0") dirfd => result,
        in("x1") path,
        in("x2") how,
        in("x3") size,
    );
    match result {
        error @ -4095..0 => fail(-error as c_int),
        fd => {
            forget(fd as c_int);
            fd
        }
    }
}
