//! `openat2(2)`, which programs call by name or through `syscall(2)`.

use crate::{files::open_resolved, state::*};
use libc::{c_char, c_int, c_long, mode_t, size_t};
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
        handler = sym from_syscall,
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
        handler = sym from_syscall,
        error = sym failed,
    )
}

extern "C" fn failed(code: c_int) -> c_long {
    fail(code)
}

unsafe extern "C" fn from_syscall(
    _number: c_long,
    dirfd: c_long,
    path: *const c_char,
    how: *const libc::open_how,
    size: size_t,
) -> c_long {
    openat2(dirfd as c_int, path, how, size).into()
}

#[no_mangle]
unsafe extern "C" fn openat2(
    dirfd: c_int,
    path: *const c_char,
    how: *const libc::open_how,
    size: size_t,
) -> c_int {
    if matches!(route(dirfd, path), Route::Native) {
        return native(dirfd, path, how, size);
    }
    if how.is_null() || size != size_of::<libc::open_how>() {
        return fail(libc::EINVAL);
    }
    let wanted = &*how;
    let (Ok(flags), Ok(mode)) = (c_int::try_from(wanted.flags), mode_t::try_from(wanted.mode))
    else {
        return fail(libc::EINVAL);
    };
    if *path == b'/' as c_char && wanted.resolve & libc::RESOLVE_BENEATH != 0 {
        return fail(libc::EXDEV);
    }
    match open_resolved(dirfd, path, flags, mode, wanted.resolve) {
        Ok(Ok(fd)) => fd,
        Ok(Err(code)) => fail(code),
        Err(redirected) => {
            let (dirfd, path) = native_target(dirfd, path, &redirected);
            native(dirfd, path, how, size)
        }
    }
}

unsafe fn native(
    dirfd: c_int,
    path: *const c_char,
    how: *const libc::open_how,
    size: size_t,
) -> c_int {
    let result: c_long;
    #[cfg(target_arch = "x86_64")]
    std::arch::asm!(
        "syscall",
        inlateout("rax") libc::SYS_openat2 => result,
        in("rdi") c_long::from(dirfd),
        in("rsi") path,
        in("rdx") how,
        in("r10") size,
        lateout("rcx") _,
        lateout("r11") _,
    );
    #[cfg(target_arch = "aarch64")]
    std::arch::asm!(
        "svc #0",
        in("x8") libc::SYS_openat2,
        inlateout("x0") c_long::from(dirfd) => result,
        in("x1") path,
        in("x2") how,
        in("x3") size,
    );
    match result {
        error @ -4095..0 => fail(-error as c_int),
        fd => {
            forget(fd as c_int);
            fd as c_int
        }
    }
}
