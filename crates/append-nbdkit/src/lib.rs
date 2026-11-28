//! Linux nbdkit entry point for standalone s3-append disks.
#[cfg(all(target_os = "linux", not(test)))]
append_nbd::export_nbdkit!("append-nbd", "nbd");
